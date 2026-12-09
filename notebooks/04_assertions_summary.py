# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Assertions and run summary
# MAGIC
# MAGIC Checks the invariants that must hold after every run. Any failure
# MAGIC raises, which fails this task, which fails the job - so a silent data
# MAGIC problem cannot pass as a green run.
# MAGIC
# MAGIC Assertions:
# MAGIC 1. no duplicate `unique_key` in `silver.requests`
# MAGIC 2. no duplicate `unique_key` in `gold.fact_service_requests`
# MAGIC 3. every fact foreign key resolves to its dimension
# MAGIC 4. `rows_read == rows_inserted + rows_updated + rows_skipped + rows_rejected`
# MAGIC    for this run's Silver task
# MAGIC 5. every quarantine row has a rule name and a reason
# MAGIC 6. no NULL `unique_key` or `created_date` survived into Silver
# MAGIC 7. no negative `resolution_hours` in Gold
# MAGIC 8. Bronze is idempotent - re-MERGEing this run's rows inserts 0

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if not os.path.isdir(os.path.join(repo_root, "src")):
    repo_root = os.path.abspath(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

from src import config, monitoring

# COMMAND ----------

dbutils.widgets.text("run_id", "", "run_id (blank = from upstream task)")


def _task_value(key, default=None):
    try:
        return dbutils.jobs.taskValues.get(
            taskKey="ingest_bronze", key=key, debugValue=default
        )
    except Exception:
        return default


run_id = _task_value("run_id") or dbutils.widgets.get("run_id").strip()
if not run_id:
    run_id = spark.sql(
        f"SELECT run_id FROM {config.T_OPS_RUN_LOG} "
        "WHERE task_name = 'silver_transform' "
        "ORDER BY started_at DESC LIMIT 1"
    ).collect()[0]["run_id"]
print(f"run_id = {run_id}")

# COMMAND ----------

# MAGIC %md ## Assertion harness
# MAGIC Every check runs before anything raises, so one run tells you about
# MAGIC *all* the problems rather than just the first.

# COMMAND ----------


def scalar(sql: str):
    return spark.sql(sql).collect()[0][0]


results = []


def check(name: str, actual, expected, detail: str = ""):
    passed = actual == expected
    results.append(
        {
            "assertion": name,
            "passed": passed,
            "actual": str(actual),
            "expected": str(expected),
            "detail": detail,
        }
    )
    print(f"{'PASS' if passed else 'FAIL'}  {name}  (actual={actual}, expected={expected})")
    return passed


# COMMAND ----------

# MAGIC %md ### 1-2. Grain: no duplicate business keys

# COMMAND ----------

check(
    "silver.requests has no duplicate unique_key",
    scalar(
        f"""
        SELECT COUNT(*) FROM (
            SELECT unique_key FROM {config.T_SILVER_REQUESTS}
            GROUP BY unique_key HAVING COUNT(*) > 1
        )
        """
    ),
    0,
    "MERGE on unique_key must keep Silver at one row per request",
)

check(
    "gold.fact_service_requests has no duplicate unique_key",
    scalar(
        f"""
        SELECT COUNT(*) FROM (
            SELECT unique_key FROM {config.T_GOLD_FACT}
            GROUP BY unique_key HAVING COUNT(*) > 1
        )
        """
    ),
    0,
    "Fact is at request grain; duplicates would double-count every measure",
)

# COMMAND ----------

# MAGIC %md ### 3. Referential integrity - every fact FK resolves

# COMMAND ----------

fk_checks = [
    ("agency_key", config.T_GOLD_DIM_AGENCY, "agency_key"),
    ("complaint_type_key", config.T_GOLD_DIM_COMPLAINT, "complaint_type_key"),
    ("location_key", config.T_GOLD_DIM_LOCATION, "location_key"),
    ("created_date_key", config.T_GOLD_DIM_DATE, "date_key"),
]

for fact_col, dim_table, dim_col in fk_checks:
    check(
        f"every fact.{fact_col} resolves to {dim_table.split('.')[-1]}",
        scalar(
            f"""
            SELECT COUNT(*)
            FROM {config.T_GOLD_FACT} f
            LEFT JOIN {dim_table} d ON f.{fact_col} = d.{dim_col}
            WHERE d.{dim_col} IS NULL
            """
        ),
        0,
        "orphan facts would vanish from any inner-join query",
    )

# closed_date_key is NULL for open requests by design, so only non-null
# values are required to resolve.
check(
    "every non-null fact.closed_date_key resolves to dim_date",
    scalar(
        f"""
        SELECT COUNT(*)
        FROM {config.T_GOLD_FACT} f
        LEFT JOIN {config.T_GOLD_DIM_DATE} d ON f.closed_date_key = d.date_key
        WHERE f.closed_date_key IS NOT NULL AND d.date_key IS NULL
        """
    ),
    0,
    "NULL closed_date_key is expected for open requests and is not an orphan",
)

# COMMAND ----------

# MAGIC %md ### 4. Row accounting: accepted + rejected = read

# COMMAND ----------

accounting = spark.sql(
    f"""
    SELECT rows_read, rows_inserted, rows_updated, rows_skipped, rows_rejected
    FROM {config.T_OPS_RUN_LOG}
    WHERE run_id = '{run_id}' AND task_name = 'silver_transform'
    ORDER BY started_at DESC
    LIMIT 1
    """
).collect()

if accounting:
    row = accounting[0]
    accounted = (
        row["rows_inserted"]
        + row["rows_updated"]
        + row["rows_skipped"]
        + row["rows_rejected"]
    )
    check(
        "silver rows_read == inserted + updated + skipped + rejected",
        accounted,
        row["rows_read"],
        "every row read must be accounted for exactly once",
    )
else:
    check(
        "silver_transform run log row exists for this run",
        0,
        1,
        f"no ops.pipeline_run_log row for run_id {run_id}",
    )

# COMMAND ----------

# MAGIC %md ### 5. Every quarantined row is explainable

# COMMAND ----------

check(
    "every quarantine row has a rule_name, reason and severity",
    scalar(
        f"""
        SELECT COUNT(*) FROM {config.T_SILVER_QUARANTINE}
        WHERE rule_name IS NULL OR TRIM(rule_name) = ''
           OR reason    IS NULL OR TRIM(reason)    = ''
           OR severity  IS NULL
        """
    ),
    0,
    "a rejected record with no reason cannot be defended to a stakeholder",
)

# COMMAND ----------

# MAGIC %md ### 6-7. Critical fields and measure sanity

# COMMAND ----------

check(
    "no NULL unique_key or created_date in silver.requests",
    scalar(
        f"""
        SELECT COUNT(*) FROM {config.T_SILVER_REQUESTS}
        WHERE unique_key IS NULL OR created_date IS NULL
        """
    ),
    0,
    "both are critical rules; such rows must have been quarantined",
)

check(
    "no negative resolution_hours in gold.fact_service_requests",
    scalar(
        f"SELECT COUNT(*) FROM {config.T_GOLD_FACT} WHERE resolution_hours < 0"
    ),
    0,
    "closed_before_created is rejected, so this cannot happen",
)

check(
    "resolution_hours is populated only for closed requests",
    scalar(
        f"""
        SELECT COUNT(*) FROM {config.T_GOLD_FACT}
        WHERE (is_closed = false AND resolution_hours IS NOT NULL)
           OR (is_closed = true  AND resolution_hours IS NULL)
        """
    ),
    0,
    "keeps AVG(resolution_hours) honest without a WHERE clause",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8. Bronze idempotency
# MAGIC Re-MERGE this run's own Bronze rows back into Bronze. Because the
# MAGIC merge key is `(unique_key, record_hash)` and nothing changed, this
# MAGIC must insert **0 rows**. This is the assignment's "re-run adds no
# MAGIC duplicates" requirement, proven in code rather than by eyeballing.

# COMMAND ----------

bronze_before = scalar(f"SELECT COUNT(*) FROM {config.T_BRONZE_RAW}")

spark.sql(
    f"SELECT * FROM {config.T_BRONZE_RAW} WHERE run_id = '{run_id}'"
).createOrReplaceTempView("bronze_replay")

replay = spark.sql(
    f"""
    MERGE INTO {config.T_BRONZE_RAW} AS target
    USING bronze_replay AS source
      ON  target.unique_key  = source.unique_key
      AND target.record_hash = source.record_hash
    WHEN NOT MATCHED THEN INSERT *
    """
).collect()

replay_inserted = int(replay[0].asDict().get("num_inserted_rows") or 0) if replay else 0
bronze_after = scalar(f"SELECT COUNT(*) FROM {config.T_BRONZE_RAW}")

check(
    "re-MERGE of this run's Bronze rows inserts 0 rows",
    replay_inserted,
    0,
    "proves the Bronze write is idempotent",
)
check(
    "Bronze row count unchanged after replay",
    bronze_after,
    bronze_before,
    f"{bronze_before:,} rows before and after",
)

# COMMAND ----------

# MAGIC %md ## Results

# COMMAND ----------

summary = spark.createDataFrame(results)
display(summary)

# COMMAND ----------

# MAGIC %md ## Run summary for this run_id

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT task_name, status, rows_read, rows_inserted, rows_updated,
               rows_skipped, rows_rejected, pages_fetched, duration_s,
               error_message
        FROM {config.T_OPS_RUN_LOG}
        WHERE run_id = '{run_id}'
        ORDER BY started_at
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail the task if anything failed
# MAGIC Logged to `ops.pipeline_run_log` first, then raised.

# COMMAND ----------

failed = [r for r in results if not r["passed"]]

with monitoring.RunLogger(spark, run_id, "assertions_summary") as logger:
    logger.set_counts(rows_read=len(results), rows_rejected=len(failed))

    if failed:
        lines = "\n".join(
            f"  - {r['assertion']}: actual={r['actual']} expected={r['expected']}"
            f" ({r['detail']})"
            for r in failed
        )
        raise AssertionError(
            f"{len(failed)} of {len(results)} assertions FAILED for run "
            f"{run_id}:\n{lines}"
        )

    print(f"All {len(results)} assertions passed for run {run_id}.")
