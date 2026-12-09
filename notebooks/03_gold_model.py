# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold star schema
# MAGIC
# MAGIC Rebuilds the four dimensions and the fact from `silver.requests` with
# MAGIC overwrite semantics. Idempotent by construction: running it twice
# MAGIC produces identical tables, because the surrogate keys are hashes of
# MAGIC business keys rather than generated sequences.
# MAGIC
# MAGIC | Table | Grain - one row per... |
# MAGIC |---|---|
# MAGIC | `fact_service_requests` | service request (`unique_key`), latest state |
# MAGIC | `dim_agency` | agency code |
# MAGIC | `dim_complaint_type` | complaint_type + descriptor |
# MAGIC | `dim_location` | borough + incident_zip + community_board |
# MAGIC | `dim_date` | calendar date |

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if not os.path.isdir(os.path.join(repo_root, "src")):
    repo_root = os.path.abspath(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

from src import config, gold, monitoring

# COMMAND ----------

dbutils.widgets.text("run_id", "", "run_id (blank = from upstream task)")


def _task_value(key, default=None):
    try:
        return dbutils.jobs.taskValues.get(
            taskKey="ingest_bronze", key=key, debugValue=default
        )
    except Exception:
        return default


run_id = (
    _task_value("run_id")
    or dbutils.widgets.get("run_id").strip()
    or monitoring.resolve_run_id(dbutils=dbutils)
)
print(f"run_id = {run_id}")

# COMMAND ----------

# MAGIC %md ## Rebuild

# COMMAND ----------

with monitoring.RunLogger(spark, run_id, "gold_model") as logger:
    counts = gold.build_gold(spark)

    for name, count in counts.items():
        print(f"{name:28s} {count:>10,} rows")

    # For this task "read" is Silver's row count and "inserted" is the fact
    # row count, since a rebuild writes every row every time.
    logger.set_counts(
        rows_read=spark.table(config.T_SILVER_REQUESTS).count(),
        rows_inserted=counts["fact_service_requests"],
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sanity check: no double counting
# MAGIC The fact is at request grain, so these three numbers must match.

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT
            (SELECT COUNT(*)                   FROM {config.T_GOLD_FACT})       AS fact_rows,
            (SELECT COUNT(DISTINCT unique_key) FROM {config.T_GOLD_FACT})       AS fact_distinct_keys,
            (SELECT COUNT(*)                   FROM {config.T_SILVER_REQUESTS}) AS silver_rows
        """
    )
)

# COMMAND ----------

# MAGIC %md ## Star schema shape

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT a.agency, c.complaint_type, l.borough,
               COUNT(*)                             AS requests,
               ROUND(AVG(f.resolution_hours), 1)    AS avg_resolution_hours
        FROM {config.T_GOLD_FACT} f
        JOIN {config.T_GOLD_DIM_AGENCY}    a ON f.agency_key         = a.agency_key
        JOIN {config.T_GOLD_DIM_COMPLAINT} c ON f.complaint_type_key = c.complaint_type_key
        JOIN {config.T_GOLD_DIM_LOCATION}  l ON f.location_key       = l.location_key
        GROUP BY a.agency, c.complaint_type, l.borough
        ORDER BY requests DESC
        LIMIT 20
        """
    )
)
