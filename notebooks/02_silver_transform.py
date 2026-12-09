# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver transform
# MAGIC
# MAGIC Cleans and types this run's Bronze rows, quarantines every quality
# MAGIC violation with a reason, and MERGEs the accepted rows into
# MAGIC `silver.requests` on `unique_key`.
# MAGIC
# MAGIC This notebook also **advances the watermark**, and only at the very
# MAGIC end. If anything above fails, the watermark stays put and the next run
# MAGIC re-reads the same window - safe, because every write is a MERGE.

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if not os.path.isdir(os.path.join(repo_root, "src")):
    repo_root = os.path.abspath(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

from datetime import datetime

from src import bronze, config, incremental, monitoring, silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pick up run_id and window_end from the ingest task
# MAGIC Falls back to the latest Bronze run when run interactively on its own.

# COMMAND ----------

dbutils.widgets.text("run_id", "", "run_id (blank = from upstream task)")


def _task_value(key, default=None):
    """Read a task value; returns default for interactive runs."""
    try:
        return dbutils.jobs.taskValues.get(
            taskKey="ingest_bronze", key=key, debugValue=default
        )
    except Exception:
        return default


run_id = _task_value("run_id") or dbutils.widgets.get("run_id").strip()

if not run_id:
    # Interactive: process the most recent Bronze ingest.
    run_id = spark.sql(
        f"SELECT run_id FROM {config.T_BRONZE_RAW} "
        "ORDER BY ingested_at DESC LIMIT 1"
    ).collect()[0]["run_id"]
    print(f"no upstream run_id; using latest Bronze run")

window_end_raw = _task_value("window_end")
print(f"run_id     = {run_id}")
print(f"window_end = {window_end_raw or '(not provided - will not advance watermark)'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform
# MAGIC Input is **every** Bronze row from this run, not a pre-collapsed set,
# MAGIC so the `duplicate_unique_key_in_batch` rule does real work and logs
# MAGIC what it superseded.

# COMMAND ----------

with monitoring.RunLogger(spark, run_id, "silver_transform") as logger:
    batch = bronze.run_observations(spark, run_id)
    result = silver.process_silver(spark, batch, run_id)

    logger.set_counts(
        rows_read=result["rows_read"],
        rows_inserted=result["rows_inserted"],
        rows_updated=result["rows_updated"],
        rows_skipped=result["rows_skipped"],
        rows_rejected=result["rows_rejected"],
    )

    print(
        f"silver: read {result['rows_read']:,} | "
        f"inserted {result['rows_inserted']:,} | "
        f"updated {result['rows_updated']:,} | "
        f"skipped {result['rows_skipped']:,} | "
        f"rejected {result['rows_rejected']:,}"
    )

# COMMAND ----------

# MAGIC %md ## Quality violations for this run

# COMMAND ----------

display(silver.quarantine_summary(spark, run_id))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A few real quarantined records
# MAGIC `raw_record` is the full API payload, so any rejection can be explained
# MAGIC and replayed.

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT unique_key, rule_name, severity, is_rejected, reason
        FROM {config.T_SILVER_QUARANTINE}
        WHERE run_id = '{run_id}'
        ORDER BY is_rejected DESC, rule_name
        LIMIT 20
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advance the watermark - LAST
# MAGIC Bronze and Silver have both succeeded, so it is now safe to say "we
# MAGIC have everything up to `window_end`". `advance_watermark` never moves
# MAGIC the watermark backwards.

# COMMAND ----------

if window_end_raw:
    new_watermark = datetime.fromisoformat(window_end_raw)
    incremental.advance_watermark(spark, new_watermark, run_id)
    print(f"watermark advanced to {new_watermark}")
else:
    print(
        "No window_end from the ingest task (interactive single-notebook run), "
        "so the watermark was left unchanged on purpose. Run the job, or "
        "notebook 01 then 02, to advance it."
    )

display(spark.table(config.T_OPS_WATERMARKS))
