# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze ingest
# MAGIC
# MAGIC Reads the incremental window from the 311 API with real pagination and
# MAGIC backoff, then MERGEs it into `bronze.requests_raw`.
# MAGIC
# MAGIC Key behaviours to point at during a demo:
# MAGIC * multiple pages, each logged to `ops.api_page_log` with offset,
# MAGIC   rows, retries and duration
# MAGIC * MERGE on `(unique_key, record_hash)`, so a re-run inserts **0 rows**
# MAGIC * the watermark is **not** advanced here - that happens in notebook 02,
# MAGIC   only after Silver has also succeeded. If Silver fails, the next run
# MAGIC   re-reads this window rather than skipping it.

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if not os.path.isdir(os.path.join(repo_root, "src")):
    repo_root = os.path.abspath(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

from src import bronze, config, incremental, monitoring
from src.api_client import FetchStats, NYC311Client

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run id
# MAGIC All four tasks of one job run share a `run_id` so `ops.pipeline_run_log`
# MAGIC can be read per run. Interactive runs get a fresh timestamped id.

# COMMAND ----------

dbutils.widgets.text("run_id", "", "run_id (blank = auto)")
run_id = monitoring.resolve_run_id(dbutils=dbutils)
print(f"run_id = {run_id}")

# COMMAND ----------

# MAGIC %md ## Work out the window

# COMMAND ----------

from datetime import datetime, timezone

watermark = incremental.read_watermark(spark)
start, end, is_initial = incremental.compute_window(
    watermark=watermark, now=datetime.now(timezone.utc)
)
where = incremental.build_where(start, end)

print(f"stored watermark : {watermark}")
print(f"load type        : {'INITIAL' if is_initial else 'INCREMENTAL'}")
print(f"window           : {start}  ->  {end}")
print(f"cursor           : {':updated_at' if config.USE_UPDATED_AT_CURSOR else 'created_date/closed_date fallback'}")
print(f"$where           : {where}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fetch and write
# MAGIC Wrapped in `RunLogger`, so this task writes a row to
# MAGIC `ops.pipeline_run_log` whether it succeeds or fails. On failure the
# MAGIC exception is logged and then re-raised, so the Databricks task goes
# MAGIC red and the job retry policy applies.

# COMMAND ----------

token = config.get_app_token(dbutils=dbutils)

with monitoring.RunLogger(spark, run_id, "ingest_bronze") as logger:
    client = NYC311Client(app_token=token)
    stats = FetchStats()

    # Tag every record with the page it arrived on, then write once. At this
    # window size (tens of thousands of rows) a single write is simplest; for
    # a much larger window you would write per page instead.
    tagged = []
    for page_index, page in enumerate(client.iter_pages(where=where, stats=stats), start=1):
        tagged.extend((page_index, rec) for rec in page)

    print(f"fetched {stats.rows_read:,} rows across {stats.pages_fetched} page(s), "
          f"{stats.total_retries} retry/retries")

    # Per-page detail, written even though the MERGE has not run yet.
    monitoring.log_api_pages(spark, run_id, stats.pages)

    result = bronze.write_bronze(spark, tagged, run_id)

    logger.set_counts(
        rows_read=result["rows_read"],
        rows_inserted=result["rows_inserted"],
        rows_skipped=result["rows_skipped"],
        pages_fetched=stats.pages_fetched,
    )

    print(
        f"bronze: read {result['rows_read']:,} | "
        f"inserted {result['rows_inserted']:,} | "
        f"skipped (already had this exact observation) {result['rows_skipped']:,}"
    )
    if result["new_fields"]:
        print(f"SCHEMA DRIFT - unmapped new fields: {result['new_fields']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Hand the window to the next task
# MAGIC Notebook 02 advances the watermark to this window's `end`, but only
# MAGIC after Silver succeeds. We pass the value through task values rather
# MAGIC than recomputing `now()` there, so both tasks agree on the window even
# MAGIC if the job takes minutes to run.

# COMMAND ----------

dbutils.jobs.taskValues.set(key="run_id", value=run_id)
dbutils.jobs.taskValues.set(key="window_end", value=end.isoformat())
print(f"passed run_id={run_id} window_end={end.isoformat()} to downstream tasks")

# COMMAND ----------

# MAGIC %md ## Page log for this run

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT page_number, offset, rows, status_code, retries, duration_s
        FROM {config.T_OPS_PAGE_LOG}
        WHERE run_id = '{run_id}'
        ORDER BY page_number
        """
    )
)
