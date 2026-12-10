# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Business queries
# MAGIC
# MAGIC Runs the 5 analysis queries from `queries.sql` and saves each answer
# MAGIC as a report table in the Gold schema, so every scheduled run leaves
# MAGIC fresh answers that anyone can open, query or put on a dashboard:
# MAGIC
# MAGIC | Table | Question |
# MAGIC |---|---|
# MAGIC | `rpt_requests_by_borough` | Which borough files the most requests? |
# MAGIC | `rpt_resolution_by_agency` | Which agencies take longest to close requests? |
# MAGIC | `rpt_open_backlog` | Where is the open backlog, and how old is it? |
# MAGIC | `rpt_top_complaint_types` | What are the top complaints, and when do they peak? |
# MAGIC | `rpt_top_zips` | Which ZIPs file the most, and about what? |
# MAGIC
# MAGIC Runs after the assertions task, so reports are only rebuilt from data
# MAGIC that passed every check. `queries.sql` is read at run time: there is
# MAGIC no second copy of the SQL to drift out of step.

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if not os.path.isdir(os.path.join(repo_root, "src")):
    repo_root = os.path.abspath(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

from src import config, monitoring, reports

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
        "WHERE task_name = 'gold_model' "
        "ORDER BY started_at DESC LIMIT 1"
    ).collect()[0]["run_id"]
print(f"run_id = {run_id}")

# COMMAND ----------

# MAGIC %md ## Build the report tables

# COMMAND ----------

with open(os.path.join(repo_root, "queries.sql"), encoding="utf-8") as f:
    sql_text = f.read()
statements = reports.build_report_statements(sql_text)
queries = reports.analysis_queries(sql_text)

# queries.sql uses short table names (fact_service_requests, dim_agency...),
# so point the session at the Gold schema from config, not a hardcoded one.
spark.sql(f"USE CATALOG {config.CATALOG}")
spark.sql(f"USE SCHEMA {config.GOLD_SCHEMA}")

with monitoring.RunLogger(spark, run_id, "business_queries") as logger:
    total_rows = 0
    for target, statement in statements:
        spark.sql(statement)
        rows = spark.table(target).count()
        total_rows += rows
        print(f"{target:60s} {rows:>6,} rows")

    # rows_read = queries run, rows_inserted = report rows written.
    logger.set_counts(rows_read=len(statements), rows_inserted=total_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The answers
# MAGIC Shown from the queries themselves rather than the saved tables, because
# MAGIC a table does not keep the ORDER BY of the query that created it.

# COMMAND ----------

for (target, _), query in zip(statements, queries):
    print(target)
    display(spark.sql(query))
