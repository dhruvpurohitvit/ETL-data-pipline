# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Business queries
# MAGIC
# MAGIC The last task of the job. Runs the 10 analysis queries from
# MAGIC `queries.sql` and leaves two kinds of output in the Gold schema:
# MAGIC
# MAGIC 1. **`rpt_business_answers`** - one row per question: the question, the
# MAGIC    Gold tables the query reads, and the answer in a plain sentence.
# MAGIC    Start here.
# MAGIC 2. **One report table per question** - the full result behind each
# MAGIC    answer, and the data behind the dashboard in `dashboards/`:
# MAGIC
# MAGIC | # | Question | Report table |
# MAGIC |---|---|---|
# MAGIC | 1 | Which borough has the most 311 requests? | `rpt_requests_by_borough` |
# MAGIC | 2 | Which agencies take the longest to close a request? | `rpt_resolution_by_agency` |
# MAGIC | 3 | Where is the open backlog, and how old is it? | `rpt_open_backlog` |
# MAGIC | 4 | What are the most common complaints, and when do they peak? | `rpt_top_complaint_types` |
# MAGIC | 5 | Which ZIP codes file the most requests, and about what? | `rpt_top_zips` |
# MAGIC | 6 | What share of each agency's requests is resolved within 1 and 7 days? | `rpt_agency_sla` |
# MAGIC | 7 | How do people report problems, and does it differ by borough? | `rpt_channel_mix_by_borough` |
# MAGIC | 8 | Which kinds of problem wait longest for a fix? | `rpt_slowest_complaint_types` |
# MAGIC | 9 | For the same complaint, is any borough served much slower? | `rpt_borough_equity` |
# MAGIC | 10 | Is the City keeping up: opened vs closed per day? | `rpt_daily_opened_vs_closed` |
# MAGIC
# MAGIC Runs after the assertions task, so answers are only rebuilt from data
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
    answers = []
    total_rows = 0
    for question_no, (report, (target, statement), query) in enumerate(
        zip(reports.REPORTS, statements, queries), start=1
    ):
        spark.sql(statement)
        # Read back in the query's own ORDER BY - a saved table does not
        # keep row order, and the answer wording relies on it (first row =
        # biggest, slowest...).
        rows = [r.asDict() for r in spark.sql(query).collect()]
        answers.append(reports.build_answer(question_no, report, query, rows))
        total_rows += len(rows)
        print(f"Q{question_no:<3} {target:60s} {len(rows):>4} rows")

    answers_table = config.table(config.GOLD_SCHEMA, reports.ANSWERS_TABLE)
    (
        spark.createDataFrame(answers)
        .selectExpr(
            "CAST(question_no AS INT) AS question_no",
            "question",
            "answer",
            "gold_tables_used",
            "report_table",
            "CAST(result_rows AS INT) AS result_rows",
            f"'{run_id}' AS run_id",
            "current_timestamp() AS generated_at",
        )
        .write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(answers_table)
    )
    print(f"\nanswers written to {answers_table}")

    # rows_read = queries run, rows_inserted = report rows written.
    logger.set_counts(rows_read=len(statements), rows_inserted=total_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The answers
# MAGIC The same text is in `rpt_business_answers`, so it can be read later
# MAGIC without opening this run.

# COMMAND ----------

for a in answers:
    print(f"Q{a['question_no']}. {a['question']}")
    print(f"    Gold tables : {a['gold_tables_used']}")
    print(f"    Full result : {a['report_table']}  ({a['result_rows']} rows)")
    print(f"    Answer      : {a['answer']}")
    print()

# COMMAND ----------

display(spark.table(answers_table).orderBy("question_no"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The full result behind each answer

# COMMAND ----------

for (target, _), query in zip(statements, queries):
    print(target)
    display(spark.sql(query))
