# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC
# MAGIC Creates the four schemas and every table the pipeline needs, then
# MAGIC verifies that the API token resolves and the API is reachable.
# MAGIC
# MAGIC Idempotent: safe to run any number of times. All DDL is
# MAGIC `CREATE ... IF NOT EXISTS`, so re-running never drops data.
# MAGIC
# MAGIC Run this once before the first pipeline run, and again after any
# MAGIC change to a table definition.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Make `src/` importable
# MAGIC In a Databricks Git folder the notebook runs from `notebooks/`, so the
# MAGIC repo root (which holds `src/`) is one level up.

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if not os.path.isdir(os.path.join(repo_root, "src")):
    # Fallback for a job whose working directory is already the repo root.
    repo_root = os.path.abspath(os.getcwd())
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

print(f"repo_root = {repo_root}")
assert os.path.isdir(os.path.join(repo_root, "src")), "src/ not found on path"

# COMMAND ----------

from src import bronze, config, monitoring, silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Confirm the catalog
# MAGIC `config.CATALOG` defaults to `workspace` (Databricks Free Edition). If
# MAGIC the value printed below differs from `current_catalog()`, set the
# MAGIC `NYC311_CATALOG` environment variable or edit `src/config.py`.

# COMMAND ----------

current_catalog = spark.sql("SELECT current_catalog() AS c").collect()[0]["c"]
print(f"current_catalog() = {current_catalog}")
print(f"config.CATALOG    = {config.CATALOG}")

if current_catalog != config.CATALOG:
    print(
        "\nNOTE: these differ. The pipeline writes to config.CATALOG "
        f"({config.CATALOG}) using fully-qualified names, which is fine as "
        "long as that catalog exists and you can write to it."
    )

# COMMAND ----------

# MAGIC %md ## Create schemas

# COMMAND ----------

for schema in config.ALL_SCHEMAS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{schema}")
    print(f"ready: {config.CATALOG}.{schema}")

# COMMAND ----------

# MAGIC %md ## Create tables

# COMMAND ----------

monitoring.create_ops_tables(spark)
bronze.create_bronze_table(spark)
silver.create_silver_tables(spark)

for name in (
    config.T_BRONZE_RAW,
    config.T_SILVER_REQUESTS,
    config.T_SILVER_QUARANTINE,
    config.T_OPS_RUN_LOG,
    config.T_OPS_PAGE_LOG,
    config.T_OPS_WATERMARKS,
):
    count = spark.table(name).count()
    print(f"{name:60s} {count:>10,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the token resolves
# MAGIC Only the LENGTH and source of the token are printed. The token value
# MAGIC itself is never displayed, so this cell is safe to screenshot.

# COMMAND ----------

token = config.get_app_token(dbutils=dbutils)
print(f"token resolved: yes, length {len(token)} characters")
print("token value is intentionally NOT printed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify API reachability
# MAGIC One tiny request. Confirms outbound internet works from this workspace
# MAGIC and that the token is accepted.

# COMMAND ----------

from src.api_client import NYC311Client

client = NYC311Client(app_token=token, page_size=1)
records, page = client.fetch_page(offset=0, where=None, page_number=1)

print(f"HTTP {page.status_code}, {page.rows} row(s) in {page.duration_s}s")
print(f"fields returned: {len(records[0]) if records else 0}")
if records:
    drift = bronze.detect_new_fields(records[0])
    print(f"unmapped fields (preserved in raw_record): {drift or 'none'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: reset to a clean state for a demo
# MAGIC Uncomment and run ONLY when you deliberately want the next run to
# MAGIC behave like a first-ever load. This deletes data.

# COMMAND ----------

# from src import incremental
# spark.sql(f"TRUNCATE TABLE {config.T_BRONZE_RAW}")
# spark.sql(f"TRUNCATE TABLE {config.T_SILVER_REQUESTS}")
# spark.sql(f"TRUNCATE TABLE {config.T_SILVER_QUARANTINE}")
# spark.sql(f"TRUNCATE TABLE {config.T_OPS_RUN_LOG}")
# spark.sql(f"TRUNCATE TABLE {config.T_OPS_PAGE_LOG}")
# incremental.reset_watermark(spark)
# print("reset complete - next run will do an initial load")

# COMMAND ----------

print("Setup complete.")
