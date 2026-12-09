"""Run logging: ops.pipeline_run_log, ops.api_page_log, ops.pipeline_watermarks DDL.

Every task of every run writes exactly one row to ops.pipeline_run_log,
whether it succeeded or failed. The pattern is:

    with RunLogger(spark, run_id, "silver_transform") as logger:
        ...do work...
        logger.set_counts(rows_read=..., rows_inserted=...)

On an exception the context manager logs status='FAILED' with the error
message and then re-raises, so the Databricks task still goes red and the
job's retry policy kicks in. We log first, re-raise second - never swallow.

Design note: per-page API detail goes in a separate ops.api_page_log rather
than being crammed into pipeline_run_log, because the grains differ (one row
per task-run vs one row per page attempt). pipeline_run_log carries the
pages_fetched rollup so the common question needs only one table.
"""

import os
import uuid
from datetime import datetime, timezone
from typing import List, Optional

from . import config


# ----------------------------------------------------------------------
# run_id
# ----------------------------------------------------------------------
def new_run_id() -> str:
    """Timestamped, sortable, unique. Readable in a demo."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{uuid.uuid4().hex[:8]}"


def resolve_run_id(dbutils=None) -> str:
    """Use the Databricks job run id when present so all four tasks of one
    job run share a run_id; otherwise mint a fresh one (interactive runs)."""
    job_run_id = os.environ.get("DATABRICKS_JOB_RUN_ID")
    if job_run_id:
        return f"job-{job_run_id}"

    if dbutils is not None:
        try:
            # Set as a job parameter so all tasks agree. See jobs/ bundle.
            value = dbutils.widgets.get("run_id")
            if value and value.strip() and not value.startswith("{{"):
                return value.strip()
        except Exception:
            pass

    return new_run_id()


# ----------------------------------------------------------------------
# DDL
# ----------------------------------------------------------------------
def create_ops_tables(spark) -> None:
    """Idempotent DDL for the three ops tables."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {config.T_OPS_RUN_LOG} (
            run_id          STRING,
            task_name       STRING,
            status          STRING,   -- RUNNING | SUCCESS | FAILED
            rows_read       BIGINT,
            rows_inserted   BIGINT,
            rows_updated    BIGINT,
            rows_skipped    BIGINT,
            rows_rejected   BIGINT,
            pages_fetched   INT,
            started_at      TIMESTAMP,
            ended_at        TIMESTAMP,
            duration_s      DOUBLE,
            error_message   STRING
        ) USING DELTA
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {config.T_OPS_PAGE_LOG} (
            run_id       STRING,
            page_number  INT,
            offset       INT,
            rows         INT,
            status_code  INT,
            retries      INT,
            duration_s   DOUBLE,
            error_message STRING,
            logged_at    TIMESTAMP
        ) USING DELTA
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {config.T_OPS_WATERMARKS} (
            pipeline_name STRING,
            watermark     TIMESTAMP,
            last_run_id   STRING,
            updated_at    TIMESTAMP
        ) USING DELTA
        """
    )


# ----------------------------------------------------------------------
# Page log
# ----------------------------------------------------------------------
def log_api_pages(spark, run_id: str, pages: List) -> None:
    """Append one row per page attempt. No-op when there are no pages."""
    if not pages:
        return

    now = datetime.now(timezone.utc)
    rows = [
        (
            run_id,
            int(p.page_number),
            int(p.offset),
            int(p.rows),
            int(p.status_code) if p.status_code is not None else None,
            int(p.retries),
            float(p.duration_s),
            p.error_message,
            now,
        )
        for p in pages
    ]
    schema = (
        "run_id STRING, page_number INT, offset INT, rows INT, "
        "status_code INT, retries INT, duration_s DOUBLE, "
        "error_message STRING, logged_at TIMESTAMP"
    )
    # format("delta") is explicit on purpose. Databricks defaults
    # spark.sql.sources.default to delta, but open-source Spark defaults to
    # parquet, which makes the append fail against an existing Delta table.
    # Stating the format keeps this portable and the intent obvious.
    spark.createDataFrame(rows, schema=schema).write.format("delta").mode(
        "append"
    ).saveAsTable(config.T_OPS_PAGE_LOG)


# ----------------------------------------------------------------------
# Run logger
# ----------------------------------------------------------------------
class RunLogger:
    """Context manager that writes one ops.pipeline_run_log row per task."""

    def __init__(self, spark, run_id: str, task_name: str):
        self.spark = spark
        self.run_id = run_id
        self.task_name = task_name
        self.started_at: Optional[datetime] = None
        self.counts = {
            "rows_read": 0,
            "rows_inserted": 0,
            "rows_updated": 0,
            "rows_skipped": 0,
            "rows_rejected": 0,
            "pages_fetched": 0,
        }

    def set_counts(self, **kwargs) -> None:
        """Record metrics. Unknown keys are rejected loudly to catch typos."""
        for key, value in kwargs.items():
            if key not in self.counts:
                raise KeyError(
                    f"Unknown metric '{key}'. Valid: {sorted(self.counts)}"
                )
            self.counts[key] = int(value or 0)

    def __enter__(self) -> "RunLogger":
        self.started_at = datetime.now(timezone.utc)
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> bool:
        ended_at = datetime.now(timezone.utc)
        duration = (ended_at - self.started_at).total_seconds()

        if exc_type is None:
            status, error_message = "SUCCESS", None
        else:
            status = "FAILED"
            # Truncated so one huge Spark stack trace cannot bloat the table.
            error_message = f"{exc_type.__name__}: {exc_value}"[:4000]

        row = [
            (
                self.run_id,
                self.task_name,
                status,
                self.counts["rows_read"],
                self.counts["rows_inserted"],
                self.counts["rows_updated"],
                self.counts["rows_skipped"],
                self.counts["rows_rejected"],
                self.counts["pages_fetched"],
                self.started_at,
                ended_at,
                round(duration, 3),
                error_message,
            )
        ]
        schema = (
            "run_id STRING, task_name STRING, status STRING, rows_read BIGINT, "
            "rows_inserted BIGINT, rows_updated BIGINT, rows_skipped BIGINT, "
            "rows_rejected BIGINT, pages_fetched INT, started_at TIMESTAMP, "
            "ended_at TIMESTAMP, duration_s DOUBLE, error_message STRING"
        )
        try:
            # Explicit delta format - see the note in log_api_pages.
            self.spark.createDataFrame(row, schema=schema).write.format(
                "delta"
            ).mode("append").saveAsTable(config.T_OPS_RUN_LOG)
        except Exception as log_exc:  # pragma: no cover
            # Never let a logging failure mask the real failure.
            print(f"WARNING: could not write run log: {log_exc}")

        # False = do not suppress. The exception propagates, the task fails,
        # and the job retry policy applies.
        return False
