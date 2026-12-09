"""Watermark read/write and $where construction for incremental loads.

The contract, in order:
    1. read the stored watermark
    2. subtract INCREMENTAL_OVERLAP_HOURS to build the query window
    3. fetch + write Bronze + process Silver
    4. ONLY THEN advance the watermark

Step 4 is last on purpose. If anything in step 3 fails, the watermark is
untouched and the next run re-reads the same window. Re-reading is free
because every write is a MERGE on the business key.

Cursor choice (verified in Phase 0, docs/source_notes.md):
    :updated_at IS selectable and filterable on this dataset, so we use it.
    That catches every edit, including status changes to old requests.
    Caveat found in testing: the publisher stamps :updated_at in bulk, so
    thousands of rows share one timestamp. The overlap window absorbs that.
    If USE_UPDATED_AT_CURSOR is False we fall back to
    (created_date >= start OR closed_date >= start), which MISSES edits that
    change neither date - e.g. a descriptor correction. Documented in README.
"""

from datetime import datetime, timedelta, timezone
from typing import Optional

from . import config


# ----------------------------------------------------------------------
# Window computation (pure, testable)
# ----------------------------------------------------------------------
def compute_window(
    watermark: Optional[datetime],
    now: datetime,
    lookback_days: int = config.LOOKBACK_DAYS,
    overlap_hours: int = config.INCREMENTAL_OVERLAP_HOURS,
    initial_end_offset_days: int = config.INITIAL_END_OFFSET_DAYS,
) -> tuple:
    """Return (start, end, is_initial_load) as naive-UTC datetimes.

    First run  : start = now - lookback_days
                 end   = now - initial_end_offset_days   (demo aid)
    Later runs : start = watermark - overlap_hours
                 end   = now
    """
    now = _as_naive_utc(now)

    if watermark is None:
        start = now - timedelta(days=lookback_days)
        end = now - timedelta(days=initial_end_offset_days)
        if end <= start:
            raise ValueError(
                f"INITIAL_END_OFFSET_DAYS ({initial_end_offset_days}) must be "
                f"smaller than LOOKBACK_DAYS ({lookback_days}); the initial "
                "window would otherwise be empty."
            )
        return start, end, True

    start = _as_naive_utc(watermark) - timedelta(hours=overlap_hours)
    end = now
    if end <= start:
        # Clock skew or a watermark somehow ahead of now. Re-read the overlap
        # rather than build an inverted window that returns nothing.
        end = start + timedelta(hours=overlap_hours)
    return start, end, False


def _as_naive_utc(value: datetime) -> datetime:
    """Socrata floating timestamps have no zone; keep everything naive UTC."""
    if value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def to_soda_literal(value: datetime) -> str:
    """Socrata floating-timestamp literal: 2026-12-02T00:00:00.000"""
    return _as_naive_utc(value).strftime("%Y-%m-%dT%H:%M:%S.000")


def build_where(
    start: datetime,
    end: datetime,
    use_updated_at: bool = config.USE_UPDATED_AT_CURSOR,
) -> str:
    """SoQL $where for the window. End is exclusive to avoid double-counting
    the boundary row between consecutive runs."""
    lo, hi = to_soda_literal(start), to_soda_literal(end)

    if use_updated_at:
        return f":updated_at >= '{lo}' AND :updated_at < '{hi}'"

    # Fallback: date-based. Note the OR - a request created before the window
    # but closed inside it must still be picked up so its closure lands.
    return (
        f"((created_date >= '{lo}' AND created_date < '{hi}') "
        f"OR (closed_date >= '{lo}' AND closed_date < '{hi}'))"
    )


# ----------------------------------------------------------------------
# Watermark persistence (needs Spark)
# ----------------------------------------------------------------------
def read_watermark(spark, pipeline_name: str = config.PIPELINE_NAME) -> Optional[datetime]:
    """Stored watermark, or None if this pipeline has never completed a run."""
    rows = spark.sql(
        f"""
        SELECT watermark
        FROM {config.T_OPS_WATERMARKS}
        WHERE pipeline_name = '{pipeline_name}'
        """
    ).collect()
    if not rows or rows[0]["watermark"] is None:
        return None
    return rows[0]["watermark"]


def advance_watermark(
    spark,
    new_watermark: datetime,
    run_id: str,
    pipeline_name: str = config.PIPELINE_NAME,
) -> None:
    """MERGE the watermark forward. Never moves it backwards.

    Call this ONLY after Bronze and Silver have both succeeded.
    """
    literal = _as_naive_utc(new_watermark).strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(
        f"""
        MERGE INTO {config.T_OPS_WATERMARKS} AS target
        USING (
            SELECT '{pipeline_name}' AS pipeline_name,
                   TIMESTAMP '{literal}' AS watermark,
                   '{run_id}' AS last_run_id,
                   current_timestamp() AS updated_at
        ) AS source
        ON target.pipeline_name = source.pipeline_name
        WHEN MATCHED AND source.watermark > target.watermark THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def reset_watermark(spark, pipeline_name: str = config.PIPELINE_NAME) -> None:
    """Delete the watermark so the next run does a fresh initial load.
    Used by 00_setup.py when you deliberately want a clean-state demo."""
    spark.sql(
        f"DELETE FROM {config.T_OPS_WATERMARKS} "
        f"WHERE pipeline_name = '{pipeline_name}'"
    )
