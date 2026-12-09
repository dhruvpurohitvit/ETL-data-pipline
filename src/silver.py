"""Silver layer: clean, typed, current state + quarantine.

Two tables:

  silver.requests     grain = one row per unique_key, holding the CURRENT
                      known state of that service request. Updated in place
                      as the request progresses (open -> closed).
  silver.quarantine   grain = one row per (run_id, unique_key, rule_name) -
                      i.e. one row per violation per run. Holds the reason,
                      the severity and the full raw record so a rejected row
                      can always be explained and replayed.

Flow:
  Bronze latest-observation-per-key
    -> apply quality rules (one Python UDF, src/quality.py)
    -> mark batch duplicates
    -> split rejected / accepted
    -> write every violation to quarantine
    -> MERGE accepted rows into silver.requests on unique_key

The MERGE only updates when the content hash actually differs AND the
incoming record is not older than what we already stored. That second guard
matters: with an overlap window we can legitimately re-read an older
observation of a request, and we must not overwrite newer state with it.
"""

import logging
from typing import Dict, Optional

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from . import config, quality

log = logging.getLogger(__name__)

# Return type of the quality UDF.
VIOLATION_SCHEMA = ArrayType(
    StructType(
        [
            StructField("rule_name", StringType(), True),
            StructField("reason", StringType(), True),
            StructField("severity", StringType(), True),
        ]
    )
)


def violations_udf():
    """UDF wrapping quality.evaluate_record_json.

    A Python UDF is row-at-a-time, which is slower than native SQL. At our
    volume (tens of thousands of rows per run) that is a few seconds, and in
    exchange the quality rules exist exactly once, in plain Python, unit
    tested without Spark. See README 'What I'd change for production' for the
    native-expression rewrite this would need at much larger scale.
    """
    return F.udf(quality.evaluate_record_json, VIOLATION_SCHEMA)


# ----------------------------------------------------------------------
# DDL
# ----------------------------------------------------------------------
def create_silver_tables(spark) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {config.T_SILVER_REQUESTS} (
            unique_key          STRING  NOT NULL,
            created_date        TIMESTAMP,
            closed_date         TIMESTAMP,
            due_date            TIMESTAMP,
            resolution_updated_date TIMESTAMP,
            agency              STRING,
            agency_name         STRING,
            complaint_type      STRING,
            descriptor          STRING,
            location_type       STRING,
            status              STRING,
            resolution_description STRING,
            incident_zip        STRING,
            incident_address    STRING,
            street_name         STRING,
            city                STRING,
            borough             STRING,
            community_board     STRING,
            council_district    STRING,
            police_precinct     STRING,
            open_data_channel_type STRING,
            latitude            DOUBLE,
            longitude           DOUBLE,
            is_closed           BOOLEAN,
            resolution_hours    DOUBLE,
            record_hash         STRING,
            source_updated_at   TIMESTAMP,
            run_id              STRING,
            ingested_at         TIMESTAMP,
            processed_at        TIMESTAMP
        ) USING DELTA
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {config.T_SILVER_QUARANTINE} (
            unique_key   STRING,
            rule_name    STRING,
            reason       STRING,
            severity     STRING,
            is_rejected  BOOLEAN,
            raw_record   STRING,
            run_id       STRING,
            rejected_at  TIMESTAMP
        ) USING DELTA
        """
    )


# ----------------------------------------------------------------------
# Typing / cleaning
# ----------------------------------------------------------------------
def _clean_string(column):
    """Trim, then map source placeholders to NULL.

    Mirrors quality.clean_text. Both read config.NULL_PLACEHOLDERS, so the
    list of placeholder values lives in exactly one place.
    """
    trimmed = F.trim(column)
    return (
        F.when(F.lower(trimmed).isin(list(config.NULL_PLACEHOLDERS)), None)
        .when(trimmed == "", None)
        .otherwise(trimmed)
    )


def _parse_ts(column):
    """Parse a Socrata timestamp, returning NULL if it cannot be parsed.

    Two shapes arrive from this API and they differ:
      business fields  2026-12-07T17:10:25.000   (floating, no zone)
      system fields    2026-12-09T02:30:48.302Z  (UTC, trailing Z)

    The trailing Z (or an explicit offset) is stripped before parsing. That
    is not cosmetic: Spark's post-3.0 parser REJECTS the trailing Z for these
    patterns and raises SparkUpgradeException rather than returning NULL,
    which fails the whole task. Since source_updated_at carries a Z on every
    single row, leaving this unhandled breaks every run.

    Mirrors quality.parse_timestamp, which strips Z the same way - the rules
    and the typing must agree on what "parseable" means.

    We treat these as naive UTC and do not convert; see README assumption 6.
    """
    cleaned = F.regexp_replace(
        _clean_string(column), r"(Z|[+-]\d{2}:?\d{2})$", ""
    )
    return F.coalesce(
        F.to_timestamp(cleaned, "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        F.to_timestamp(cleaned, "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(cleaned, "yyyy-MM-dd HH:mm:ss.SSS"),
        F.to_timestamp(cleaned, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(cleaned, "yyyy-MM-dd"),
    )


def typed_requests(bronze_df):
    """Cast and clean Bronze strings into the Silver shape.

    Coordinate and ZIP values that failed a quality rule are nulled here -
    the rule logged the reason to quarantine, and the field is unusable, so
    keeping the bad value would only let it leak into Gold.
    """
    lat = _clean_string(F.col("latitude")).cast("double")
    lon = _clean_string(F.col("longitude")).cast("double")

    # Mirrors quality.rule_coordinates_* : present, numerically sane, not the
    # (0,0) null-island sentinel, and inside the NYC box. Anything else is
    # nulled here because the rule already logged why.
    coords_valid = (
        lat.isNotNull()
        & lon.isNotNull()
        & lat.between(*config.LAT_VALID_RANGE)
        & lon.between(*config.LON_VALID_RANGE)
        & ~((lat == 0.0) & (lon == 0.0))
        & lat.between(config.NYC_LAT_MIN, config.NYC_LAT_MAX)
        & lon.between(config.NYC_LON_MIN, config.NYC_LON_MAX)
    )

    zip_clean = _clean_string(F.col("incident_zip"))
    zip_valid = zip_clean.rlike(config.ZIP_PATTERN) & zip_clean.cast("int").between(
        *config.ZIP_NUMERIC_RANGE
    )

    created = _parse_ts(F.col("created_date"))
    closed = _parse_ts(F.col("closed_date"))

    # Only a closure that is at or after creation counts as a real closure.
    valid_closure = closed.isNotNull() & (closed >= created)

    return bronze_df.select(
        _clean_string(F.col("unique_key")).alias("unique_key"),
        created.alias("created_date"),
        F.when(valid_closure, closed).alias("closed_date"),
        _parse_ts(F.col("due_date")).alias("due_date"),
        _parse_ts(F.col("resolution_action_updated_date")).alias(
            "resolution_updated_date"
        ),
        F.upper(_clean_string(F.col("agency"))).alias("agency"),
        _clean_string(F.col("agency_name")).alias("agency_name"),
        _clean_string(F.col("complaint_type")).alias("complaint_type"),
        _clean_string(F.col("descriptor")).alias("descriptor"),
        _clean_string(F.col("location_type")).alias("location_type"),
        _clean_string(F.col("status")).alias("status"),
        _clean_string(F.col("resolution_description")).alias("resolution_description"),
        # ZIP stays STRING - it is an identifier, not a number. Casting it to
        # int would destroy any leading zero.
        F.when(zip_valid, zip_clean).alias("incident_zip"),
        _clean_string(F.col("incident_address")).alias("incident_address"),
        _clean_string(F.col("street_name")).alias("street_name"),
        F.upper(_clean_string(F.col("city"))).alias("city"),
        F.upper(_clean_string(F.col("borough"))).alias("borough"),
        _clean_string(F.col("community_board")).alias("community_board"),
        _clean_string(F.col("council_district")).alias("council_district"),
        _clean_string(F.col("police_precinct")).alias("police_precinct"),
        _clean_string(F.col("open_data_channel_type")).alias("open_data_channel_type"),
        F.when(coords_valid, lat).alias("latitude"),
        F.when(coords_valid, lon).alias("longitude"),
        valid_closure.alias("is_closed"),
        # Measure computed once, here, so every downstream query agrees.
        F.when(
            valid_closure,
            F.round(
                (F.unix_timestamp(closed) - F.unix_timestamp(created)) / 3600.0, 2
            ),
        ).alias("resolution_hours"),
        F.col("record_hash"),
        _parse_ts(F.col("source_updated_at")).alias("source_updated_at"),
        F.col("run_id"),
        F.col("ingested_at"),
        F.current_timestamp().alias("processed_at"),
    )


# ----------------------------------------------------------------------
# Main transform
# ----------------------------------------------------------------------
def process_silver(spark, bronze_df, run_id: str) -> Dict:
    """Validate, quarantine and MERGE one batch into silver.requests.

    Returns counts: rows_read, rows_inserted, rows_updated, rows_skipped,
    rows_rejected.
    """
    # Cache: this frame is scanned several times (violations, split, merge).
    batch = bronze_df.cache()
    rows_read = batch.count()

    result = {
        "rows_read": rows_read,
        "rows_inserted": 0,
        "rows_updated": 0,
        "rows_skipped": 0,
        "rows_rejected": 0,
    }
    if rows_read == 0:
        log.info("Silver: nothing to process for run %s", run_id)
        batch.unpersist()
        return result

    # ---- 1. record-level rules -------------------------------------
    evaluated = batch.withColumn("violations", violations_udf()(F.col("raw_record")))

    # ---- 2. batch-level duplicate rule -----------------------------
    # Silver is fed every Bronze observation from this run, NOT a pre-collapsed
    # one-row-per-key set, so this rule does real work: with a 24h overlap
    # window a request that changed twice genuinely arrives twice. We keep the
    # newest observation, log the rest, and never let MERGE see two source
    # rows for one target key (which Delta rejects outright).
    dup_window = Window.partitionBy("unique_key").orderBy(
        F.col("source_updated_at").desc_nulls_last(),
        F.col("ingested_at").desc(),
        F.col("record_hash").desc(),
    )
    evaluated = evaluated.withColumn("_dup_rank", F.row_number().over(dup_window))

    duplicate_violation = F.array(
        F.struct(
            F.lit(quality.DUPLICATE_RULE_NAME).alias("rule_name"),
            F.concat(
                F.lit("unique_key appeared more than once in this batch; kept "),
                F.lit("the observation with the newest source_updated_at and "),
                F.lit("logged this one (rank "),
                F.col("_dup_rank").cast("string"),
                F.lit(")"),
            ).alias("reason"),
            F.lit(quality.WARNING).alias("severity"),
        )
    )

    # Cache here: the frame below is scanned several times (quarantine,
    # accepted split, rejected count, MERGE). Keep a handle to the cached
    # frame itself - later withColumn calls return NEW frames, so
    # unpersisting the reassigned variable would leave this one in memory.
    evaluated = evaluated.withColumn(
        "violations",
        F.when(
            F.col("_dup_rank") > 1,
            F.concat(F.col("violations"), duplicate_violation),
        ).otherwise(F.col("violations")),
    )
    cached_evaluated = evaluated.cache()
    evaluated = cached_evaluated

    # ---- 3. split rejected / accepted ------------------------------
    rejecting = list(quality.REJECTING_SEVERITIES)
    has_rejecting = F.size(
        F.filter(F.col("violations"), lambda v: v["severity"].isin(rejecting))
    ) > 0

    evaluated = evaluated.withColumn("_rejected", has_rejecting)

    # ---- 4. quarantine: every violation, rejected or warning -------
    quarantined = (
        evaluated.filter(F.size(F.col("violations")) > 0)
        .select(
            F.col("unique_key"),
            F.col("raw_record"),
            F.col("_rejected"),
            F.explode(F.col("violations")).alias("v"),
        )
        .select(
            F.col("unique_key"),
            F.col("v.rule_name").alias("rule_name"),
            F.col("v.reason").alias("reason"),
            F.col("v.severity").alias("severity"),
            F.col("_rejected").alias("is_rejected"),
            F.col("raw_record"),
            F.lit(run_id).alias("run_id"),
            F.current_timestamp().alias("rejected_at"),
        )
    )

    # Idempotent: a re-run of the same run_id replaces that run's rows rather
    # than appending them twice.
    spark.sql(
        f"DELETE FROM {config.T_SILVER_QUARANTINE} WHERE run_id = '{run_id}'"
    )
    # format("delta") explicitly: Databricks defaults to delta but
    # open-source Spark defaults to parquet, which fails against an existing
    # Delta table.
    quarantined.write.format("delta").mode("append").saveAsTable(
        config.T_SILVER_QUARANTINE
    )

    # ---- 5. accepted rows -> MERGE ---------------------------------
    # Rejected rows are dropped here; batch duplicates beyond rank 1 are
    # dropped too (already logged above).
    accepted_bronze = evaluated.filter(
        (~F.col("_rejected")) & (F.col("_dup_rank") == 1)
    ).drop("violations", "_rejected", "_dup_rank")

    # Count ROWS, not distinct keys, so that
    # read = rejected + inserted + updated + skipped holds exactly (the
    # assertions task checks this). A rejected row with a null unique_key
    # still counts, which a COUNT(DISTINCT) would silently drop.
    result["rows_rejected"] = evaluated.filter(F.col("_rejected")).count()

    typed = typed_requests(accepted_bronze)
    typed.createOrReplaceTempView("silver_staging")

    merge_metrics = spark.sql(
        f"""
        MERGE INTO {config.T_SILVER_REQUESTS} AS target
        USING silver_staging AS source
          ON target.unique_key = source.unique_key

        -- Content changed AND the incoming observation is not older than what
        -- we hold. The NULL-safe coalesce keeps the comparison working when
        -- the source has no :updated_at value.
        WHEN MATCHED
         AND source.record_hash <> target.record_hash
         AND coalesce(source.source_updated_at, source.ingested_at)
             >= coalesce(target.source_updated_at, target.ingested_at)
        THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *
        """
    ).collect()

    if merge_metrics:
        m = merge_metrics[0].asDict()
        result["rows_inserted"] = int(m.get("num_inserted_rows") or 0)
        result["rows_updated"] = int(m.get("num_updated_rows") or 0)

    # Everything read that MERGE did not write and that was not rejected.
    # Two things land here, both legitimately "not applied":
    #   - unchanged records (same record_hash as Silver already holds)
    #   - superseded duplicates (rank > 1 within this batch, already logged)
    result["rows_skipped"] = (
        rows_read
        - result["rows_rejected"]
        - result["rows_inserted"]
        - result["rows_updated"]
    )

    batch.unpersist()
    cached_evaluated.unpersist()
    return result


def quarantine_summary(spark, run_id: Optional[str] = None):
    """Rule-by-rule counts, for DATA_QUALITY.md and the assertions notebook."""
    where = f"WHERE run_id = '{run_id}'" if run_id else ""
    return spark.sql(
        f"""
        SELECT rule_name,
               severity,
               is_rejected,
               COUNT(*)                     AS violations,
               COUNT(DISTINCT unique_key)   AS distinct_requests
        FROM {config.T_SILVER_QUARANTINE}
        {where}
        GROUP BY rule_name, severity, is_rejected
        ORDER BY violations DESC
        """
    )
