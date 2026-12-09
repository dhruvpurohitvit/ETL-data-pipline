"""Gold layer: star schema, rebuilt from Silver with CREATE OR REPLACE.

Grains (also in README, repeated here because this is where they are enforced):

  fact_service_requests  one row per service request (unique_key), holding its
                         LATEST state. This is a transaction-style fact at
                         request grain, not a snapshot - so counting rows
                         counts requests, with no double counting.
  dim_agency             one row per agency code
  dim_complaint_type     one row per (complaint_type, descriptor) pair
  dim_location           one row per (borough, incident_zip, community_board)
  dim_date               one row per calendar date, covering the Silver range

Surrogate keys are SHA-256 hashes of the business key, not sequences.
Reasons, in order of importance:
  1. The whole layer is rebuildable with CREATE OR REPLACE. A sequence would
     renumber on every rebuild and break any saved query or screenshot.
  2. Key generation needs no lookup against the existing dimension, so fact
     and dimension can be built independently and still join.
  3. They are reproducible: the same business key always yields the same key,
     so a rebuild is verifiable.
The cost is wide 64-char keys and no human readability - fine at this scale,
and noted in README as something to revisit for a large warehouse.

Rebuild rather than incremental MERGE because Silver is already the current
state and is small (tens of thousands of rows). A full rebuild is simpler to
explain, trivially idempotent, and takes seconds.
"""

import logging

from pyspark.sql import functions as F

from . import config

log = logging.getLogger(__name__)

# Dimension member used when a fact has no value for that dimension, so every
# foreign key resolves and no fact is lost to an inner join.
UNKNOWN_KEY = "UNKNOWN"


def _surrogate_key(*columns):
    """Deterministic SHA-256 over the business key parts.

    coalesce to a literal so NULL does not poison the hash, and a separator
    that cannot occur in the data so ('a','bc') and ('ab','c') differ.
    """
    parts = [F.coalesce(c.cast("string"), F.lit(UNKNOWN_KEY)) for c in columns]
    return F.sha2(F.concat_ws("||", *parts), 256)


# ----------------------------------------------------------------------
# Dimensions
# ----------------------------------------------------------------------
def build_dim_agency(spark) -> int:
    df = (
        spark.table(config.T_SILVER_REQUESTS)
        .groupBy("agency")
        .agg(
            # agency_name occasionally varies in spelling for one code; take
            # the most recently seen value rather than an arbitrary one.
            F.max(F.struct("ingested_at", "agency_name"))["agency_name"].alias(
                "agency_name"
            ),
            F.count("*").alias("request_count"),
        )
        .withColumn("agency_key", _surrogate_key(F.col("agency")))
        .select("agency_key", "agency", "agency_name", "request_count")
    )
    df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(
        config.T_GOLD_DIM_AGENCY
    )
    return spark.table(config.T_GOLD_DIM_AGENCY).count()


def build_dim_complaint_type(spark) -> int:
    df = (
        spark.table(config.T_SILVER_REQUESTS)
        .select("complaint_type", "descriptor")
        .distinct()
        .withColumn(
            "complaint_type_key",
            _surrogate_key(F.col("complaint_type"), F.col("descriptor")),
        )
        .select("complaint_type_key", "complaint_type", "descriptor")
    )
    df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(
        config.T_GOLD_DIM_COMPLAINT
    )
    return spark.table(config.T_GOLD_DIM_COMPLAINT).count()


def build_dim_location(spark) -> int:
    df = (
        spark.table(config.T_SILVER_REQUESTS)
        .groupBy("borough", "incident_zip", "community_board")
        .agg(
            # Representative point for the group, ignoring rows with no
            # geocode. Only meaningful at ZIP grain, which is why it is here
            # and not on the fact.
            F.round(F.avg("latitude"), 6).alias("centroid_latitude"),
            F.round(F.avg("longitude"), 6).alias("centroid_longitude"),
            F.count("*").alias("request_count"),
        )
        .withColumn(
            "location_key",
            _surrogate_key(
                F.col("borough"), F.col("incident_zip"), F.col("community_board")
            ),
        )
        .select(
            "location_key",
            "borough",
            "incident_zip",
            "community_board",
            "centroid_latitude",
            "centroid_longitude",
            "request_count",
        )
    )
    df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(
        config.T_GOLD_DIM_LOCATION
    )
    return spark.table(config.T_GOLD_DIM_LOCATION).count()


def build_dim_date(spark) -> int:
    """Calendar covering every date Silver references, padded a little.

    Built with sequence() from the real Silver min/max so it never has gaps
    and never needs maintenance when the window moves.
    """
    bounds = spark.sql(
        f"""
        SELECT
            date_sub(CAST(MIN(created_date) AS DATE), 1) AS start_date,
            date_add(
                CAST(GREATEST(MAX(created_date),
                              COALESCE(MAX(closed_date), MAX(created_date)))
                     AS DATE), 1) AS end_date
        FROM {config.T_SILVER_REQUESTS}
        """
    ).collect()[0]

    if bounds["start_date"] is None:
        raise ValueError(
            "silver.requests is empty - run the Silver task before Gold."
        )

    df = spark.sql(
        f"""
        SELECT
            sha2(CAST(d AS STRING), 256)  AS date_key,
            d                             AS calendar_date,
            YEAR(d)                       AS year,
            QUARTER(d)                    AS quarter,
            MONTH(d)                      AS month,
            DATE_FORMAT(d, 'MMMM')        AS month_name,
            DAY(d)                        AS day_of_month,
            WEEKOFYEAR(d)                 AS week_of_year,
            DAYOFWEEK(d)                  AS day_of_week,
            DATE_FORMAT(d, 'EEEE')        AS day_name,
            DAYOFWEEK(d) IN (1, 7)        AS is_weekend
        FROM (
            SELECT EXPLODE(SEQUENCE(
                DATE '{bounds["start_date"]}',
                DATE '{bounds["end_date"]}',
                INTERVAL 1 DAY)) AS d
        )
        """
    )
    df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(
        config.T_GOLD_DIM_DATE
    )
    return spark.table(config.T_GOLD_DIM_DATE).count()


# ----------------------------------------------------------------------
# Fact
# ----------------------------------------------------------------------
def build_fact_service_requests(spark) -> int:
    """One row per unique_key, latest state, with dimension foreign keys.

    The keys are recomputed with the same _surrogate_key expression used by
    the dimensions, so no join is needed to resolve them and FK integrity is
    structural rather than hopeful. The assertions task still verifies it.
    """
    silver = spark.table(config.T_SILVER_REQUESTS)

    fact = silver.select(
        F.col("unique_key"),
        # Foreign keys
        _surrogate_key(F.col("agency")).alias("agency_key"),
        _surrogate_key(F.col("complaint_type"), F.col("descriptor")).alias(
            "complaint_type_key"
        ),
        _surrogate_key(
            F.col("borough"), F.col("incident_zip"), F.col("community_board")
        ).alias("location_key"),
        F.sha2(F.col("created_date").cast("date").cast("string"), 256).alias(
            "created_date_key"
        ),
        F.when(
            F.col("closed_date").isNotNull(),
            F.sha2(F.col("closed_date").cast("date").cast("string"), 256),
        ).alias("closed_date_key"),
        # Degenerate dimensions - low cardinality, no separate table earns
        # its keep, so they sit on the fact.
        F.col("status"),
        F.col("open_data_channel_type"),
        # Dates kept alongside the keys so ad-hoc SQL does not have to join
        # dim_date just to filter a range.
        F.col("created_date"),
        F.col("closed_date"),
        F.col("due_date"),
        # Measures
        F.col("is_closed"),
        F.col("resolution_hours"),
        # Age of an open request as of now; NULL once closed, so the two
        # measures are never both populated and cannot be summed by mistake.
        F.when(
            ~F.col("is_closed"),
            F.round(
                (F.unix_timestamp(F.current_timestamp())
                 - F.unix_timestamp(F.col("created_date"))) / 86400.0,
                2,
            ),
        ).alias("open_age_days"),
        F.col("latitude"),
        F.col("longitude"),
        # Lineage back to Silver / Bronze
        F.col("record_hash"),
        F.col("run_id").alias("last_run_id"),
        F.current_timestamp().alias("gold_built_at"),
    )

    fact.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(
        config.T_GOLD_FACT
    )
    return spark.table(config.T_GOLD_FACT).count()


# ----------------------------------------------------------------------
# Orchestration for the notebook
# ----------------------------------------------------------------------
def build_gold(spark) -> dict:
    """Rebuild every Gold table. Dimensions first, then the fact."""
    counts = {
        "dim_agency": build_dim_agency(spark),
        "dim_complaint_type": build_dim_complaint_type(spark),
        "dim_location": build_dim_location(spark),
        "dim_date": build_dim_date(spark),
    }
    counts["fact_service_requests"] = build_fact_service_requests(spark)
    for name, count in counts.items():
        log.info("gold.%s: %s rows", name, count)
    return counts
