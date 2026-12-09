"""Bronze layer: append-only history of observations from the API.

Grain: one row per (unique_key, record_hash) - i.e. one row per DISTINCT
OBSERVED STATE of a service request. Seeing an unchanged record again adds
nothing; seeing a changed record adds a new row. So Bronze doubles as a
cheap change history without a separate SCD table.

Why MERGE and not append: the assignment requires a re-run to produce no
duplicates. With a plain append, re-running the same window would double the
table. MERGE on the composite key makes the write idempotent.

IMPORTANT - record_hash excludes Socrata's system fields (:id, :created_at,
:updated_at, :version). The publisher re-stamps :updated_at in bulk on every
dataset refresh even when the record's content is identical. Hashing it would
make every record look changed on every run, so Bronze would grow forever
and "re-run inserts 0 rows" would never hold. Verified in Phase 0: thousands
of rows share one :updated_at value.
"""

import hashlib
import json
import logging
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Tuple

from . import config

log = logging.getLogger(__name__)

# Socrata system fields we keep as columns but EXCLUDE from the hash.
SYSTEM_FIELD_MAP = {
    ":id": "source_id",
    ":created_at": "source_created_at",
    ":updated_at": "source_updated_at",
    ":version": "source_version",
}

# Business fields observed on this dataset in Phase 0. All are kept as STRING
# in Bronze - Bronze stores what the API said, typing happens in Silver.
SOURCE_FIELDS = (
    "unique_key",
    "created_date",
    "closed_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "descriptor_2",
    "location_type",
    "incident_zip",
    "incident_address",
    "street_name",
    "cross_street_1",
    "cross_street_2",
    "intersection_street_1",
    "intersection_street_2",
    "address_type",
    "city",
    "landmark",
    "facility_type",
    "status",
    "due_date",
    "resolution_description",
    "resolution_action_updated_date",
    "community_board",
    "bbl",
    "borough",
    "x_coordinate_state_plane",
    "y_coordinate_state_plane",
    "open_data_channel_type",
    "park_facility_name",
    "park_borough",
    "vehicle_type",
    "taxi_company_borough",
    "taxi_pick_up_location",
    "bridge_highway_name",
    "bridge_highway_direction",
    "road_ramp",
    "bridge_highway_segment",
    "council_district",
    "police_precinct",
    "latitude",
    "longitude",
)

# Ingestion metadata added by us.
META_FIELDS = ("run_id", "ingested_at", "page_number", "record_hash", "raw_record")

BRONZE_COLUMNS = (
    SOURCE_FIELDS
    + tuple(SYSTEM_FIELD_MAP.values())
    + META_FIELDS
)

# Fields present in the API payload that we deliberately do not promote to
# their own column. They stay inside raw_record, so nothing is lost.
#   location                  - GeoJSON struct; fully derivable from lat/long
#   :@computed_region_*       - publisher-side spatial joins whose column
#                               names change without notice (schema-drift risk)
IGNORED_FIELD_PREFIXES = (":@computed_region",)
IGNORED_FIELDS = ("location",)


# ----------------------------------------------------------------------
# Hashing
# ----------------------------------------------------------------------
def compute_record_hash(rec: Dict) -> str:
    """SHA-256 over the business fields only, in a canonical form.

    sort_keys makes the hash independent of JSON key order; separators strip
    incidental whitespace. Missing and empty-string values are normalised to
    None so that a field flipping between absent and "" is not a false change.
    """
    canonical = {
        field: (rec.get(field) if rec.get(field) not in ("", None) else None)
        for field in SOURCE_FIELDS
    }
    blob = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def detect_new_fields(rec: Dict) -> List[str]:
    """Fields the API returned that we do not have a column for.

    Not a failure - raw_record still carries them - but worth surfacing so
    schema drift is noticed rather than silently ignored.
    """
    known = set(SOURCE_FIELDS) | set(SYSTEM_FIELD_MAP) | set(IGNORED_FIELDS)
    return sorted(
        key
        for key in rec
        if key not in known
        and not any(key.startswith(p) for p in IGNORED_FIELD_PREFIXES)
    )


# ----------------------------------------------------------------------
# Record -> row
# ----------------------------------------------------------------------
def to_bronze_row(rec: Dict, run_id: str, page_number: int, ingested_at: datetime) -> Tuple:
    """Flatten one API record into a Bronze row tuple in BRONZE_COLUMNS order."""
    values = [rec.get(field) for field in SOURCE_FIELDS]
    values += [rec.get(sys_field) for sys_field in SYSTEM_FIELD_MAP]
    values += [
        run_id,
        ingested_at,
        page_number,
        compute_record_hash(rec),
        # Full payload verbatim, including fields we did not promote. This is
        # what silver.quarantine shows you when a record is rejected.
        json.dumps(rec, sort_keys=True, separators=(",", ":")),
    ]
    return tuple(values)


def _column_definitions() -> List[str]:
    """(name, type) pairs for every Bronze column, in BRONZE_COLUMNS order."""
    defs = [f"{field} STRING" for field in SOURCE_FIELDS]
    defs += [f"{col} STRING" for col in SYSTEM_FIELD_MAP.values()]
    defs += [
        "run_id STRING",
        "ingested_at TIMESTAMP",
        "page_number INT",
        "record_hash STRING",
        "raw_record STRING",
    ]
    return defs


def bronze_spark_schema() -> str:
    """Schema DDL string for spark.createDataFrame."""
    return ", ".join(_column_definitions())


# ----------------------------------------------------------------------
# DDL
# ----------------------------------------------------------------------
def create_bronze_table(spark) -> None:
    """Idempotent. Explicit DDL rather than inferring from the first batch, so
    an empty or unusual first page cannot set a wrong schema."""
    columns = ",\n            ".join(_column_definitions())
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {config.T_BRONZE_RAW} (
            {columns}
        ) USING DELTA
        """
    )


# ----------------------------------------------------------------------
# Write
# ----------------------------------------------------------------------
def write_bronze(spark, records: Iterable[Tuple[int, Dict]], run_id: str) -> Dict:
    """MERGE a batch of API records into Bronze.

    `records` must be an iterable of (page_number, record) pairs so each row
    keeps the page it came from. Returns counts dict.
    """
    ingested_at = datetime.now(timezone.utc)

    rows = []
    new_fields = set()
    for page_number, rec in records:
        rows.append(to_bronze_row(rec, run_id, page_number, ingested_at))
        new_fields.update(detect_new_fields(rec))

    if new_fields:
        log.warning(
            "SCHEMA DRIFT: API returned unmapped fields %s. They are preserved "
            "in raw_record but have no Bronze column. Add them to "
            "bronze.SOURCE_FIELDS if you need them typed.",
            sorted(new_fields),
        )

    result = {
        "rows_read": len(rows),
        "rows_inserted": 0,
        "rows_skipped": 0,
        "new_fields": sorted(new_fields),
    }
    if not rows:
        return result

    staging = spark.createDataFrame(rows, schema=bronze_spark_schema())

    # De-duplicate within the batch first. The overlap window plus paging can
    # legitimately deliver the same (unique_key, record_hash) twice, and Delta
    # MERGE raises if the source has multiple matches for one target row.
    staging = staging.dropDuplicates(["unique_key", "record_hash"])
    staging.createOrReplaceTempView("bronze_staging")

    # Append-only: there is no WHEN MATCHED clause. An identical observation
    # is simply not inserted again - that is what makes a re-run add 0 rows.
    # Databricks returns MERGE metrics as a one-row dataframe, so we read the
    # real inserted count instead of counting the table twice.
    metrics = spark.sql(
        f"""
        MERGE INTO {config.T_BRONZE_RAW} AS target
        USING bronze_staging AS source
          ON  target.unique_key  = source.unique_key
          AND target.record_hash = source.record_hash
        WHEN NOT MATCHED THEN INSERT *
        """
    ).collect()

    inserted = 0
    if metrics:
        inserted = metrics[0].asDict().get("num_inserted_rows") or 0

    result["rows_inserted"] = int(inserted)
    # Everything read that was not inserted was an observation we already had.
    result["rows_skipped"] = result["rows_read"] - result["rows_inserted"]
    return result


# ----------------------------------------------------------------------
# Read for Silver
# ----------------------------------------------------------------------
def run_observations(spark, run_id: str):
    """Every Bronze row ingested by this run - the normal input to Silver.

    Deliberately NOT collapsed to one row per unique_key. Silver's
    duplicate_unique_key_in_batch rule does that collapsing, so duplicates
    are logged with a reason instead of disappearing here silently.
    """
    return spark.sql(
        f"SELECT * FROM {config.T_BRONZE_RAW} WHERE run_id = '{run_id}'"
    )


def latest_observation_per_key(spark, run_id: Optional[str] = None):
    """One row per unique_key - the most recently observed state.

    Silver needs current state, Bronze holds history, so we pick the latest
    observation. "Latest" = highest source_updated_at, then latest
    ingested_at, then highest record_hash as a deterministic tie-break so the
    result is stable across re-runs.

    Used for a FULL Silver rebuild from Bronze history (pass run_id=None).
    The normal incremental path uses run_observations() instead.
    """
    where = f"WHERE run_id = '{run_id}'" if run_id else ""
    return spark.sql(
        f"""
        SELECT * FROM (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY unique_key
                       ORDER BY source_updated_at DESC NULLS LAST,
                                ingested_at        DESC,
                                record_hash        DESC
                   ) AS _rn
            FROM {config.T_BRONZE_RAW}
            {where}
        )
        WHERE _rn = 1
        """
    ).drop("_rn")
