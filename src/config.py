"""Single source of truth for every tunable value in the pipeline.

Nothing else in src/ or notebooks/ hardcodes a table name, window size or
threshold. If you need to change pipeline behaviour, change it here.
"""

import os

# --------------------------------------------------------------------------
# Source API
# --------------------------------------------------------------------------
# NYC 311 Service Requests (2020 to Present), Socrata SODA 2.1.
DATASET_ID = "erm2-nwe9"
API_BASE_URL = f"https://data.cityofnewyork.us/resource/{DATASET_ID}.json"

# Socrata caps $limit at 50,000. We use 10,000: large enough that a 7-day
# window is ~7 pages (proves real pagination), small enough that one failed
# page is cheap to retry.
PAGE_SIZE = 10_000

# Hard stop so a bad $where can never spin forever against the API.
MAX_PAGES = 200

# Stable sort key for $offset paging. Paging without $order is undefined in
# Socrata and can silently skip or repeat rows across pages. :id (the
# Socrata row id) is unique, so the order is total and therefore stable.
#
# Ordered by the cursor column first, NOT by unique_key. Measured on
# 2026-12-10 against a 2-day :updated_at window (441,518 rows):
#   $order=unique_key            1,000 rows in 90s, deeper pages timed out
#   $order=:id                   timed out (180s) on the first page
#   $order=:updated_at,:id      10,000 rows in 17s, still 22s at offset 200k
# Sorting by the column the $where filters on lets the server walk the
# filtered rows in order instead of sorting all of them per page.
ORDER_BY = ":updated_at,:id"

# $select=:*,* returns Socrata system fields (:id, :created_at, :updated_at,
# :version) alongside the normal data fields. Verified working on this
# dataset in Phase 0 - see docs/source_notes.md.
SELECT_CLAUSE = ":*,*"

# Verified in Phase 0: this dataset exposes and filters on :updated_at, so we
# use it as the incremental cursor. Set to False to force the created_date /
# closed_date fallback (see INCREMENTAL_FALLBACK note in README).
USE_UPDATED_AT_CURSOR = True

# --------------------------------------------------------------------------
# HTTP behaviour
# --------------------------------------------------------------------------
REQUEST_TIMEOUT_S = 180         # connect+read timeout per page request. 60s was
                                # too short: Socrata got slower the deeper the
                                # $offset (page 9 timed out 6 times on 2026-12-10)
MAX_RETRIES = 5                 # retries per page, on top of the first try
BACKOFF_BASE_S = 2.0            # exponential: BACKOFF_BASE_S * 2**attempt
BACKOFF_MAX_S = 60.0            # cap, so a 5th retry does not sleep for ages
RETRY_STATUS_CODES = (429, 500, 502, 503, 504)
POLITE_DELAY_S = 0.2            # pause between successful pages

USER_AGENT = "upperthrust-nyc311-pipeline/1.0"

# --------------------------------------------------------------------------
# Load window
# --------------------------------------------------------------------------
# Measured against the live API on 2026-12-09 (by created_date):
#   created_date >= now-30d  ->  329,811 rows   (too heavy for Free Edition)
#   created_date >= now-7d   ->   67,585 rows
# The cursor is :updated_at, not created_date, so a window holds more rows
# than the created_date counts above suggest: on 2026-12-10 a 5-day initial
# window (7 lookback - 2 offset) passed 80,000 rows and page 9 timed out.
# 4 days gives a 2-day initial window. That still held 441,518 rows on
# 2026-12-10: the city's daily refresh re-touches ~200k existing rows a day,
# so an :updated_at window is far bigger than a created_date one.
LOOKBACK_DAYS = 4

# Re-read this many hours before the stored watermark on every run. Covers
# late-arriving and late-updated records, and records written while the
# previous run was mid-flight. Duplicates are harmless because every write
# is a MERGE on the business key.
INCREMENTAL_OVERLAP_HOURS = 24

# Demo aid: make the very first load stop short of "now" so the SECOND run
# has genuinely new requests to insert and requests that closed in between
# to update. Set to 0 for a normal production-style load.
INITIAL_END_OFFSET_DAYS = 2

# --------------------------------------------------------------------------
# Catalog / schemas / tables
# --------------------------------------------------------------------------
# Databricks Free Edition default catalog. Confirm with SELECT current_catalog()
# and override via the CATALOG env var or a job parameter if yours differs.
CATALOG = os.environ.get("NYC311_CATALOG", "workspace")

BRONZE_SCHEMA = "nyc311_bronze"
SILVER_SCHEMA = "nyc311_silver"
GOLD_SCHEMA = "nyc311_gold"
OPS_SCHEMA = "nyc311_ops"

ALL_SCHEMAS = (BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA, OPS_SCHEMA)


def table(schema: str, name: str) -> str:
    """Fully-qualified table name, e.g. workspace.nyc311_bronze.requests_raw."""
    return f"{CATALOG}.{schema}.{name}"


# Resolved once so notebooks read like SQL.
T_BRONZE_RAW = table(BRONZE_SCHEMA, "requests_raw")
T_SILVER_REQUESTS = table(SILVER_SCHEMA, "requests")
T_SILVER_QUARANTINE = table(SILVER_SCHEMA, "quarantine")
T_GOLD_FACT = table(GOLD_SCHEMA, "fact_service_requests")
T_GOLD_DIM_AGENCY = table(GOLD_SCHEMA, "dim_agency")
T_GOLD_DIM_COMPLAINT = table(GOLD_SCHEMA, "dim_complaint_type")
T_GOLD_DIM_LOCATION = table(GOLD_SCHEMA, "dim_location")
T_GOLD_DIM_DATE = table(GOLD_SCHEMA, "dim_date")
T_OPS_RUN_LOG = table(OPS_SCHEMA, "pipeline_run_log")
T_OPS_PAGE_LOG = table(OPS_SCHEMA, "api_page_log")
T_OPS_WATERMARKS = table(OPS_SCHEMA, "pipeline_watermarks")

# Name used as the key in ops.pipeline_watermarks.
PIPELINE_NAME = "nyc311_requests"

# --------------------------------------------------------------------------
# Data quality thresholds
# --------------------------------------------------------------------------
# Absolute coordinate sanity check (catches 0/0, swapped lat/long, garbage).
LAT_VALID_RANGE = (-90.0, 90.0)
LON_VALID_RANGE = (-180.0, 180.0)

# NYC bounding box. Source: extent of the five boroughs per NYC DCP /
# Open Data (Rockaway tip in the south, Bronx line in the north, Staten
# Island in the west, Queens line in the east), padded slightly.
NYC_LAT_MIN, NYC_LAT_MAX = 40.47, 40.92
NYC_LON_MIN, NYC_LON_MAX = -74.27, -73.68

# NYC ZIPs are 5 digits. Source sometimes carries "ZIP+4", "N/A", "00000"
# or free text, so we validate the shape and the plausible NYC numeric range.
ZIP_PATTERN = r"^\d{5}$"
ZIP_NUMERIC_RANGE = (10001, 11697)

# Source placeholders that mean "no value" rather than a real value.
NULL_PLACEHOLDERS = (
    "",
    "n/a",
    "na",
    "none",
    "null",
    "unspecified",
    "unknown",
    "-",
)

# --------------------------------------------------------------------------
# Secret handling
# --------------------------------------------------------------------------
# Load order, first hit wins:
#   1. env var NYC311_APP_TOKEN            (local dev, from .env - gitignored)
#   2. Databricks secret scope/key         (preferred in the workspace)
#   3. a private file in a Unity Catalog Volume (Free Edition fallback when
#      secret scopes are unavailable)
# The token is NEVER printed, logged or written to a table.
TOKEN_ENV_VAR = "NYC311_APP_TOKEN"
SECRET_SCOPE = "nyc311"
SECRET_KEY = "app_token"
TOKEN_VOLUME_PATH = f"/Volumes/{CATALOG}/{OPS_SCHEMA}/secrets/nyc311_app_token"


class TokenNotFoundError(RuntimeError):
    """Raised when no token source resolves. Message never contains a token."""


def get_app_token(dbutils=None) -> str:
    """Resolve the Socrata app token.

    Pass the notebook's `dbutils` when running in Databricks. Returns the
    token; raises TokenNotFoundError if every source misses. The token value
    is never included in any exception message.
    """
    token = os.environ.get(TOKEN_ENV_VAR)
    if token and token.strip():
        return token.strip()

    if dbutils is not None:
        try:
            token = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)
            if token and token.strip():
                return token.strip()
        except Exception:
            # Scope missing or not permitted on this workspace. Fall through
            # to the Volume fallback rather than failing the run here.
            pass

        try:
            token = dbutils.fs.head(TOKEN_VOLUME_PATH, 4096)
            if token and token.strip():
                return token.strip()
        except Exception:
            pass

    raise TokenNotFoundError(
        "No Socrata app token found. Set the "
        f"{TOKEN_ENV_VAR} env var locally, or create secret "
        f"{SECRET_SCOPE}/{SECRET_KEY}, or place the token at "
        f"{TOKEN_VOLUME_PATH}. See README 'Setup'."
    )
