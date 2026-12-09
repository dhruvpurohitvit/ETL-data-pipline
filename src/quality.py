"""Data quality rules for NYC 311 records.

Every rule is a plain Python function over a record dict. That choice is
deliberate: the rules are the part of the pipeline most likely to be
questioned in review, so they are the part that must be readable and unit
testable without a Spark session (see tests/test_quality.py).

They are applied to the dataframe through ONE pandas-free UDF
(`evaluate_record_json`) over the raw JSON string that Bronze already stores.
One Python function is the single source of truth - there is no second copy
of the logic written as SQL that could drift out of sync.

Severity model - three levels, no weighted score:

  critical  the record cannot be identified or placed in time.
            REJECTED: goes to silver.quarantine, never reaches silver.requests.
  error     the record is identifiable but a core business field is unusable,
            so it would corrupt the fact table.
            REJECTED: goes to silver.quarantine.
  warning   one secondary field is bad. The record is KEPT in silver.requests
            with that single field nulled, and the violation is still logged
            to silver.quarantine so nothing is silently discarded.

So: quarantine holds every violation. `is_rejected` (severity in critical,
error) is what decides whether the record made it into Silver.
"""

import json
import re
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from . import config

# Severity constants
CRITICAL = "critical"
ERROR = "error"
WARNING = "warning"

REJECTING_SEVERITIES = (CRITICAL, ERROR)

# Socrata floating timestamps. Millis are usually present but not guaranteed.
_TIMESTAMP_FORMATS = (
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
)

_ZIP_RE = re.compile(config.ZIP_PATTERN)


# ----------------------------------------------------------------------
# Normalisation helpers (shared by rules and by silver typing)
# ----------------------------------------------------------------------
def clean_text(value) -> Optional[str]:
    """Trim; turn empty strings and source placeholders into real nulls.

    The source uses 'Unspecified', 'N/A' and '' interchangeably for "no
    value". Treating them as text would put fake members in every dimension.
    """
    if value is None:
        return None
    text = str(value).strip()
    if text.lower() in config.NULL_PLACEHOLDERS:
        return None
    return text


def parse_timestamp(value) -> Optional[datetime]:
    """Parse a source timestamp, or None if absent/unparseable.

    Returns None for both cases on purpose - the caller distinguishes them by
    checking whether the raw value was present. Rules below do exactly that.
    """
    text = clean_text(value)
    if text is None:
        return None
    text = text.replace("Z", "")
    for fmt in _TIMESTAMP_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def parse_float(value) -> Optional[float]:
    text = clean_text(value)
    if text is None:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def is_valid_zip(value) -> bool:
    """5 digits AND inside the plausible NYC numeric range."""
    text = clean_text(value)
    if text is None:
        return False
    if not _ZIP_RE.match(text):
        return False
    low, high = config.ZIP_NUMERIC_RANGE
    return low <= int(text) <= high


def coords_in_valid_range(lat: Optional[float], lon: Optional[float]) -> bool:
    if lat is None or lon is None:
        return False
    lat_lo, lat_hi = config.LAT_VALID_RANGE
    lon_lo, lon_hi = config.LON_VALID_RANGE
    return lat_lo <= lat <= lat_hi and lon_lo <= lon <= lon_hi


def coords_in_nyc(lat: Optional[float], lon: Optional[float]) -> bool:
    if lat is None or lon is None:
        return False
    return (
        config.NYC_LAT_MIN <= lat <= config.NYC_LAT_MAX
        and config.NYC_LON_MIN <= lon <= config.NYC_LON_MAX
    )


# ----------------------------------------------------------------------
# Rules
# ----------------------------------------------------------------------
# Each rule takes the record dict and returns None (pass) or a
# (rule_name, reason, severity) tuple.

def rule_missing_unique_key(rec: Dict) -> Optional[Tuple]:
    if clean_text(rec.get("unique_key")) is None:
        return (
            "missing_unique_key",
            "unique_key is null or blank; the record cannot be identified "
            "or de-duplicated",
            CRITICAL,
        )
    return None


def rule_missing_created_date(rec: Dict) -> Optional[Tuple]:
    if clean_text(rec.get("created_date")) is None:
        return (
            "missing_created_date",
            "created_date is null or blank; the record cannot be placed in "
            "time, so no date dimension or age measure is possible",
            CRITICAL,
        )
    return None


def rule_unparseable_created_date(rec: Dict) -> Optional[Tuple]:
    raw = clean_text(rec.get("created_date"))
    if raw is not None and parse_timestamp(raw) is None:
        return (
            "unparseable_created_date",
            f"created_date '{raw}' does not match any expected timestamp format",
            CRITICAL,
        )
    return None


def rule_unparseable_closed_date(rec: Dict) -> Optional[Tuple]:
    raw = clean_text(rec.get("closed_date"))
    if raw is not None and parse_timestamp(raw) is None:
        return (
            "unparseable_closed_date",
            f"closed_date '{raw}' is present but does not parse; resolution "
            "time would be wrong",
            ERROR,
        )
    return None


def rule_closed_before_created(rec: Dict) -> Optional[Tuple]:
    created = parse_timestamp(rec.get("created_date"))
    closed = parse_timestamp(rec.get("closed_date"))
    if created and closed and closed < created:
        return (
            "closed_before_created",
            f"closed_date {closed.isoformat()} precedes created_date "
            f"{created.isoformat()}; would produce negative resolution time",
            ERROR,
        )
    return None


def rule_missing_agency(rec: Dict) -> Optional[Tuple]:
    if clean_text(rec.get("agency")) is None:
        return (
            "missing_agency",
            "agency is null or blank; the record cannot join to dim_agency",
            ERROR,
        )
    return None


def rule_missing_complaint_type(rec: Dict) -> Optional[Tuple]:
    if clean_text(rec.get("complaint_type")) is None:
        return (
            "missing_complaint_type",
            "complaint_type is null or blank; the record cannot join to "
            "dim_complaint_type",
            ERROR,
        )
    return None


def rule_coordinates_out_of_range(rec: Dict) -> Optional[Tuple]:
    """Only fires when coordinates are PRESENT but impossible.

    Absent coordinates are valid - plenty of 311 requests are reported
    against an intersection or a borough with no geocode.
    """
    lat_raw = clean_text(rec.get("latitude"))
    lon_raw = clean_text(rec.get("longitude"))
    if lat_raw is None and lon_raw is None:
        return None

    lat, lon = parse_float(lat_raw), parse_float(lon_raw)
    if not coords_in_valid_range(lat, lon):
        return (
            "coordinates_out_of_range",
            f"latitude '{lat_raw}' / longitude '{lon_raw}' is non-numeric or "
            "outside valid earth coordinates; both coordinates nulled",
            WARNING,
        )
    return None


def rule_coordinates_null_island(rec: Dict) -> Optional[Tuple]:
    """(0, 0) - the classic 'the geocoder returned nothing' sentinel.

    Called out separately because (0, 0) IS a valid earth coordinate, so the
    range rule cannot catch it, and "outside the NYC bounding box" would
    under-describe what is really a failed geocode.
    """
    lat = parse_float(rec.get("latitude"))
    lon = parse_float(rec.get("longitude"))
    if lat == 0.0 and lon == 0.0:
        return (
            "coordinates_null_island",
            "latitude and longitude are both exactly 0, which is the "
            "geocoder's 'no result' sentinel rather than a real location; "
            "both nulled",
            WARNING,
        )
    return None


def rule_coordinates_outside_nyc(rec: Dict) -> Optional[Tuple]:
    """Geographically valid but not in NYC - a geocoding error for this source."""
    lat = parse_float(rec.get("latitude"))
    lon = parse_float(rec.get("longitude"))
    if not coords_in_valid_range(lat, lon):
        return None  # already handled by the range rule, or simply absent
    if lat == 0.0 and lon == 0.0:
        return None  # reported by rule_coordinates_null_island instead
    if not coords_in_nyc(lat, lon):
        return (
            "coordinates_outside_nyc",
            f"({lat}, {lon}) is outside the documented NYC bounding box "
            f"lat [{config.NYC_LAT_MIN}, {config.NYC_LAT_MAX}] lon "
            f"[{config.NYC_LON_MIN}, {config.NYC_LON_MAX}]; both nulled",
            WARNING,
        )
    return None


def rule_invalid_zip(rec: Dict) -> Optional[Tuple]:
    """Only fires when a ZIP is present but malformed. Missing ZIP is valid."""
    raw = clean_text(rec.get("incident_zip"))
    if raw is None:
        return None
    if not is_valid_zip(raw):
        return (
            "invalid_zip_format",
            f"incident_zip '{raw}' is not 5 digits within the NYC range "
            f"{config.ZIP_NUMERIC_RANGE[0]}-{config.ZIP_NUMERIC_RANGE[1]}; nulled",
            WARNING,
        )
    return None


# Order matters only for readability of the quarantine table.
RULES = (
    rule_missing_unique_key,
    rule_missing_created_date,
    rule_unparseable_created_date,
    rule_unparseable_closed_date,
    rule_closed_before_created,
    rule_missing_agency,
    rule_missing_complaint_type,
    rule_coordinates_out_of_range,
    rule_coordinates_null_island,
    rule_coordinates_outside_nyc,
    rule_invalid_zip,
)

# Documented here so DATA_QUALITY.md and the notebooks can render the same
# table without a second hand-maintained list.
RULE_CATALOG = tuple(
    (
        fn.__name__.replace("rule_", ""),
        (fn.__doc__ or "").strip().split("\n")[0] or "see src/quality.py",
    )
    for fn in RULES
)

# The batch-level rule is not in RULES because it needs the whole batch, not
# one record. silver.py applies it as a window function.
DUPLICATE_RULE_NAME = "duplicate_unique_key_in_batch"


# ----------------------------------------------------------------------
# Record-level evaluation
# ----------------------------------------------------------------------
def evaluate_record(rec: Dict) -> List[Tuple]:
    """Run every record-level rule. Returns a list of violation tuples.

    Empty list means the record is clean.
    """
    violations = []
    for rule in RULES:
        result = rule(rec)
        if result is not None:
            violations.append(result)
    return violations


def is_rejected(violations: List[Tuple]) -> bool:
    """True when any violation is critical or error."""
    return any(v[2] in REJECTING_SEVERITIES for v in violations)


def evaluate_record_json(raw_json: Optional[str]) -> List[Dict]:
    """UDF entry point. Takes the Bronze raw_record JSON string.

    Returns a list of dicts matching VIOLATION_SCHEMA. Unparseable JSON is
    itself a critical violation rather than an exception - one bad row must
    not kill the whole Silver task.
    """
    if raw_json is None:
        return [
            {
                "rule_name": "missing_raw_record",
                "reason": "Bronze raw_record is null",
                "severity": CRITICAL,
            }
        ]
    try:
        rec = json.loads(raw_json)
    except (ValueError, TypeError) as exc:
        return [
            {
                "rule_name": "unparseable_raw_record",
                "reason": f"raw_record is not valid JSON: {exc}",
                "severity": CRITICAL,
            }
        ]
    if not isinstance(rec, dict):
        return [
            {
                "rule_name": "unparseable_raw_record",
                "reason": "raw_record JSON is not an object",
                "severity": CRITICAL,
            }
        ]

    return [
        {"rule_name": name, "reason": reason, "severity": severity}
        for name, reason, severity in evaluate_record(rec)
    ]
