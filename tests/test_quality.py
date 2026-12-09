"""Tests for the quality rules, the normalisation helpers, record hashing and
the incremental window logic. All pure Python - no Spark, no network."""

import json
from datetime import datetime

import pytest

from src import bronze, config, incremental, quality


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------
def valid_record(**overrides):
    """A record that passes every rule. Override one field per test."""
    rec = {
        "unique_key": "71399548",
        "created_date": "2026-12-07T17:10:25.000",
        "closed_date": "2026-12-07T21:48:40.000",
        "agency": "NYPD",
        "agency_name": "New York City Police Department",
        "complaint_type": "Blocked Driveway",
        "descriptor": "No Access",
        "incident_zip": "11217",
        "borough": "BROOKLYN",
        "latitude": "40.680069457166496",
        "longitude": "-73.97542937468307",
        "status": "Closed",
    }
    rec.update(overrides)
    return rec


def rule_names(violations):
    return {v[0] for v in violations}


def severity_of(violations, name):
    return next(v[2] for v in violations if v[0] == name)


# ----------------------------------------------------------------------
# Baseline
# ----------------------------------------------------------------------
def test_a_good_record_has_no_violations():
    assert quality.evaluate_record(valid_record()) == []


def test_a_good_record_is_not_rejected():
    assert quality.is_rejected(quality.evaluate_record(valid_record())) is False


# ----------------------------------------------------------------------
# clean_text
# ----------------------------------------------------------------------
@pytest.mark.parametrize(
    "raw",
    ["", "   ", "N/A", "n/a", "NA", "None", "null", "Unspecified",
     "UNSPECIFIED", "unknown", "-"],
)
def test_source_placeholders_become_null(raw):
    """'Unspecified' as text would create a fake member in every dimension."""
    assert quality.clean_text(raw) is None


def test_clean_text_trims_but_keeps_real_values():
    assert quality.clean_text("  Blocked Driveway  ") == "Blocked Driveway"
    assert quality.clean_text(None) is None


def test_clean_text_keeps_values_that_merely_contain_a_placeholder():
    assert quality.clean_text("Unspecified Borough") == "Unspecified Borough"


# ----------------------------------------------------------------------
# parse_timestamp
# ----------------------------------------------------------------------
@pytest.mark.parametrize(
    "raw,expected",
    [
        ("2026-12-07T17:10:25.000", datetime(2026, 12, 7, 17, 10, 25)),
        ("2026-12-07T17:10:25", datetime(2026, 12, 7, 17, 10, 25)),
        ("2026-12-07 17:10:25", datetime(2026, 12, 7, 17, 10, 25)),
        ("2026-12-07", datetime(2026, 12, 7)),
        ("2026-12-09T02:32:44.950Z", datetime(2026, 12, 9, 2, 32, 44, 950000)),
    ],
)
def test_parse_timestamp_accepts_observed_formats(raw, expected):
    assert quality.parse_timestamp(raw) == expected


@pytest.mark.parametrize("raw", ["not a date", "12/07/2026", "2026-13-45T00:00:00", ""])
def test_parse_timestamp_returns_none_for_junk(raw):
    assert quality.parse_timestamp(raw) is None


# ----------------------------------------------------------------------
# Critical rules
# ----------------------------------------------------------------------
@pytest.mark.parametrize("bad", [None, "", "   "])
def test_missing_unique_key_is_critical(bad):
    violations = quality.evaluate_record(valid_record(unique_key=bad))
    assert "missing_unique_key" in rule_names(violations)
    assert severity_of(violations, "missing_unique_key") == quality.CRITICAL
    assert quality.is_rejected(violations)


def test_missing_created_date_is_critical():
    violations = quality.evaluate_record(valid_record(created_date=None))
    assert "missing_created_date" in rule_names(violations)
    assert severity_of(violations, "missing_created_date") == quality.CRITICAL
    assert quality.is_rejected(violations)


def test_unparseable_created_date_is_critical_and_quotes_the_value():
    violations = quality.evaluate_record(valid_record(created_date="07/12/2026"))
    assert "unparseable_created_date" in rule_names(violations)
    assert severity_of(violations, "unparseable_created_date") == quality.CRITICAL
    reason = next(v[1] for v in violations if v[0] == "unparseable_created_date")
    assert "07/12/2026" in reason


def test_missing_created_date_does_not_also_report_unparseable():
    """Absent and malformed are different problems; only one should fire."""
    violations = rule_names(quality.evaluate_record(valid_record(created_date="")))
    assert "missing_created_date" in violations
    assert "unparseable_created_date" not in violations


# ----------------------------------------------------------------------
# Error rules
# ----------------------------------------------------------------------
def test_closed_before_created_is_rejected():
    violations = quality.evaluate_record(
        valid_record(
            created_date="2026-12-07T17:00:00.000",
            closed_date="2026-12-05T10:00:00.000",
        )
    )
    assert "closed_before_created" in rule_names(violations)
    assert severity_of(violations, "closed_before_created") == quality.ERROR
    assert quality.is_rejected(violations)


def test_closed_equal_to_created_is_valid():
    """The real dataset contains these - same-second auto-closures."""
    same = "2026-12-07T17:10:25.000"
    violations = quality.evaluate_record(
        valid_record(created_date=same, closed_date=same)
    )
    assert violations == []


def test_unparseable_closed_date_is_rejected():
    violations = quality.evaluate_record(valid_record(closed_date="soon"))
    assert "unparseable_closed_date" in rule_names(violations)
    assert severity_of(violations, "unparseable_closed_date") == quality.ERROR


@pytest.mark.parametrize("field,rule", [
    ("agency", "missing_agency"),
    ("complaint_type", "missing_complaint_type"),
])
def test_missing_core_business_fields_are_rejected(field, rule):
    violations = quality.evaluate_record(valid_record(**{field: None}))
    assert rule in rule_names(violations)
    assert severity_of(violations, rule) == quality.ERROR
    assert quality.is_rejected(violations)


# ----------------------------------------------------------------------
# Valid nulls - these must NOT be rejected
# ----------------------------------------------------------------------
def test_missing_closed_date_on_an_open_request_is_valid():
    """The single most important "this is not an error" case."""
    violations = quality.evaluate_record(
        valid_record(closed_date=None, status="Open")
    )
    assert violations == []
    assert not quality.is_rejected(violations)


def test_missing_coordinates_are_valid():
    """Plenty of requests are reported against an intersection, not a point."""
    violations = quality.evaluate_record(
        valid_record(latitude=None, longitude=None)
    )
    assert violations == []


def test_missing_zip_is_valid():
    violations = quality.evaluate_record(valid_record(incident_zip=None))
    assert violations == []


def test_placeholder_zip_is_a_warning_not_a_rejection():
    violations = quality.evaluate_record(valid_record(incident_zip="Unspecified"))
    # 'Unspecified' normalises to null, and null ZIP is valid.
    assert violations == []


# ----------------------------------------------------------------------
# Warning rules - keep the row, null the field
# ----------------------------------------------------------------------
@pytest.mark.parametrize("lat,lon", [
    ("999", "-73.9"),               # impossible latitude
    ("40.7", "-999"),               # impossible longitude
    ("abc", "-73.9"),               # non-numeric
])
def test_impossible_coordinates_are_a_warning(lat, lon):
    violations = quality.evaluate_record(valid_record(latitude=lat, longitude=lon))
    assert "coordinates_out_of_range" in rule_names(violations)
    assert severity_of(violations, "coordinates_out_of_range") == quality.WARNING
    # Warning only: the row is still usable for agency/complaint analysis.
    assert not quality.is_rejected(violations)


def test_coordinates_valid_on_earth_but_outside_nyc_are_a_warning():
    # Los Angeles - geographically fine, wrong city for this dataset.
    violations = quality.evaluate_record(
        valid_record(latitude="34.0522", longitude="-118.2437")
    )
    assert "coordinates_outside_nyc" in rule_names(violations)
    assert not quality.is_rejected(violations)


def test_zero_zero_is_reported_as_null_island_not_a_generic_miss():
    """(0, 0) is a VALID earth coordinate, so the range rule correctly does
    not fire. It is the classic "geocoder returned nothing" sentinel though,
    so it gets its own rule rather than a vague "outside NYC"."""
    violations = quality.evaluate_record(valid_record(latitude="0", longitude="0"))
    assert rule_names(violations) == {"coordinates_null_island"}
    assert severity_of(violations, "coordinates_null_island") == quality.WARNING
    assert not quality.is_rejected(violations)


def test_out_of_range_and_outside_nyc_do_not_both_fire():
    """Avoids two confusing quarantine rows for one bad coordinate."""
    violations = rule_names(
        quality.evaluate_record(valid_record(latitude="999", longitude="-73.9"))
    )
    assert "coordinates_out_of_range" in violations
    assert "coordinates_outside_nyc" not in violations


def test_only_one_coordinate_present_is_a_warning():
    violations = quality.evaluate_record(valid_record(longitude=None))
    assert "coordinates_out_of_range" in rule_names(violations)


@pytest.mark.parametrize("bad_zip", ["1234", "123456", "11217-1234", "ABCDE", "00000", "99999"])
def test_malformed_or_non_nyc_zips_are_a_warning(bad_zip):
    violations = quality.evaluate_record(valid_record(incident_zip=bad_zip))
    assert "invalid_zip_format" in rule_names(violations)
    assert severity_of(violations, "invalid_zip_format") == quality.WARNING
    assert not quality.is_rejected(violations)


@pytest.mark.parametrize("good_zip", ["10001", "11217", "11697", "10451"])
def test_real_nyc_zips_pass(good_zip):
    assert quality.is_valid_zip(good_zip)
    assert quality.evaluate_record(valid_record(incident_zip=good_zip)) == []


def test_nyc_bounding_box_covers_the_real_extremes():
    """Guards against someone tightening the box and silently dropping a borough."""
    # Rockaway (south Queens), Bronx north, Staten Island west, Queens east.
    for lat, lon in [
        (40.5431, -73.9180),   # Rockaway
        (40.9100, -73.9000),   # north Bronx
        (40.5200, -74.2400),   # Staten Island
        (40.7500, -73.7100),   # east Queens
    ]:
        assert quality.coords_in_nyc(lat, lon), f"({lat}, {lon}) should be in NYC"


# ----------------------------------------------------------------------
# Multiple violations
# ----------------------------------------------------------------------
def test_all_violations_are_reported_not_just_the_first():
    violations = quality.evaluate_record(
        valid_record(
            agency=None, complaint_type=None, incident_zip="1",
            latitude="999", longitude="-999",
        )
    )
    assert rule_names(violations) == {
        "missing_agency",
        "missing_complaint_type",
        "invalid_zip_format",
        "coordinates_out_of_range",
    }


def test_one_rejecting_violation_rejects_the_whole_record():
    violations = quality.evaluate_record(
        valid_record(agency=None, incident_zip="1")   # ERROR + WARNING
    )
    assert quality.is_rejected(violations)


# ----------------------------------------------------------------------
# UDF entry point
# ----------------------------------------------------------------------
def test_udf_returns_dicts_with_the_expected_keys():
    out = quality.evaluate_record_json(json.dumps(valid_record(agency=None)))
    assert len(out) == 1
    assert set(out[0]) == {"rule_name", "reason", "severity"}
    assert out[0]["rule_name"] == "missing_agency"


def test_udf_on_a_clean_record_returns_empty_list():
    assert quality.evaluate_record_json(json.dumps(valid_record())) == []


@pytest.mark.parametrize("bad", [None, "not json", "[1,2,3]", ""])
def test_udf_never_raises_on_bad_input(bad):
    """One malformed row must not kill the whole Silver task."""
    out = quality.evaluate_record_json(bad)
    assert len(out) == 1
    assert out[0]["severity"] == quality.CRITICAL


# ----------------------------------------------------------------------
# Record hashing (Bronze change detection)
# ----------------------------------------------------------------------
def test_hash_is_stable_across_key_order():
    a = {"unique_key": "1", "agency": "NYPD", "status": "Open"}
    b = {"status": "Open", "agency": "NYPD", "unique_key": "1"}
    assert bronze.compute_record_hash(a) == bronze.compute_record_hash(b)


def test_hash_changes_when_a_business_field_changes():
    base = valid_record()
    changed = valid_record(status="Closed", closed_date="2026-12-08T09:00:00.000")
    assert bronze.compute_record_hash(base) != bronze.compute_record_hash(changed)


def test_hash_ignores_socrata_system_fields():
    """The publisher re-stamps :updated_at in bulk on every dataset refresh.
    If the hash included it, every record would look changed on every run and
    "a re-run inserts 0 rows" would never hold."""
    a = valid_record()
    a[":updated_at"] = "2026-12-09T02:32:44.950Z"
    a[":version"] = "rv-aaaa"
    b = valid_record()
    b[":updated_at"] = "2026-12-01T00:00:00.000Z"
    b[":version"] = "rv-bbbb"
    assert bronze.compute_record_hash(a) == bronze.compute_record_hash(b)


def test_hash_treats_absent_and_empty_as_the_same():
    """A field flipping between missing and "" is not a real change."""
    a = valid_record()
    a.pop("descriptor")
    b = valid_record(descriptor="")
    assert bronze.compute_record_hash(a) == bronze.compute_record_hash(b)


def test_hash_ignores_unmapped_extra_fields():
    """Schema drift must not invalidate every existing hash."""
    a = valid_record()
    b = valid_record()
    b["brand_new_field_from_the_city"] = "surprise"
    assert bronze.compute_record_hash(a) == bronze.compute_record_hash(b)


def test_detect_new_fields_flags_unmapped_fields():
    rec = valid_record()
    rec["brand_new_field"] = "x"
    assert bronze.detect_new_fields(rec) == ["brand_new_field"]


def test_detect_new_fields_ignores_known_and_deliberately_dropped_fields():
    rec = valid_record()
    rec["location"] = {"type": "Point", "coordinates": [-73.9, 40.6]}
    rec[":@computed_region_f5dn_yrer"] = "24"
    rec[":id"] = "row-abc"
    assert bronze.detect_new_fields(rec) == []


def test_bronze_row_has_one_value_per_column():
    row = bronze.to_bronze_row(
        valid_record(), run_id="r1", page_number=2, ingested_at=datetime(2026, 12, 9)
    )
    assert len(row) == len(bronze.BRONZE_COLUMNS)


def test_bronze_row_preserves_unmapped_fields_in_raw_record():
    rec = valid_record()
    rec["brand_new_field"] = "kept"
    row = bronze.to_bronze_row(rec, "r1", 1, datetime(2026, 12, 9))
    raw_record = row[bronze.BRONZE_COLUMNS.index("raw_record")]
    assert json.loads(raw_record)["brand_new_field"] == "kept"


# ----------------------------------------------------------------------
# Incremental window logic
# ----------------------------------------------------------------------
NOW = datetime(2026, 12, 9, 12, 0, 0)


def test_first_run_uses_lookback_and_stops_short_of_now():
    """INITIAL_END_OFFSET_DAYS leaves room for the second run to find new rows."""
    start, end, is_initial = incremental.compute_window(
        watermark=None, now=NOW, lookback_days=7, initial_end_offset_days=2
    )
    assert is_initial
    assert start == datetime(2026, 12, 2, 12, 0)
    assert end == datetime(2026, 12, 7, 12, 0)
    assert end < NOW


def test_later_run_rewinds_by_the_overlap_and_runs_to_now():
    watermark = datetime(2026, 12, 7, 12, 0)
    start, end, is_initial = incremental.compute_window(
        watermark=watermark, now=NOW, overlap_hours=24
    )
    assert not is_initial
    assert start == datetime(2026, 12, 6, 12, 0)   # watermark - 24h
    assert end == NOW


def test_second_run_window_overlaps_the_first_so_nothing_falls_between():
    first_start, first_end, _ = incremental.compute_window(
        watermark=None, now=NOW, lookback_days=7, initial_end_offset_days=2
    )
    second_start, second_end, _ = incremental.compute_window(
        watermark=first_end, now=NOW, overlap_hours=24
    )
    assert second_start < first_end        # overlap, not a gap
    assert second_end > first_end          # genuinely new ground


def test_initial_offset_larger_than_lookback_is_rejected():
    with pytest.raises(ValueError, match="INITIAL_END_OFFSET_DAYS"):
        incremental.compute_window(
            watermark=None, now=NOW, lookback_days=2, initial_end_offset_days=5
        )


def test_watermark_ahead_of_now_does_not_produce_an_inverted_window():
    """Clock skew must not silently yield a window that returns nothing."""
    start, end, _ = incremental.compute_window(
        watermark=datetime(2027, 1, 1), now=NOW, overlap_hours=24
    )
    assert end > start


def test_timezone_aware_inputs_are_normalised_to_naive_utc():
    from datetime import timezone
    aware = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
    start, end, _ = incremental.compute_window(watermark=None, now=aware)
    assert start.tzinfo is None and end.tzinfo is None


# ----------------------------------------------------------------------
# $where construction
# ----------------------------------------------------------------------
def test_updated_at_where_is_half_open():
    """End-exclusive, so the boundary row is not loaded by two runs."""
    where = incremental.build_where(
        datetime(2026, 12, 2), datetime(2026, 12, 7), use_updated_at=True
    )
    assert where == (
        ":updated_at >= '2026-12-02T00:00:00.000' "
        "AND :updated_at < '2026-12-07T00:00:00.000'"
    )


def test_fallback_where_catches_requests_closed_inside_the_window():
    """A request created before the window but closed inside it must still be
    picked up, otherwise its closure is never recorded."""
    where = incremental.build_where(
        datetime(2026, 12, 2), datetime(2026, 12, 7), use_updated_at=False
    )
    assert "created_date >=" in where
    assert "closed_date >=" in where
    assert " OR " in where


def test_soda_literal_format_matches_what_the_api_accepts():
    assert (
        incremental.to_soda_literal(datetime(2026, 12, 7, 17, 10, 25))
        == "2026-12-07T17:10:25.000"
    )


# ----------------------------------------------------------------------
# Config sanity
# ----------------------------------------------------------------------
def test_page_size_within_socrata_limit():
    assert 0 < config.PAGE_SIZE <= 50_000


def test_initial_offset_shorter_than_lookback():
    assert config.INITIAL_END_OFFSET_DAYS < config.LOOKBACK_DAYS


def test_nyc_box_sits_inside_the_valid_coordinate_range():
    assert config.LAT_VALID_RANGE[0] <= config.NYC_LAT_MIN < config.NYC_LAT_MAX <= config.LAT_VALID_RANGE[1]
    assert config.LON_VALID_RANGE[0] <= config.NYC_LON_MIN < config.NYC_LON_MAX <= config.LON_VALID_RANGE[1]


def test_every_rule_appears_in_the_catalog():
    """RULE_CATALOG drives DATA_QUALITY.md; it must not drift from RULES."""
    assert len(quality.RULE_CATALOG) == len(quality.RULES)
