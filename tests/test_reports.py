"""Parsing of queries.sql into scheduled report statements. No Spark."""

import os
import re
from decimal import Decimal

import pytest

from src import config, reports

QUERIES_SQL = os.path.join(os.path.dirname(__file__), "..", "queries.sql")


@pytest.fixture(scope="module")
def sql_text():
    with open(QUERIES_SQL, encoding="utf-8") as f:
        return f.read()


def test_queries_sql_holds_exactly_one_query_per_report_table(sql_text):
    assert len(reports.analysis_queries(sql_text)) == len(reports.REPORT_TABLES)


def test_use_statements_are_not_treated_as_queries(sql_text):
    for query in reports.analysis_queries(sql_text):
        assert not query.upper().startswith("USE ")


def test_every_query_starts_with_select_or_with(sql_text):
    for query in reports.analysis_queries(sql_text):
        assert query.split()[0].upper() in ("SELECT", "WITH")


def test_no_semicolon_or_comment_marker_inside_string_literals(sql_text):
    """The simple splitter relies on this. Fail here, not in the job."""
    # Comments are prose with apostrophes ("fact's"), so look at code only.
    code = re.sub(r"--[^\n]*", "", sql_text)
    for literal in re.findall(r"'[^']*'", code):
        assert ";" not in literal and "--" not in literal, literal


def test_statements_target_fully_qualified_gold_tables(sql_text):
    statements = reports.build_report_statements(sql_text)
    targets = [t for t, _ in statements]
    assert targets == [
        config.table(config.GOLD_SCHEMA, name) for name in reports.REPORT_TABLES
    ]
    for target, stmt in statements:
        assert stmt.startswith(f"CREATE OR REPLACE TABLE {target} AS\n")


def test_comments_are_stripped_and_queries_keep_their_body():
    text = "-- header; with a semicolon\nSELECT 1 AS a -- trailing\n;\n\nSELECT 2;"
    assert reports.split_statements(text) == ["SELECT 1 AS a", "SELECT 2"]


def test_query_count_mismatch_fails_loudly():
    with pytest.raises(ValueError, match="REPORT_TABLES"):
        reports.build_report_statements("SELECT 1;")


# --------------------------------------------------------------------------
# Readable answers
# --------------------------------------------------------------------------
def test_gold_tables_used_lists_star_schema_tables_not_ctes(sql_text):
    queries = reports.analysis_queries(sql_text)
    assert reports.gold_tables_used(queries[0]) == [
        "fact_service_requests", "dim_location",
    ]
    # Query 4 reads through CTEs; those names must not leak in.
    assert reports.gold_tables_used(queries[3]) == [
        "fact_service_requests", "dim_complaint_type", "dim_date",
    ]


def test_borough_answer_uses_real_first_run_numbers():
    rows = [
        {"borough": "BRONX", "requests": 147731, "pct_of_total": Decimal("33.44")},
        {"borough": "BROOKLYN", "requests": 123346, "pct_of_total": Decimal("27.92")},
    ]
    answer = reports.build_answer(1, reports.REPORTS[0], "SELECT 1", rows)["answer"]
    assert answer.startswith("Bronx has the most requests: 147,731, 33.44%")
    assert "Brooklyn 123,346 (27.92%)" in answer


def test_decimal_hours_keep_their_fraction():
    assert reports._n(Decimal("12.50")) == "12.5"
    assert reports._n(Decimal("40.00")) == "40"
    assert reports._n(None) == "n/a"


def test_resolution_answer_names_slowest_first_and_fastest_last():
    rows = [
        {"agency": "DOT", "agency_name": "Transportation", "closed_requests": 50,
         "median_resolution_hours": Decimal("90.25")},
        {"agency": "NYPD", "agency_name": "Police", "closed_requests": 900,
         "median_resolution_hours": Decimal("1.50")},
    ]
    answer = reports.REPORTS[1].answer(rows)
    assert "Slowest agency to close requests: DOT" in answer
    assert "Fastest: NYPD (Police), median 1.5 hours" in answer


def test_every_report_answers_a_realistic_row():
    rows_by_report = [
        [{"borough": "QUEENS", "requests": 10, "pct_of_total": Decimal("100.00")}],
        [{"agency": "DSNY", "agency_name": "Sanitation", "closed_requests": 10,
          "median_resolution_hours": Decimal("5.00")}],
        [{"borough": "BROOKLYN", "agency": "HPD", "open_requests": 7,
          "age_31_plus_days": 2, "oldest_age_days": Decimal("44.2")}],
        [{"complaint_type": "Noise", "total_requests": 9, "peak_day": "Saturday",
          "peak_hour": 23, "pct_weekend": Decimal("55.5")}],
        [{"incident_zip": "11226", "borough": "BROOKLYN", "total_requests": 8,
          "top_complaint_type": "Heat", "pct_of_zip": Decimal("25.0")}],
        [{"agency": "DOT", "agency_name": "Transportation", "closed_requests": 60,
          "pct_within_1_day": Decimal("20.0"), "pct_within_7_days": Decimal("70.0")},
         {"agency": "NYPD", "agency_name": "Police", "closed_requests": 900,
          "pct_within_1_day": Decimal("95.0"), "pct_within_7_days": Decimal("99.9")}],
        [{"borough": "BROOKLYN", "requests": 100, "pct_phone": Decimal("50.0"),
          "pct_online": Decimal("30.0"), "pct_mobile": Decimal("20.0")},
         {"borough": "UNKNOWN", "requests": 10, "pct_phone": Decimal("0.0"),
          "pct_online": Decimal("100.0"), "pct_mobile": Decimal("0.0")}],
        [{"complaint_type": "Elevator", "closed_requests": 60, "still_open": 4,
          "median_days_to_close": Decimal("12.5"), "p90_days_to_close": Decimal("40.0")}],
        [{"complaint_type": "Rodent", "borough": "BRONX", "median_resolution_hours":
          Decimal("90.0"), "citywide_median_hours": Decimal("45.0"),
          "ratio_to_citywide": Decimal("2.00")}],
        [{"calendar_date": "2026-12-01", "day_name": "Tuesday", "opened": 10, "closed": 4},
         {"calendar_date": "2026-12-02", "day_name": "Wednesday", "opened": 3, "closed": 9}],
    ]
    assert len(rows_by_report) == len(reports.REPORTS)
    for i, (report, rows) in enumerate(zip(reports.REPORTS, rows_by_report), 1):
        row = reports.build_answer(i, report, "SELECT 1", rows)
        assert row["question_no"] == i
        assert row["answer"] and "None" not in row["answer"]


def test_empty_result_gets_an_explicit_answer():
    row = reports.build_answer(3, reports.REPORTS[2], "SELECT 1", [])
    assert row["result_rows"] == 0
    assert row["answer"].startswith("No rows")


def test_channel_answer_weights_by_volume_and_ignores_unknown_for_extremes():
    rows = [
        {"borough": "BROOKLYN", "requests": 100, "pct_phone": Decimal("50.0"),
         "pct_online": Decimal("30.0"), "pct_mobile": Decimal("20.0")},
        {"borough": "UNKNOWN", "requests": 100, "pct_phone": Decimal("0.0"),
         "pct_online": Decimal("100.0"), "pct_mobile": Decimal("0.0")},
    ]
    answer = reports.REPORTS[6].answer(rows)
    assert answer.startswith("Citywide, 25.0% of requests come by phone, 65.0% online")
    assert "Most digital borough: Brooklyn" in answer


def test_trend_answer_reports_backlog_direction():
    grew = [{"calendar_date": "d1", "day_name": "Mon", "opened": 10, "closed": 4}]
    shrank = [{"calendar_date": "d1", "day_name": "Mon", "opened": 2, "closed": 9}]
    assert "the backlog grew by 6" in reports.REPORTS[9].answer(grew)
    assert "the backlog shrank by 7" in reports.REPORTS[9].answer(shrank)


def test_equity_answer_picks_the_largest_ratio():
    rows = [
        {"complaint_type": "Noise", "borough": "QUEENS", "median_resolution_hours": 2,
         "citywide_median_hours": 2, "ratio_to_citywide": Decimal("1.00")},
        {"complaint_type": "Rodent", "borough": "BRONX", "median_resolution_hours": 90,
         "citywide_median_hours": 45, "ratio_to_citywide": Decimal("2.00")},
    ]
    assert "Rodent in Bronx" in reports.REPORTS[8].answer(rows)
