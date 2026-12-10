"""Parsing of queries.sql into scheduled report statements. No Spark."""

import os
import re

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
