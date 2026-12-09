"""Desk-check queries.sql without a Spark session.

Not a pytest test - it needs the optional `sqlglot` dependency, and the
authoritative check is running the queries in Databricks. This catches the
cheap mistakes first: a syntax error, or a column that does not exist in the
Gold schema.

    pip install sqlglot
    python tests/validate_queries.py
"""

import os
import re
import sys

import sqlglot
from sqlglot import exp

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

DIALECT = "databricks"
QUERIES_PATH = os.path.join(os.path.dirname(__file__), "..", "queries.sql")

# Column inventory, taken from src/gold.py's SELECT lists and DDL.
GOLD_SCHEMA = {
    "fact_service_requests": {
        "unique_key", "agency_key", "complaint_type_key", "location_key",
        "created_date_key", "closed_date_key", "status",
        "open_data_channel_type", "created_date", "closed_date", "due_date",
        "is_closed", "resolution_hours", "open_age_days", "latitude",
        "longitude", "record_hash", "last_run_id", "gold_built_at",
    },
    "dim_agency": {"agency_key", "agency", "agency_name", "request_count"},
    "dim_complaint_type": {"complaint_type_key", "complaint_type", "descriptor"},
    "dim_location": {
        "location_key", "borough", "incident_zip", "community_board",
        "centroid_latitude", "centroid_longitude", "request_count",
    },
    "dim_date": {
        "date_key", "calendar_date", "year", "quarter", "month", "month_name",
        "day_of_month", "week_of_year", "day_of_week", "day_name", "is_weekend",
    },
}


def main() -> int:
    with open(QUERIES_PATH, encoding="utf-8") as handle:
        sql_text = handle.read()

    # Let sqlglot do the statement splitting. Splitting on ';' by hand breaks
    # on a semicolon inside a comment or a string literal.
    try:
        parsed = sqlglot.parse(sql_text, dialect=DIALECT)
    except Exception as exc:
        print(f"FAIL  queries.sql does not parse as {DIALECT}: {exc}")
        return 1

    selects = [
        tree
        for tree in parsed
        if tree is not None and isinstance(tree, (exp.Select, exp.Query))
    ]

    print(f"queries.sql: {len(selects)} SELECT statement(s)\n")
    failures = 0

    for i, tree in enumerate(selects, start=1):
        label = f"query {i}"

        # Which Gold tables does it touch, and under what alias?
        alias_to_table = {}
        for table in tree.find_all(exp.Table):
            name = table.name
            if name in GOLD_SCHEMA:
                alias_to_table[table.alias or name] = name

        unknown_tables = {
            t.name
            for t in tree.find_all(exp.Table)
            if t.name not in GOLD_SCHEMA and not _is_cte(tree, t.name)
        }

        # Verify every alias-qualified column exists on that table.
        bad_columns = []
        for column in tree.find_all(exp.Column):
            qualifier = column.table
            if not qualifier or qualifier not in alias_to_table:
                continue  # unqualified, or refers to a CTE - skip
            table_name = alias_to_table[qualifier]
            if column.name not in GOLD_SCHEMA[table_name]:
                bad_columns.append(f"{table_name}.{column.name}")

        if unknown_tables:
            print(f"FAIL  {label}: unknown table(s) {sorted(unknown_tables)}")
            failures += 1
        elif bad_columns:
            print(f"FAIL  {label}: column(s) not in Gold schema {sorted(set(bad_columns))}")
            failures += 1
        else:
            tables = sorted(set(alias_to_table.values()))
            print(f"PASS  {label}: parses as {DIALECT}; tables {tables}")

    print()
    if failures:
        print(f"{failures} of {len(selects)} queries FAILED validation")
        return 1

    print(f"All {len(selects)} queries parse and reference only real Gold columns.")
    print("NOTE: this checks syntax and column names only. Run them in")
    print("Databricks against real data to verify the results.")
    return 0


def _is_cte(tree, name: str) -> bool:
    return any(cte.alias == name for cte in tree.find_all(exp.CTE))


if __name__ == "__main__":
    sys.exit(main())
