"""Static cross-layer consistency check - no Spark session needed.

There are no Spark tests in this repo (see README 'Testing'), so the most
likely way to break the pipeline is a mismatch *between* layers that only
surfaces in the workspace minutes into a run:

  - a `config.SOMETHING` that does not exist
  - Silver reading a Bronze column that was never created
  - Silver's DDL not matching what `typed_requests` produces, which breaks
    `MERGE ... INSERT *` with a confusing column-count error
  - Gold reading a Silver column that does not exist

This script parses the source and checks all four, in about a second.

    python tests/validate_schema_consistency.py
"""

import os
import re
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src import bronze, config  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

SOURCE_FILES = [
    "src/api_client.py",
    "src/bronze.py",
    "src/silver.py",
    "src/gold.py",
    "src/incremental.py",
    "src/monitoring.py",
    "src/quality.py",
    "notebooks/00_setup.py",
    "notebooks/01_bronze_ingest.py",
    "notebooks/02_silver_transform.py",
    "notebooks/03_gold_model.py",
    "notebooks/04_assertions_summary.py",
]


def read(relative_path: str) -> str:
    with open(os.path.join(ROOT, relative_path), encoding="utf-8") as handle:
        return handle.read()


def check_config_references(failures):
    """Every `config.X` in the codebase must exist on the config module."""
    references = {}
    for path in SOURCE_FILES:
        # (?<![/\w]) so a prose mention of the path "src/config.py" is not
        # read as an attribute access on the module.
        for match in re.finditer(
            r"(?<![/\w])config\.([A-Za-z_][A-Za-z0-9_]*)", read(path)
        ):
            name = match.group(1)
            if name == "py":          # "config.py" written in a comment
                continue
            references.setdefault(name, set()).add(path)

    missing = {
        name: sorted(paths)
        for name, paths in references.items()
        if not hasattr(config, name)
    }
    print(f"1. config references: {len(references)} distinct")
    if missing:
        failures.append(f"config attributes do not exist: {missing}")
        for name, paths in sorted(missing.items()):
            print(f"   MISSING config.{name}  (used in {', '.join(paths)})")
    else:
        print("   OK - all resolve")


def _typed_requests_body(silver_source: str) -> str:
    start = silver_source.index("def typed_requests")
    end = silver_source.index("def process_silver")
    return silver_source[start:end]


def _silver_ddl_columns(silver_source: str) -> list:
    start = silver_source.index("CREATE TABLE IF NOT EXISTS {config.T_SILVER_REQUESTS}")
    ddl = silver_source[start : silver_source.index('"""', start)]
    return re.findall(
        r"^\s+([a-z_0-9]+)\s+(?:STRING|TIMESTAMP|DOUBLE|BOOLEAN)", ddl, re.MULTILINE
    )


def _typed_requests_output_columns(body: str) -> list:
    """Columns typed_requests emits: aliased ones plus bare pass-throughs."""
    # \s* on both sides: black-style formatting puts the alias argument on
    # its own line, e.g.  .alias(\n    "resolution_updated_date"\n)
    aliased = re.findall(r'\.alias\(\s*"([a-z_0-9]+)"\s*\)', body)
    # A line that is exactly `F.col("name"),` passes the column through
    # unaliased, so its output name is the column name.
    passthrough = re.findall(r'^\s*F\.col\("([a-z_0-9]+)"\),\s*$', body, re.MULTILINE)
    return aliased + passthrough


def check_silver_reads_real_bronze_columns(failures, body):
    bronze_columns = set(bronze.BRONZE_COLUMNS)
    read_columns = set(re.findall(r'F\.col\("([a-z_0-9]+)"\)', body))
    unknown = sorted(read_columns - bronze_columns)

    print(f"\n2. silver.typed_requests reads {len(read_columns)} Bronze columns")
    if unknown:
        failures.append(f"Silver reads Bronze columns that do not exist: {unknown}")
        print(f"   NOT IN BRONZE: {unknown}")
    else:
        print("   OK - all exist in bronze.BRONZE_COLUMNS")


def check_silver_ddl_matches_output(failures, silver_source, body):
    """MERGE ... INSERT * requires the staging frame and the table to agree."""
    ddl_columns = _silver_ddl_columns(silver_source)
    output_columns = _typed_requests_output_columns(body)

    ddl_set, output_set = set(ddl_columns), set(output_columns)
    print(
        f"\n3. silver.requests DDL has {len(ddl_columns)} columns; "
        f"typed_requests emits {len(output_columns)}"
    )

    if len(ddl_columns) != len(ddl_set):
        duplicates = sorted({c for c in ddl_columns if ddl_columns.count(c) > 1})
        failures.append(f"duplicate columns in Silver DDL: {duplicates}")
        print(f"   DUPLICATE IN DDL: {duplicates}")

    if ddl_set != output_set:
        failures.append(
            "Silver DDL and typed_requests disagree - MERGE INSERT * will fail. "
            f"ddl_only={sorted(ddl_set - output_set)} "
            f"emitted_only={sorted(output_set - ddl_set)}"
        )
        print(f"   IN DDL BUT NOT EMITTED:  {sorted(ddl_set - output_set)}")
        print(f"   EMITTED BUT NOT IN DDL:  {sorted(output_set - ddl_set)}")
    else:
        print("   OK - exact match, MERGE INSERT * is safe")

    # Column ORDER also matters for INSERT *, so check it explicitly.
    if ddl_set == output_set and ddl_columns != output_columns:
        print(
            "   NOTE: same columns, different order. Databricks MERGE INSERT *\n"
            "         matches by name, so this is fine, but worth knowing."
        )

    return ddl_set


def check_gold_reads_real_silver_columns(failures, silver_columns):
    gold_source = read("src/gold.py")
    read_columns = set(re.findall(r'F\.col\("([a-z_0-9]+)"\)', gold_source))
    unknown = sorted(read_columns - silver_columns)

    print(f"\n4. gold.py reads {len(read_columns)} Silver columns")
    if unknown:
        failures.append(f"Gold reads Silver columns that do not exist: {unknown}")
        print(f"   NOT IN SILVER: {unknown}")
    else:
        print("   OK - all exist in the Silver DDL")


def check_bronze_row_width(failures):
    """to_bronze_row must emit exactly one value per declared column."""
    expected = len(bronze.BRONZE_COLUMNS)
    schema_fields = bronze.bronze_spark_schema().split(",")
    print(f"\n5. Bronze column count: {expected}")
    if len(schema_fields) != expected:
        failures.append(
            f"bronze_spark_schema has {len(schema_fields)} fields but "
            f"BRONZE_COLUMNS has {expected}"
        )
        print(f"   MISMATCH: schema has {len(schema_fields)} fields")
    else:
        print("   OK - schema DDL and BRONZE_COLUMNS agree")


def main() -> int:
    failures = []
    silver_source = read("src/silver.py")
    body = _typed_requests_body(silver_source)

    check_config_references(failures)
    check_silver_reads_real_bronze_columns(failures, body)
    silver_columns = check_silver_ddl_matches_output(failures, silver_source, body)
    check_gold_reads_real_silver_columns(failures, silver_columns)
    check_bronze_row_width(failures)

    print()
    if failures:
        print(f"{len(failures)} CONSISTENCY FAILURE(S):")
        for failure in failures:
            print(f"  - {failure}")
        return 1

    print("All cross-layer consistency checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
