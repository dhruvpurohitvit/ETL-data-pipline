"""Turn the 5 analysis queries in queries.sql into scheduled report tables.

Pure Python - no Spark - so the parsing is unit tested locally
(tests/test_reports.py). Notebook 05 does the Spark part: it runs each
statement this module returns.

queries.sql stays the single source of truth for the SQL. The job does not
keep a second copy of any query, so the file a reviewer reads is exactly
what the schedule runs.
"""

import re
from typing import List, Tuple

from src import config

# One report table per query, in the order the queries appear in
# queries.sql. Prefixed rpt_ so they sort apart from the star schema.
REPORT_TABLES = (
    "rpt_requests_by_borough",
    "rpt_resolution_by_agency",
    "rpt_open_backlog",
    "rpt_top_complaint_types",
    "rpt_top_zips",
)

_LINE_COMMENT = re.compile(r"--[^\n]*")


def split_statements(sql_text: str) -> List[str]:
    """Split a SQL script into statements, comments removed.

    Deliberately simple: queries.sql has no semicolons or '--' inside string
    literals, and test_reports pins that, so a full SQL parser is not
    needed here.
    """
    without_comments = _LINE_COMMENT.sub("", sql_text)
    return [s.strip() for s in without_comments.split(";") if s.strip()]


def analysis_queries(sql_text: str) -> List[str]:
    """The SELECT/WITH statements, skipping USE CATALOG / USE SCHEMA.

    The USE lines in the file are for a person running it by hand. Notebook
    05 sets the catalog and schema from src/config.py instead, so a
    catalog override in config is honoured.
    """
    return [
        s for s in split_statements(sql_text)
        if not s.upper().startswith("USE ")
    ]


def build_report_statements(sql_text: str) -> List[Tuple[str, str]]:
    """[(fully-qualified report table, CREATE OR REPLACE ... AS <query>)].

    Raises ValueError if queries.sql does not hold exactly one query per
    report table, so adding or removing a query without updating
    REPORT_TABLES fails loudly instead of mislabelling a report.
    """
    queries = analysis_queries(sql_text)
    if len(queries) != len(REPORT_TABLES):
        raise ValueError(
            f"queries.sql holds {len(queries)} analysis queries but "
            f"REPORT_TABLES names {len(REPORT_TABLES)}. Keep them in step."
        )

    statements = []
    for name, query in zip(REPORT_TABLES, queries):
        target = config.table(config.GOLD_SCHEMA, name)
        statements.append(
            (target, f"CREATE OR REPLACE TABLE {target} AS\n{query}")
        )
    return statements
