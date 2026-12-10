"""Turn the 5 analysis queries in queries.sql into scheduled, readable answers.

Pure Python - no Spark - so parsing and answer wording are unit tested
locally (tests/test_reports.py). Notebook 05 does the Spark part: it runs
the queries, saves each result as a report table, and writes one plain-
English answer per question to gold.rpt_business_answers.

queries.sql stays the single source of truth for the SQL. The job keeps no
second copy of any query, so the file a reviewer reads is exactly what the
schedule runs.
"""

import re
from dataclasses import dataclass
from typing import Callable, Dict, List, Sequence, Tuple

from src import config

Row = Dict[str, object]


# --------------------------------------------------------------------------
# Answer wording, one function per question. Each takes the query's result
# rows (as dicts, in the query's own ORDER BY) and returns one sentence or
# two. Kept deliberately plain: these are read by people, not machines.
# --------------------------------------------------------------------------
def _n(value) -> str:
    """12345 -> '12,345', 12.25 -> '12.2', None -> 'n/a'.

    Goes through float because Spark returns ROUND() results as Decimal,
    and int(Decimal('12.5')) would silently drop the fraction.
    """
    if value is None:
        return "n/a"
    number = float(value)
    return f"{number:,.0f}" if number.is_integer() else f"{number:,.1f}"


def _answer_borough(rows: Sequence[Row]) -> str:
    top = rows[0]
    rest = ", ".join(
        f"{r['borough'].title()} {_n(r['requests'])} ({r['pct_of_total']}%)"
        for r in rows[1:]
    )
    return (
        f"{top['borough'].title()} has the most requests: {_n(top['requests'])}, "
        f"{top['pct_of_total']}% of the total. Then: {rest}."
    )


def _answer_resolution(rows: Sequence[Row]) -> str:
    # The query orders by median DESC, so first = slowest, last = fastest.
    slow, fast = rows[0], rows[-1]
    return (
        f"Slowest agency to close requests: {slow['agency']} "
        f"({slow['agency_name']}), median {_n(slow['median_resolution_hours'])} "
        f"hours over {_n(slow['closed_requests'])} closed requests. "
        f"Fastest: {fast['agency']} ({fast['agency_name']}), median "
        f"{_n(fast['median_resolution_hours'])} hours. "
        f"{len(rows)} agencies compared."
    )


def _answer_backlog(rows: Sequence[Row]) -> str:
    top = rows[0]
    total_open = sum(int(r["open_requests"]) for r in rows)
    return (
        f"The biggest open backlog is {top['agency']} in "
        f"{top['borough'].title()}: {_n(top['open_requests'])} open requests, "
        f"{_n(top['age_31_plus_days'])} of them older than 30 days, oldest "
        f"{_n(top['oldest_age_days'])} days. The top {len(rows)} "
        f"borough-agency pairs hold {_n(total_open)} open requests."
    )


def _answer_complaints(rows: Sequence[Row]) -> str:
    top = rows[0]
    others = ", ".join(r["complaint_type"] for r in rows[1:4])
    return (
        f"The most common complaint is {top['complaint_type']}: "
        f"{_n(top['total_requests'])} requests, peaking on {top['peak_day']} "
        f"at {int(top['peak_hour']):02d}:00, {top['pct_weekend']}% on weekends. "
        f"Next: {others}."
    )


def _answer_zips(rows: Sequence[Row]) -> str:
    top = rows[0]
    return (
        f"ZIP {top['incident_zip']} ({str(top['borough']).title()}) files the "
        f"most requests: {_n(top['total_requests'])}. Its top complaint is "
        f"{top['top_complaint_type']}, {top['pct_of_zip']}% of that ZIP's "
        f"requests."
    )


@dataclass(frozen=True)
class Report:
    table: str
    question: str
    answer: Callable[[Sequence[Row]], str]


# One per query, in the order the queries appear in queries.sql.
REPORTS = (
    Report(
        "rpt_requests_by_borough",
        "Which borough has the most 311 requests?",
        _answer_borough,
    ),
    Report(
        "rpt_resolution_by_agency",
        "Which agencies take the longest to close a request?",
        _answer_resolution,
    ),
    Report(
        "rpt_open_backlog",
        "Where is the open backlog, and how old is it?",
        _answer_backlog,
    ),
    Report(
        "rpt_top_complaint_types",
        "What are the most common complaints, and when do they peak?",
        _answer_complaints,
    ),
    Report(
        "rpt_top_zips",
        "Which ZIP codes file the most requests, and about what?",
        _answer_zips,
    ),
)

REPORT_TABLES = tuple(r.table for r in REPORTS)
ANSWERS_TABLE = "rpt_business_answers"


# --------------------------------------------------------------------------
# Parsing queries.sql
# --------------------------------------------------------------------------
_LINE_COMMENT = re.compile(r"--[^\n]*")
_FROM_OR_JOIN = re.compile(r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_]*)", re.I)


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


def gold_tables_used(query: str) -> List[str]:
    """Star-schema tables a query reads, in first-use order.

    CTE names (per_type, ranked...) also follow FROM/JOIN, so keep only the
    fact_ and dim_ tables - the real Gold sources.
    """
    seen: List[str] = []
    for name in _FROM_OR_JOIN.findall(query):
        name = name.lower()
        if name.startswith(("fact_", "dim_")) and name not in seen:
            seen.append(name)
    return seen


def _check_count(queries: Sequence[str]) -> None:
    if len(queries) != len(REPORTS):
        raise ValueError(
            f"queries.sql holds {len(queries)} analysis queries but "
            f"REPORT_TABLES names {len(REPORTS)}. Keep them in step."
        )


def build_report_statements(sql_text: str) -> List[Tuple[str, str]]:
    """[(fully-qualified report table, CREATE OR REPLACE ... AS <query>)].

    Raises ValueError if queries.sql does not hold exactly one query per
    report, so adding or removing a query without updating REPORTS fails
    loudly instead of mislabelling an answer.
    """
    queries = analysis_queries(sql_text)
    _check_count(queries)
    statements = []
    for report, query in zip(REPORTS, queries):
        target = config.table(config.GOLD_SCHEMA, report.table)
        statements.append(
            (target, f"CREATE OR REPLACE TABLE {target} AS\n{query}")
        )
    return statements


def build_answer(
    question_no: int, report: Report, query: str, rows: Sequence[Row]
) -> Dict[str, object]:
    """One row of gold.rpt_business_answers."""
    answer = (
        report.answer(rows) if rows
        else "No rows: the current window holds no data for this question."
    )
    return {
        "question_no": question_no,
        "question": report.question,
        "report_table": config.table(config.GOLD_SCHEMA, report.table),
        "gold_tables_used": ", ".join(gold_tables_used(query)),
        "result_rows": len(rows),
        "answer": answer,
    }
