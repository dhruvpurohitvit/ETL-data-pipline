"""Generate dashboards/nyc311_analytics.lvdash.json, the Databricks AI/BI
(Lakeview) dashboard for this pipeline.

    python dashboards/build_dashboard.py

The dashboard reads the gold.rpt_* tables that job task 5 refreshes, plus
the fact table, quarantine and run log for the headline numbers. It holds
no business logic of its own: every number comes from queries.sql (through
the rpt_* tables) or from a one-line aggregate defined below, so the
dashboard and the scheduled answers can never disagree.

Why a generator instead of a hand-edited JSON file: the export format is
verbose (a table column alone has ~20 keys), so the layout is far easier
to read and review here than in the JSON it produces.
"""

import json
import os

CATALOG = "workspace"
GOLD = f"{CATALOG}.nyc311_gold"
SILVER = f"{CATALOG}.nyc311_silver"
OPS = f"{CATALOG}.nyc311_ops"

OUT = os.path.join(os.path.dirname(__file__), "nyc311_analytics.lvdash.json")


# --------------------------------------------------------------------------
# Datasets
# --------------------------------------------------------------------------
DATASETS = {
    "kpi": (
        "Headline numbers",
        f"""SELECT
  COUNT(*) AS total_requests,
  COUNT_IF(NOT is_closed) AS open_requests,
  ROUND(100.0 * COUNT_IF(is_closed) / COUNT(*), 1) AS pct_closed,
  ROUND(PERCENTILE_APPROX(resolution_hours, 0.5), 1) AS median_hours_to_close,
  ROUND(100.0 * COUNT_IF(resolution_hours <= 168)
        / NULLIF(COUNT(resolution_hours), 0), 1) AS pct_closed_within_7_days
FROM {GOLD}.fact_service_requests""",
    ),
    "dq": (
        "Rejected records",
        f"""SELECT COUNT(DISTINCT unique_key) AS rejected_records
FROM {SILVER}.quarantine
WHERE is_rejected""",
    ),
    "quarantine": (
        "Quarantine by rule",
        f"""SELECT rule_name, severity, COUNT(*) AS violations
FROM {SILVER}.quarantine
GROUP BY rule_name, severity""",
    ),
    "runlog": (
        "Recent task runs",
        f"""SELECT started_at, run_id, task_name, status, rows_read, rows_inserted,
       rows_updated, rows_skipped, rows_rejected, ROUND(duration_s) AS seconds
FROM {OPS}.pipeline_run_log
ORDER BY started_at DESC
LIMIT 30""",
    ),
    "answers": (
        "Business answers",
        f"""SELECT question_no, question, answer, gold_tables_used, report_table
FROM {GOLD}.rpt_business_answers""",
    ),
    "q1": ("Q1 Requests by borough", f"SELECT * FROM {GOLD}.rpt_requests_by_borough"),
    "q2": ("Q2 Resolution by agency", f"SELECT * FROM {GOLD}.rpt_resolution_by_agency"),
    "q3": ("Q3 Open backlog", f"SELECT * FROM {GOLD}.rpt_open_backlog"),
    "q4": ("Q4 Top complaint types", f"SELECT * FROM {GOLD}.rpt_top_complaint_types"),
    "q5": ("Q5 Top ZIP codes", f"SELECT * FROM {GOLD}.rpt_top_zips"),
    "q6": ("Q6 Agency service level", f"SELECT * FROM {GOLD}.rpt_agency_sla"),
    "q7": ("Q7 Channel mix by borough", f"SELECT * FROM {GOLD}.rpt_channel_mix_by_borough"),
    "q8": ("Q8 Slowest complaint types", f"SELECT * FROM {GOLD}.rpt_slowest_complaint_types"),
    "q9": ("Q9 Borough equity", f"SELECT * FROM {GOLD}.rpt_borough_equity"),
    "q10": ("Q10 Opened vs closed", f"SELECT * FROM {GOLD}.rpt_daily_opened_vs_closed"),
}


# --------------------------------------------------------------------------
# Widget helpers
# --------------------------------------------------------------------------
def _query(dataset, fields, disaggregated=False):
    return [{
        "name": "main_query",
        "query": {
            "datasetName": dataset,
            "fields": [{"name": n, "expression": e} for n, e in fields],
            "disaggregated": disaggregated,
        },
    }]


def _pos(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def text(name, lines, pos):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": lines}},
            "position": _pos(*pos)}


def counter(name, dataset, column, title, pos):
    field = f"sum({column})"
    return {
        "widget": {
            "name": name,
            "queries": _query(dataset, [(field, f"SUM(`{column}`)")]),
            "spec": {
                "version": 2,
                "widgetType": "counter",
                "encodings": {"value": {"fieldName": field, "displayName": title}},
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": _pos(*pos),
    }


def bar(name, dataset, x, ys, title, pos, color=None, layout=None,
        sort_by_value=True, x_label=None):
    """Bar chart. ys = [(column, label), ...]; more than one = multi-series."""
    fields = [(x, f"`{x}`")] + [(f"sum({c})", f"SUM(`{c}`)") for c, _ in ys]
    if color:
        fields.append((color, f"`{color}`"))
    x_enc = {"fieldName": x, "scale": {"type": "categorical"},
             "displayName": x_label or x.replace("_", " ").title()}
    if sort_by_value:
        x_enc["scale"]["sort"] = {"by": "y-reversed"}
    if len(ys) == 1:
        y_enc = {"fieldName": f"sum({ys[0][0]})", "scale": {"type": "quantitative"},
                 "displayName": ys[0][1]}
    else:
        y_enc = {"scale": {"type": "quantitative"},
                 "fields": [{"fieldName": f"sum({c})", "displayName": label}
                            for c, label in ys]}
    encodings = {"x": x_enc, "y": y_enc}
    if color:
        encodings["color"] = {"fieldName": color, "scale": {"type": "categorical"},
                              "displayName": color.replace("_", " ").title()}
    spec = {"version": 3, "widgetType": "bar", "encodings": encodings,
            "frame": {"showTitle": True, "title": title}}
    if layout:
        spec["mark"] = {"layout": layout}
    return {"widget": {"name": name, "queries": _query(dataset, fields), "spec": spec},
            "position": _pos(*pos)}


def line(name, dataset, x, ys, title, pos):
    fields = [(x, f"`{x}`")] + [(f"sum({c})", f"SUM(`{c}`)") for c, _ in ys]
    return {
        "widget": {
            "name": name,
            "queries": _query(dataset, fields),
            "spec": {
                "version": 3,
                "widgetType": "line",
                "encodings": {
                    "x": {"fieldName": x, "scale": {"type": "temporal"},
                          "displayName": x.replace("_", " ").title()},
                    "y": {"scale": {"type": "quantitative"},
                          "fields": [{"fieldName": f"sum({c})", "displayName": label}
                                     for c, label in ys]},
                },
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": _pos(*pos),
    }


def _table_column(field, title, kind, order):
    return {
        "fieldName": field, "booleanValues": ["false", "true"],
        "imageUrlTemplate": "{{ @ }}", "imageTitleTemplate": "{{ @ }}",
        "imageWidth": "", "imageHeight": "",
        "linkUrlTemplate": "{{ @ }}", "linkTextTemplate": "{{ @ }}",
        "linkTitleTemplate": "{{ @ }}", "linkOpenInNewTab": True,
        "type": kind, "displayAs": kind, "visible": True, "order": order,
        "title": title, "allowSearch": False,
        "alignContent": "right" if kind in ("integer", "float") else "left",
        "allowHTML": False, "highlightLinks": False,
        "useMonospaceFont": False, "preserveWhitespace": False,
        "displayName": title,
    }


def table(name, dataset, columns, title, pos):
    """columns = [(field, title, kind)], kind in string/integer/float/datetime."""
    return {
        "widget": {
            "name": name,
            "queries": _query(dataset, [(c, f"`{c}`") for c, _, _ in columns],
                              disaggregated=True),
            "spec": {
                "version": 1,
                "widgetType": "table",
                "encodings": {"columns": [
                    _table_column(c, t, k, 100000 + i)
                    for i, (c, t, k) in enumerate(columns)
                ]},
                "invisibleColumns": [],
                "allowHTMLByDefault": False,
                "itemsPerPage": 25,
                "paginationSize": "default",
                "condensed": True,
                "withRowNumber": False,
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": _pos(*pos),
    }


# --------------------------------------------------------------------------
# Pages (6-column grid)
# --------------------------------------------------------------------------
overview = [
    text("title", [
        # Lakeview joins these lines with no separator: each needs its own \n.
        "## NYC 311 Service Requests\n",
        "\n",
        "Requests updated in the pipeline's load window. Refreshed by every run "
        "of the `nyc311_pipeline` job. Source: NYC Open Data, dataset `erm2-nwe9`.\n",
    ], (0, 0, 6, 2)),
    counter("kpi_total", "kpi", "total_requests", "Requests", (0, 2, 2, 3)),
    counter("kpi_open", "kpi", "open_requests", "Open backlog", (2, 2, 2, 3)),
    counter("kpi_closed", "kpi", "pct_closed", "% closed", (4, 2, 2, 3)),
    counter("kpi_median", "kpi", "median_hours_to_close", "Median hours to close", (0, 5, 2, 3)),
    counter("kpi_sla", "kpi", "pct_closed_within_7_days", "% closed within 7 days", (2, 5, 2, 3)),
    counter("kpi_rejected", "dq", "rejected_records", "Records rejected by quality checks", (4, 5, 2, 3)),
    line("q10_trend", "q10", "calendar_date",
         [("opened", "Opened"), ("closed", "Closed")],
         "Q10. Is the City keeping up? Requests opened vs closed per day", (0, 8, 6, 6)),
    bar("q1_borough", "q1", "borough", [("requests", "Requests")],
        "Q1. Requests by borough", (0, 14, 3, 6)),
    bar("q4_types", "q4", "complaint_type", [("total_requests", "Requests")],
        "Q4. Most common complaint types", (3, 14, 3, 6), x_label="Complaint type"),
]

performance = [
    bar("q2_agency", "q2", "agency", [("median_resolution_hours", "Median hours to close")],
        "Q2. Median hours to close, by agency (closed requests)", (0, 0, 3, 7)),
    bar("q6_sla", "q6", "agency",
        [("pct_within_1_day", "% within 1 day"), ("pct_within_7_days", "% within 7 days")],
        "Q6. Service level: share closed within 1 day and 7 days", (3, 0, 3, 7),
        layout="group", sort_by_value=False),
    bar("q8_slowest", "q8", "complaint_type", [("median_days_to_close", "Median days to close")],
        "Q8. Problems that wait longest for a fix", (0, 7, 3, 7), x_label="Complaint type"),
    bar("q9_equity", "q9", "complaint_type", [("median_resolution_hours", "Median hours")],
        "Q9. Same complaint, by borough: median hours to close", (3, 7, 3, 7),
        color="borough", layout="group", sort_by_value=False, x_label="Complaint type"),
]

demand = [
    bar("q3_backlog", "q3", "agency", [("open_requests", "Open requests")],
        "Q3. Open backlog by agency and borough", (0, 0, 6, 7), color="borough",
        layout="stack"),
    bar("q5_zips", "q5", "incident_zip", [("total_requests", "Requests")],
        "Q5. ZIP codes with the most requests", (0, 7, 3, 7), x_label="ZIP code"),
    bar("q7_channels", "q7", "borough",
        [("pct_phone", "Phone"), ("pct_online", "Online"),
         ("pct_mobile", "Mobile app"), ("pct_other_or_unknown", "Other / unknown")],
        "Q7. How people report problems, by borough (% of requests)", (3, 7, 3, 7),
        layout="stack", sort_by_value=False),
]

answers_and_health = [
    table("answers_table", "answers", [
        ("question_no", "#", "integer"),
        ("question", "Question", "string"),
        ("answer", "Answer", "string"),
        ("gold_tables_used", "Gold tables used", "string"),
        ("report_table", "Full result", "string"),
    ], "The 10 business questions, answered", (0, 0, 6, 9)),
    table("runlog_table", "runlog", [
        ("started_at", "Started", "datetime"),
        ("task_name", "Task", "string"),
        ("status", "Status", "string"),
        ("rows_read", "Read", "integer"),
        ("rows_inserted", "Inserted", "integer"),
        ("rows_updated", "Updated", "integer"),
        ("rows_skipped", "Skipped", "integer"),
        ("rows_rejected", "Rejected", "integer"),
        ("seconds", "Seconds", "float"),
        ("run_id", "Run id", "string"),
    ], "Pipeline run log: row counts for every task of every run", (0, 9, 6, 8)),
    bar("quarantine_rules", "quarantine", "rule_name", [("violations", "Violations")],
        "Data quality: quarantined violations by rule", (0, 17, 6, 5),
        color="severity", layout="stack", x_label="Rule"),
]


def _page(name, title, layout):
    return {"name": name, "displayName": title, "layout": layout,
            "pageType": "PAGE_TYPE_CANVAS"}


DASHBOARD = {
    "datasets": [
        {"name": key, "displayName": label, "queryLines": [line + "\n" for line in sql.split("\n")]}
        for key, (label, sql) in DATASETS.items()
    ],
    "pages": [
        _page("overview", "Overview", overview),
        _page("performance", "Service performance", performance),
        _page("demand", "Demand and backlog", demand),
        _page("answers", "Answers and pipeline health", answers_and_health),
    ],
}


def build() -> dict:
    return DASHBOARD


if __name__ == "__main__":
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(DASHBOARD, f, indent=2)
        f.write("\n")
    print(f"wrote {OUT}")
