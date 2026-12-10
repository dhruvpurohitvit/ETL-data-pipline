# NYC 311 Service Requests - incremental data pipeline

A daily, incremental pipeline that loads NYC 311 service requests from the
City's public SODA API into a Bronze/Silver/Gold lakehouse on **Databricks
Free Edition**, with data quality quarantining, a star schema, and
orchestration that logs row counts for every task of every run.

Built with PySpark, Delta Lake and SQL. Written in VS Code, version
controlled in Git, executed in Databricks via a Git folder.

---

## Contents

- [Architecture](#architecture)
- [Source](#source)
- [Setup](#setup)
- [Running the pipeline](#running-the-pipeline)
- [Data model and grains](#data-model-and-grains)
- [Incremental loading](#incremental-loading)
- [Data quality](#data-quality)
- [Orchestration and monitoring](#orchestration-and-monitoring)
- [Queries](#queries)
- [Screenshots](#screenshots)
- [Testing](#testing)
- [Repository layout](#repository-layout)
- [Assumptions](#assumptions)
- [Limitations](#limitations)
- [What I'd change for production](#what-id-change-for-production)

---

## Architecture

```mermaid
flowchart TD
    API["NYC 311 SODA API<br/>erm2-nwe9<br/>paginated, rate limited"]

    subgraph INGEST["Task 1 - ingest_bronze"]
        CLIENT["api_client.py<br/>$limit / $offset / $order<br/>backoff on 429 and 5xx<br/>honours Retry-After"]
        BRONZE[("bronze.requests_raw<br/>MERGE on<br/>unique_key + record_hash<br/>append-only history")]
    end

    subgraph TRANSFORM["Task 2 - silver_transform"]
        QUALITY["quality.py<br/>10 rules<br/>critical / error / warning"]
        SILVER[("silver.requests<br/>MERGE on unique_key<br/>current state")]
        QUAR[("silver.quarantine<br/>rule, reason, severity<br/>raw_record")]
    end

    subgraph MODEL["Task 3 - gold_model"]
        FACT[("fact_service_requests")]
        DIMS[("dim_agency<br/>dim_complaint_type<br/>dim_location<br/>dim_date")]
    end

    subgraph VERIFY["Task 4 - assertions_summary"]
        ASSERT["8 invariants<br/>raises and fails the job"]
    end

    subgraph OPS["nyc311_ops"]
        RUNLOG[("pipeline_run_log<br/>row counts per task")]
        PAGELOG[("api_page_log<br/>per page attempt")]
        WM[("pipeline_watermarks")]
    end

    API -->|paginate| CLIENT --> BRONZE
    BRONZE --> QUALITY
    QUALITY -->|accepted| SILVER
    QUALITY -->|violations| QUAR
    SILVER --> DIMS --> FACT
    FACT --> ASSERT
    SILVER -.-> ASSERT

    CLIENT -.->|per page| PAGELOG
    INGEST -.-> RUNLOG
    TRANSFORM -.-> RUNLOG
    MODEL -.-> RUNLOG
    VERIFY -.-> RUNLOG
    WM -->|read window| CLIENT
    SILVER ==>|advance only after success| WM

    QUERIES["queries.sql<br/>5 analytical queries"]
    FACT --> QUERIES
```

The watermark edge is emphasised because it is the heart of the incremental
design: it is read at the start, and advanced **only after both Bronze and
Silver have succeeded**.

### Layer responsibilities

| Layer | Holds | Write pattern |
|---|---|---|
| **Bronze** | Everything the API returned, untyped, with ingest metadata | `MERGE` on `(unique_key, record_hash)` - append-only observation history |
| **Silver** | Cleaned, typed, current state - one row per request | `MERGE` on `unique_key` - update in place |
| **Gold** | Star schema for analytics | Full rebuild (`overwrite`) from Silver |
| **Ops** | Run log, page log, watermark | Append / `MERGE` |

---

## Source

| Property | Value |
|---|---|
| Dataset | [311 Service Requests](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9) (`erm2-nwe9`) |
| Endpoint | `https://data.cityofnewyork.us/resource/erm2-nwe9.json` |
| API | Socrata SODA 2.1 |
| Auth | Free app token, sent as `X-App-Token` header |
| Initial window | `:updated_at` from 4 days ago to 2 days ago (`LOOKBACK_DAYS = 4`, `INITIAL_END_OFFSET_DAYS = 2`) |
| Later windows | `:updated_at` from the watermark minus 24 hours to now |
| Page size | 10,000 (`PAGE_SIZE`), ordered by `:updated_at,:id` |

**Why such a short window.** The cursor is `:updated_at`, and the city's
daily refresh re-stamps roughly 200,000 existing rows a day. So a window
by update time holds far more rows than the same window by creation time:

| Measured on the live API | Rows |
|---|---|
| Created in the last 30 days (2026-12-09) | 329,811 |
| Created in the last 7 days (2026-12-09) | 67,585 |
| **Updated** in a 2-day window (2026-12-10) | **441,518** |

The first real run used a 5-day update window, passed 80,000 rows, and
timed out. 2 days is still ~45 pages - plenty to prove pagination - and
fits the Free Edition quota. One constant in `src/config.py` changes it.

**Why `$order=:updated_at,:id` and not `unique_key`.** Offset paging needs a
total order, and both give one. But on the live API, sorting a filtered
window by `unique_key` took 90 seconds for 1,000 rows and timed out on
deeper pages, while sorting by the filtered column returned 10,000 rows in
17 seconds, and still 22 seconds at offset 200,000. Ordering by the cursor
first lets the server walk the filtered rows in order instead of sorting
them all for every page.

**What the Gold numbers mean.** Because the window is by update time, Gold
holds requests *touched* in the window, which includes many older requests
re-stamped by the bulk refresh. Read query results as "requests updated in
this window", not "requests filed in this window".

Full Phase 0 findings - field types, `:updated_at` behaviour, observed
throttling, threshold sanity checks - are in
[`docs/source_notes.md`](docs/source_notes.md).

---

## Setup

### 1. Get an app token

Create one free at
[data.cityofnewyork.us developer settings](https://data.cityofnewyork.us/profile/edit/developer_settings).

Anonymous requests do work but are throttled hard - during Phase 0 several
consecutive anonymous calls returned `503 service-unavailable`. A token is
required for a reliable multi-page load.

### 2. Local development

```bash
git clone https://github.com/dhruvpurohitvit/ETL-data-pipline
cd ETL-data-pipline

python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

cp .env.example .env             # then put your token in .env
pytest tests/ -q                 # 121 tests, no network, no Spark
```

`.env` is gitignored. The token is read via
`os.environ.get("NYC311_APP_TOKEN")` and is **never** printed, logged, or
written to a table.

### 3. Databricks

**a. Link the repo as a Git folder**

Workspace -> Create -> Git folder -> paste the repo HTTPS URL. Databricks
puts the repo root on `sys.path`, so `from src import bronze` works in a
notebook with no packaging step.

**b. Store the token**

Preferred - a secret scope (needs the CLI or the SCIM API):

```bash
databricks secrets create-scope nyc311
databricks secrets put-secret nyc311 app_token
```

This matches `SECRET_SCOPE = "nyc311"` / `SECRET_KEY = "app_token"` in
`src/config.py`.

Fallback if secret scopes are unavailable on Free Edition - put the token in
a Unity Catalog Volume:

```
/Volumes/workspace/nyc311_ops/secrets/nyc311_app_token
```

`config.get_app_token()` resolves in this order, first hit wins:

1. `NYC311_APP_TOKEN` environment variable (local dev)
2. `dbutils.secrets.get("nyc311", "app_token")`
3. the Volume file above

If all three miss it raises `TokenNotFoundError`, whose message names the
three locations and **never** contains a token value.

**c. Confirm the catalog**

`config.CATALOG` defaults to `workspace`. Notebook `00_setup.py` prints both
`current_catalog()` and the configured value so a mismatch is obvious.
Override with the `NYC311_CATALOG` env var or by editing `src/config.py`.

**d. Create schemas and tables**

Run [`notebooks/00_setup.py`](notebooks/00_setup.py). It is idempotent -
all DDL is `CREATE ... IF NOT EXISTS`. It also verifies the token resolves
(printing only its length) and makes one real API call to confirm outbound
internet works from the workspace.

---

## Running the pipeline

### As a job (the intended path)

Asset Bundle:

```bash
databricks bundle validate
databricks bundle deploy --target dev
databricks bundle run nyc311_pipeline
```

If the CLI is not usable, [`jobs/nyc311_pipeline_job.json`](jobs/nyc311_pipeline_job.json)
is the same definition for the Workflows UI.

Tasks run in order: `ingest_bronze` -> `silver_transform` -> `gold_model`
-> `assertions_summary` -> `business_queries`.

The job used for the demo was built by hand in the Workflows UI from these
same notebooks (Source: Workspace, pointing at the Git folder), because the
legacy CLI on the build machine predates Asset Bundles. In that setup, click
**Pull** in the Git folder after every push; a `source: GIT` job like the
bundle's reads `main` directly and needs no pull.

### Interactively, notebook by notebook

Run `01` then `02` then `03` then `04` then `05`, in order. They pass `run_id` and
`window_end` through Databricks task values, with a fallback to the latest
Bronze run when a notebook is run alone.

One deliberate difference when running notebook 02 on its own: with no
`window_end` from the ingest task, it **does not advance the watermark** and
says so. That is intentional - advancing it from a partial manual run would
skip data.

### Demonstrating idempotency

Run the job twice. The second run re-reads the last 24 hours of the first
window (the overlap) plus everything updated since. Three things show it
loaded only new or changed data and created no duplicates:

1. **Bronze `rows_skipped`** in `ops.pipeline_run_log` - rows from the
   overlap that Bronze already held in exactly this state. They are counted,
   not re-inserted.
2. **Silver `rows_updated`** - requests seen before whose content changed
   (typically a closure) are updated in place, not added again.
3. **No duplicate keys** - assertions 1, 2 and 8 in notebook 04 fail the job
   if `unique_key` repeats in Silver or Gold, or if re-MERGEing the run's
   own Bronze rows would insert anything. To show it by hand:

```sql
SELECT COUNT(*) AS rows, COUNT(DISTINCT unique_key) AS distinct_keys
FROM workspace.nyc311_silver.requests;   -- the two numbers must match
```

Because the first load stops 2 days short of now
(`INITIAL_END_OFFSET_DAYS = 2`), the second run genuinely finds new requests
to insert and requests that closed in the meantime to update - rather than
being a no-op you have to take on faith.

---

## Data model and grains

Grain is stated for every table, because getting it wrong is how a warehouse
starts double counting.

| Table | Grain - one row per... | Notes |
|---|---|---|
| `bronze.requests_raw` | **distinct observed state** of a request - `(unique_key, record_hash)` | Append-only. Change history for free: an unchanged record adds nothing, a changed one adds a row. |
| `silver.requests` | **service request** (`unique_key`) | Current state. Updated in place as the request progresses. |
| `silver.quarantine` | **violation per run** - `(run_id, unique_key, rule_name)` | A record can appear more than once if it breaks several rules. |
| `gold.fact_service_requests` | **service request** (`unique_key`), latest state | Transaction-grain fact. `COUNT(*)` counts requests. |
| `gold.dim_agency` | agency code | |
| `gold.dim_complaint_type` | `complaint_type` + `descriptor` | Null descriptor is a real member, not an error. |
| `gold.dim_location` | `borough` + `incident_zip` + `community_board` | Includes a ZIP-level centroid. |
| `gold.dim_date` | calendar date | Built with `sequence()` from the real Silver range - no gaps. |

### Fact measures

| Measure | Populated when | Why |
|---|---|---|
| `is_closed` | always | Boolean |
| `resolution_hours` | **closed only**, and only if `closed_date >= created_date` | `AVG()` is honest with no `WHERE` clause |
| `open_age_days` | **open only** | Mirror image of the above |

`resolution_hours` and `open_age_days` are never both populated, so they
cannot be accidentally summed together. Asserted in notebook 04.

### Why hash surrogate keys

Keys are `SHA-256` of the business key rather than generated sequences:

1. **Gold stays rebuildable.** `CREATE OR REPLACE` with a sequence would
   renumber every key on each rebuild, breaking saved queries and
   screenshots.
2. **No lookup needed.** The fact computes its own foreign keys with the
   same expression the dimension uses, so fact and dimensions can be built
   independently and still join.
3. **Reproducible.** The same business key always yields the same key, so a
   rebuild is verifiable.

Cost: 64-character keys with no human readability. Fine at this scale; see
[What I'd change for production](#what-id-change-for-production).

Null business-key parts are coalesced to the literal `UNKNOWN` before
hashing, so **every fact foreign key resolves** and no request is lost to an
inner join. Verified by assertion 3.

---

## Incremental loading

### The contract

1. Read the watermark from `ops.pipeline_watermarks`
2. Subtract `INCREMENTAL_OVERLAP_HOURS` (default 24) to build the window
3. Paginate the API, `MERGE` into Bronze
4. Process Silver
5. **Only then** advance the watermark

Step 5 is last deliberately. If anything in 3-4 fails, the watermark is
untouched and the next run re-reads the same window. Re-reading is free
because every write is a `MERGE` on a business key.

The API client raises `IncompleteFetchError` if any page fails after all
retries, so a partial fetch can never be mistaken for a complete one.

### Cursor: `:updated_at`, with the caveat documented

Phase 0 confirmed `:updated_at` is both selectable (`$select=:*,*`) and
filterable (`$where=:updated_at > '...'` returns HTTP 200), so it is the
cursor. It catches every edit, including a status change to an old request.

**The caveat that shaped the design:** the publisher stamps `:updated_at` in
**bulk** - thousands of rows share one identical timestamp. It records when
the publisher's pipeline touched the row, not when the request really
changed.

This is why **`record_hash` excludes all Socrata system fields**. If the
hash included `:updated_at`, a bulk refresh would make every record look
changed, Bronze would grow without bound, and "a re-run inserts 0 rows"
would never hold. Covered by `test_hash_ignores_socrata_system_fields`.

Setting `USE_UPDATED_AT_CURSOR = False` switches to the fallback
`created_date >= start OR closed_date >= start`. That fallback **misses
edits that change neither date** - a corrected descriptor, a borough
reassignment. The `OR` is required so a request created before the window
but closed inside it still has its closure captured.

### Why MERGE everywhere

| Layer | Key | On match |
|---|---|---|
| Bronze | `(unique_key, record_hash)` | Nothing - no `WHEN MATCHED` clause at all, which is what makes a re-run insert 0 |
| Silver | `unique_key` | Update **only if** `record_hash` differs **and** the incoming record is not older |

That second guard matters: with a 24-hour overlap we can legitimately
re-read an older observation, and it must not overwrite newer state.

---

## Data quality

Full detail, real measured numbers, and which nulls are valid:
[**DATA_QUALITY.md**](DATA_QUALITY.md).

Summary - 10 record-level rules plus one batch-level rule, at three
severities:

- `critical` / `error` -> **rejected**, not in Silver, in `quarantine`
- `warning` -> **kept** in Silver with the single bad field nulled, still
  logged to `quarantine`

Every violation carries a rule name, a human-readable reason, a severity and
the full original payload, so no rejection is unexplainable.

Measured over 3,000 real records from the live window: **2 rejected
(0.07%)**, both `closed_before_created` - by 3 seconds, almost certainly
clock skew between city systems. Meanwhile **806 open requests (26.9%) had
no `closed_date`, and all were correctly accepted** - treating that as an
error would have deleted the entire backlog and broken query 3.

The rules live in one place, in plain Python
([`src/quality.py`](src/quality.py)), applied through a single UDF. There is
no second copy written as SQL that could drift.

---

## Orchestration and monitoring

### Job

Five tasks, sequential. **2 retries** each (1 for assertions), 5 minutes
apart (1 minute for the last two). **Daily at 06:15 America/New_York** - after the city's overnight
refresh, which Phase 0 showed happens in the early hours ET.

The schedule ships **`PAUSED`** so deploying never silently starts
consuming quota. Unpause for the demo, pause it again afterwards.

`max_concurrent_runs: 1` - two concurrent runs would read overlapping
windows and fight over the watermark.

Assertions get only 1 retry on purpose: a failed assertion is a real data
problem, not a transient one, so retrying it repeatedly only hides the
signal.

### `ops.pipeline_run_log` - one row per task per run

`run_id, task_name, status, rows_read, rows_inserted, rows_updated,
rows_skipped, rows_rejected, pages_fetched, started_at, ended_at,
duration_s, error_message`

Written on **success and failure**. `RunLogger` is a context manager that
logs the error then **re-raises**, so the task still goes red and the retry
policy applies - the log never swallows a failure. A failure to write the
log itself is caught and printed, so it can never mask the real exception.

Row accounting is exact and asserted:
`rows_read = inserted + updated + skipped + rejected`.

### `ops.api_page_log` - one row per page attempt

`page_number, offset, rows, status_code, retries, duration_s`

Kept separate from the run log because the grains genuinely differ (one row
per page attempt vs one per task-run). The run log carries the
`pages_fetched` rollup, so the common question needs only one table.

---

## Queries

[`queries.sql`](queries.sql) - five queries against Gold:

1. **Requests by borough** - count, share of total, rank. Null borough kept
   as `UNKNOWN` so percentages total 100%.
2. **Resolution time by agency** - mean, median and p90 via
   `percentile_approx`. **Closed requests only** - including open ones
   would understate every average, since an open request is not a fast one.
3. **Open backlog by borough and agency** - age buckets 0-7, 8-30, 31+ days.
   Open requests only.
4. **Top complaint types** - with day-of-week and hour-of-day profile, using
   `MAX_BY` so the peak label belongs to the largest count.
5. **Top ZIP codes** - each with its single most common complaint type, via
   a `ROW_NUMBER` argmax with a deterministic tie-break.

All five parse as Databricks SQL and reference only columns that exist in
Gold, checked by [`tests/validate_queries.py`](tests/validate_queries.py):

```bash
pip install sqlglot
python tests/validate_queries.py
```

That is a syntax and column-name check, not a results check - run them in
Databricks against real data to verify the output.

### Scheduled answers

The fifth job task, [`notebooks/05_business_queries.py`](notebooks/05_business_queries.py),
reads `queries.sql` at run time and saves each answer as a table, so every
scheduled run refreshes them:

| Query | Report table |
|---|---|
| 1. Requests by borough | `nyc311_gold.rpt_requests_by_borough` |
| 2. Resolution time by agency | `nyc311_gold.rpt_resolution_by_agency` |
| 3. Open backlog | `nyc311_gold.rpt_open_backlog` |
| 4. Top complaint types | `nyc311_gold.rpt_top_complaint_types` |
| 5. Top ZIP codes | `nyc311_gold.rpt_top_zips` |

It runs after the assertions, so reports are only rebuilt from data that
passed every check, and it keeps no second copy of the SQL:
`queries.sql` is the only place the queries live.
[`tests/test_reports.py`](tests/test_reports.py) pins that the file holds
exactly one query per report table.

To read an answer: `SELECT * FROM workspace.nyc311_gold.rpt_top_zips`, or
open the task's output in the job run, which shows all five tables.

---

## Screenshots

From the first successful run on Databricks Free Edition, 2026-12-10.

| | |
|---|---|
| Job task graph | ![Job task graph](docs/screenshots/01_job_task_graph.png) |
| Successful run, all tasks green | ![Successful run](docs/screenshots/02_job_run_success.png) |
| Retry visible: ingest on attempt 2 | ![Retry](docs/screenshots/08_retry_visible.png) |
| Row counts per task (`ops.pipeline_run_log`) | ![Run log](docs/screenshots/07_run_log.png) |
| Quarantine by rule | ![Quarantine](docs/screenshots/05_quarantine_summary.png) |
| Query 1, requests by borough | ![Query results](docs/screenshots/09_query_results.png) |
| Bronze, Silver, Gold and Ops schemas in Unity Catalog | ![Catalog](docs/screenshots/10_catalog_schemas.png) |

The retry is a real one: the first attempt timed out on page 9 of the API
(`IncompleteFetchError`), the watermark did not move, and the automatic
retry completed the load. That failure is what led to the `$order` change
described under [Source](#source).

---

## Testing

```bash
pytest tests/ -q        # 121 tests, ~0.4s, no network, no Spark
```

| File | Covers |
|---|---|
| `tests/test_api_client.py` | Pagination, backoff, `Retry-After`, fatal vs retryable status codes, token-in-header, page logging. `requests` fully mocked, `sleep` injected so tests are instant. |
| `tests/test_quality.py` | Every quality rule, normalisation helpers, record hashing, incremental window maths, `$where` construction, config sanity. |
| `tests/validate_queries.py` | `queries.sql` syntax and column references (needs `sqlglot`). |
| `tests/validate_schema_consistency.py` | Cross-layer static checks - see below. |

No Spark tests - deliberately. Spinning up local Spark to test a `MERGE`
would add minutes to the loop and a heavy dependency, for less assurance
than the in-workspace assertions give. The Spark logic is verified by
`notebooks/04_assertions_summary.py`, which runs against real data on every
job run and fails the job if an invariant breaks.

Because there are no Spark tests, the gap that remains is a mismatch
*between* layers - which would otherwise only surface in the workspace,
minutes into a run. That gap is closed statically:

```bash
python tests/validate_schema_consistency.py
```

It parses the source and verifies that every `config.X` reference exists,
that Silver only reads Bronze columns that were actually created, that the
`silver.requests` DDL exactly matches what `typed_requests` emits (a
mismatch breaks `MERGE ... INSERT *` with an opaque column-count error), and
that Gold only reads real Silver columns.

### Verified end to end before deploying

The whole pipeline was run on real data outside Databricks - Spark 3.4 +
Delta 2.4 in Docker, 6,000 live API records across 3 pages - to avoid
spending Free Edition quota on debugging:

| Pass | Bronze | Silver | Gold | Assertions |
|---|---|---|---|---|
| 1 (initial) | 6,000 read, 6,000 inserted | 5,996 inserted, 4 rejected | 5 tables built | 14/14 pass |
| 2 (replay) | 6,000 read, **0 inserted**, 6,000 skipped | **0 inserted, 0 updated** | identical counts | 14/14 pass |

All five queries in `queries.sql` returned real results. Pass 2 is the
idempotency proof the assignment asks for, and the identical Gold counts
confirm the hash-keyed rebuild is deterministic.

That run earned its keep by catching two bugs that unit tests could not,
both of which would have failed in Databricks:

1. **Every write needed an explicit `.format("delta")`.** Databricks
   defaults `spark.sql.sources.default` to Delta, so `saveAsTable` happened
   to work there; open-source Spark defaults to Parquet and refused to
   append to an existing Delta table. Being explicit is correct in both.
2. **`_parse_ts` could not parse Socrata's `Z`-suffixed system timestamps**
   (`2026-12-09T02:30:48.302Z`). Spark's post-3.0 parser *raises* on these
   rather than returning `NULL`, and `source_updated_at` carries a `Z` on
   every single row - so Silver would have crashed on every run. The Python
   rule already stripped the `Z`; the Spark path did not. Exactly the
   two-engines-drift risk noted below, caught in practice.

Notable tests, because they encode decisions that are easy to get wrong:

- `test_hash_ignores_socrata_system_fields` - the bulk-refresh trap that
  would break idempotency
- `test_fatal_statuses_fail_immediately_without_retrying` - never retry a
  bad token
- `test_missing_closed_date_on_an_open_request_is_valid` - the null that
  must not be an error
- `test_second_run_window_overlaps_the_first_so_nothing_falls_between` -
  no gap between consecutive runs
- `test_nyc_bounding_box_covers_the_real_extremes` - stops someone
  tightening the box and silently dropping a borough

---

## Repository layout

```
README.md                  this file
DATA_QUALITY.md            rules, severities, valid nulls, measured results
PLAN_NYC311.md             the original plan
queries.sql                5 analytical queries
databricks.yml             Asset Bundle - job as code
requirements-dev.txt       local test dependencies
.env.example               token template (.env is gitignored)

src/                       flat modules, no packaging
  config.py                every tunable value, and token resolution
  api_client.py            paginated SODA client with backoff
  bronze.py                raw landing, record hashing, MERGE
  quality.py               quality rules - pure Python, Spark-free
  silver.py                cleaning, typing, quarantine, MERGE
  incremental.py           watermark and window logic
  gold.py                  star schema
  monitoring.py            run log, page log, RunLogger
  reports.py               queries.sql -> scheduled report tables

notebooks/                 thin - import from src/ and call it
  00_setup.py              schemas, tables, token and API checks
  01_bronze_ingest.py      task 1
  02_silver_transform.py   task 2 (advances the watermark, last)
  03_gold_model.py         task 3
  04_assertions_summary.py task 4 - fails the job on bad data
  05_business_queries.py   task 5 - the 5 answers, saved as gold.rpt_*

tests/
  test_api_client.py            mocked API
  test_quality.py               rules, hashing, window maths
  test_reports.py               queries.sql parsing for task 5
  validate_queries.py           SQL desk-check
  validate_schema_consistency.py  cross-layer column checks

jobs/
  nyc311_pipeline_job.json UI/JSON equivalent of databricks.yml

docs/
  source_notes.md          Phase 0 findings, measured
  screenshots/             demo evidence
```

Notebooks are Databricks-source `.py` files - readable in a diff, unlike
`.ipynb`. `src/` is flat with no `pyproject.toml`: Git folders already put
the repo root on `sys.path`, so there is nothing to build or install.

There is no `main.py`. The Databricks Job **is** the orchestrator - adding a
second one in Python would mean two places to look when something fails.

---

## Assumptions

1. **`unique_key` is a genuine primary key.** Verified on 4,500 real records
   across two samples - no duplicates. It is the MERGE key everywhere.
2. **`:updated_at` is monotonic per record.** An edit always moves it
   forward. Phase 0 supports this; it is not formally guaranteed by Socrata.
3. **A 2-day update window is representative** for demonstrating the
   pipeline. It is not a full historical load.
4. **A missing `closed_date` means the request is open**, not that data is
   missing. The `status` field in the sample (800 In Progress, 64 Open)
   supports this.
5. **`closed_date < created_date` is always an error**, never a legitimate
   backdated closure.
6. **Timestamps are America/New_York local time** stored without a zone
   (Socrata floating timestamps). The pipeline treats them as naive and does
   not convert, so `resolution_hours` can be off by an hour across a DST
   boundary.
7. **The NYC bounding box is the right geographic filter.** A coordinate
   outside it is a geocoding error, not a real out-of-city request.
8. **Gold can be fully rebuilt each run.** True at this volume; would not
   hold for a multi-year load.
9. **The city's daily refresh completes before 06:15 ET.** Phase 0 observed
   `max(:updated_at)` at 02:32 ET.

---

## Limitations

Stated plainly rather than hidden.

1. **2-day initial window, not the full dataset.** A Free Edition
   constraint: by update time, 2 days is already ~440,000 rows.
2. **A long gap between runs means a big catch-up.** The next window runs
   from the watermark to now, at roughly 200,000 updated rows per day. Run
   the job the day before a demo (or leave the daily schedule on) so the
   live run only has a day to catch up.
3. **`:updated_at` is coarse.** Bulk-stamped by the publisher, so it cannot
   tell *what* changed, only that the row was touched. The 24-hour overlap
   absorbs the boundary imprecision.
4. **No true CDC.** Bronze keeps an observation history, but there is no
   typed status-change fact, so "how long did this sit in Assigned" is not
   answerable. Deliberately cut as scope.
5. **No late-arriving data handling beyond the overlap window.** An edit to
   a request older than `watermark - 24h` that does not bump `:updated_at`
   would be missed.
6. **Quality rules are a fixed contract.** No anomaly detection or
   distribution drift checks; a novel corruption passes until a rule is
   added.
7. **Gold is a full rebuild.** Simple and idempotent, but O(Silver) every
   run - it would not scale to a multi-year history.
8. **Python UDF for quality rules.** Row-at-a-time, a few seconds at this
   volume. The tradeoff bought one testable copy of the logic instead of two
   that can drift.
9. **Schema drift is logged, not handled.** A new API field is detected and
   warned about, and survives inside `raw_record`, but gets no column until
   someone adds it.
10. **No partitioning or Z-ordering.** Unnecessary at a few hundred thousand
   rows; required at hundreds of millions.
11. **Timestamps are naive.** See assumption 6 - DST can shift a resolution
    time by an hour.
12. **`429` and `Retry-After` handling is unit-tested, not field-verified.**
    Phase 0 reproduced `503` repeatedly but never a `429`, so that path is
    proven by tests rather than claimed as observed.

---

## What I'd change for production

**CI/CD.** GitHub Actions running `pytest` and
`databricks bundle validate` on every PR, then `bundle deploy` to a staging
target on merge. Right now deployment is manual, and nothing stops a broken
notebook reaching the workspace.

**Secrets.** Databricks secret scope backed by a cloud KMS (AWS Secrets
Manager / Azure Key Vault) with rotation, instead of a scope populated by
hand and a Volume-file fallback. The Volume fallback exists only because
Free Edition may not offer scopes, and it is weaker - file ACLs rather than
an audited secret store.

**Alerting.** Failure email is the floor. I would add: a Databricks SQL
alert on rejection rate exceeding its trailing mean by some margin, an alert
on a run log row missing for the day (the job did not run at all - the
failure mode email cannot catch), and freshness monitoring on
`max(created_date)` versus wall clock.

**Schema-drift checks.** Promote `detect_new_fields` from a warning to a
first-class `ops.schema_drift_log` table, with an alert on first sighting.
Right now a new field only shows up in driver logs, which nobody reads.

**True CDC.** A `fact_request_status_history` table at
`(unique_key, status, valid_from, valid_to)` grain, built from the Bronze
observation history that already exists. That unlocks time-in-status
analysis, which the current model cannot answer at all.

**Partitioning and layout.** Partition Bronze by ingest date and Silver by
`created_date` month, with Z-ordering on `unique_key` for MERGE performance,
plus `OPTIMIZE` and `VACUUM` scheduled. At current volume these would only
add small-file overhead, which is why they are absent.

**Quality rules as native expressions.** Keep the Python rules as the
testable specification, but generate Spark SQL expressions from them so
evaluation is vectorised. Avoids the choose-one between testability and
throughput.

**Data contracts and expectations.** Formalise the rules as enforced
expectations (Delta Live Tables or Great Expectations) so violations are
blocked at write time rather than detected afterwards, and publish a
contract the upstream team can see.

**Backfill path.** A parameterised window so a specific date range can be
re-ingested without touching the watermark. Today a backfill means manually
resetting the watermark, which is error-prone.

**Idempotency hardening.** `run_id` is derived from the Databricks job run
id, which is unique in practice. I would make Bronze writes transactionally
idempotent per `(run_id, page_number)` so a task retry mid-write cannot
double-count, rather than relying on the MERGE key alone.

**Cost controls.** Tag the job for cost attribution, and add a row-count
circuit breaker that fails fast if a window returns implausibly many rows
(a `$where` bug) before it burns the quota.

---

## Demo script

1. README diagram and the Job task graph (1 min)
2. Trigger a run; while it runs, walk through pagination, backoff and the
   two MERGE strategies
3. Show Bronze, Silver, `quarantine`, Gold, and `pipeline_run_log`
4. Re-run: Bronze `rows_skipped` for the overlap, Silver `rows_updated`
   for changed requests, and the distinct-key check - no duplicates
5. Open the `rpt_*` tables written by task 5 (queries 1, 3 and 5)
6. State the limits honestly - Free Edition, 2-day update window - and
   pause the schedule
