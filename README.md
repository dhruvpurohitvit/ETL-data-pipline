# NYC 311 Service Requests: an incremental lakehouse pipeline

**Data Engineering take-home assignment for Upperthrust Technologies.**
**Author:** Dhruv Purohit. **Platform:** Databricks Free Edition (PySpark, Delta Lake, Unity Catalog, Jobs).

This pipeline pulls New York City's public 311 service requests from the City's open data API. It cleans and checks every record, models the data as a star schema, answers ten business questions and presents them in a Databricks dashboard. A scheduled Databricks Job runs the whole chain, retries failures and logs row counts for every step of every run.

```
NYC Open Data API  ->  Bronze (raw)  ->  Silver (clean)  ->  Gold (star schema)  ->  10 business answers + dashboard
                         quarantine for bad records    run log, page log, watermark for every run
```

| | |
|---|---|
| **Source** | NYC 311 Service Requests (`erm2-nwe9`), Socrata SODA API, paginated and rate limited |
| **Volume, first run** | 441,875 records read, 441,729 modelled, 5 rejected with a reason |
| **Layers** | Bronze, Silver, Gold (Delta tables), plus an Ops schema for monitoring |
| **Output** | 10 business questions answered in plain English, and a 4-page AI/BI dashboard |
| **Job** | 5 tasks, daily schedule, automatic retries, row counts logged per task |
| **Tests** | 130 unit tests (no network, no Spark), plus 14 data checks run inside every job |
| **Secrets** | None in the repository. The API token lives in Databricks only. |

---

## How to read this document

The document has two parts. Read as much as you need.

| If you want to... | Read |
|---|---|
| Understand what this is and why, with no background needed | [Part 1: The project in plain words](#part-1-the-project-in-plain-words) |
| Run it yourself, click by click | [Part 2: Run it yourself](#part-2-run-it-yourself) |
| See what it produces and how to read the answers | [Part 3: The output](#part-3-the-output) |
| Know what every file does | [Part 4: Every file, explained](#part-4-every-file-explained) |
| Review the engineering: design, trade-offs, guarantees | [Part 5: Technical reference](#part-5-technical-reference) |
| Check the assignment is fully covered | [Assignment checklist](#assignment-checklist) |

---

# Part 1: The project in plain words

## What is NYC 311?

311 is New York City's number for non-emergency problems: a noisy party, a pothole, no heat in an apartment, a blocked driveway, a broken streetlight. Every call, app report or web form becomes a **service request**. The request records what the problem is, where it is, which city agency handles it, when it was opened, and when it was closed.

The City publishes every request as open data, millions of them, updated every day. Anyone can download them through a free web API.

## What does this project do?

It works like a factory line for data:

1. **Collect.** Download the latest requests from the City's API, page by page.
2. **Store the raw copy.** Save exactly what arrived, untouched, so nothing is ever lost.
3. **Clean and check.** Fix data types, treat fake blanks like "N/A" as real blanks, and run 12 quality rules. Records that fail are not deleted: they go to a **quarantine** table with the reason.
4. **Organise for analysis.** Reshape the clean data into a **star schema**: one central table of requests, surrounded by lookup tables for agency, complaint type, location and date.
5. **Verify.** Run 14 automatic checks, such as "no request appears twice". If any check fails, the run is marked failed instead of quietly passing bad data on.
6. **Answer questions.** Run 10 business queries, save each answer as a table and as a plain-English sentence, and show them on a dashboard.

Every day it collects **only what is new or changed** since the last run. That is called **incremental loading**.

## Why this dataset?

- **It is real and messy.** Real data has missing values, impossible dates and badly formatted ZIP codes. A pipeline only proves itself on data like that.
- **It changes every day.** New requests arrive and old ones get closed, so it naturally tests "load only new or changed data, without duplicates".
- **It is big enough to need pagination.** The API returns at most a fixed number of rows per request, so the pipeline must page through results and handle the API's rate limits.
- **It models naturally as a star schema.** A request is an event (the fact), described by who handled it, what it was about, where and when (the dimensions).
- **It answers questions people actually care about.** Which boroughs report the most problems, which agencies are slowest, and where the backlog is.
- **It is free and public.** There are no licences and no personal data beyond what the City already publishes.

## Words you will see

| Word | Meaning |
|---|---|
| **API** | A web address that returns data to a program instead of a web page to a person. |
| **Pagination** | Fetching a big result in pages, such as 10,000 rows at a time, because the API will not send everything at once. |
| **Rate limit** | The API slowing down or refusing requests if you ask too often. The pipeline waits and retries. |
| **Pipeline** | A chain of steps that moves data from a source to a useful shape, automatically. |
| **Bronze / Silver / Gold** | The three storage layers: raw, cleaned, and ready for analysis. This is called a *medallion* design. |
| **Delta table** | The table format Databricks uses. It supports safe updates and keeps a history of changes. |
| **MERGE** | "Insert if new, update if changed, otherwise leave it alone." This is what prevents duplicates. |
| **Watermark** | A bookmark: the point in time up to which data has been loaded. The next run starts from it. |
| **Quarantine** | A table holding records that failed a quality rule, each with the rule name and reason. |
| **Star schema** | One central **fact** table (the events) joined to **dimension** tables (the descriptions). |
| **Grain** | What exactly one row of a table represents, for example "one service request". |
| **Job** | Databricks' scheduler. It runs the steps in order, on a timetable, and retries failures. |

## The journey of one request

Take one real request: *"Noise - Residential, loud music, Brooklyn 11226, handled by NYPD, opened 23:10, closed 01:45."*

1. **Ingest.** The pipeline asks the API for everything updated since its bookmark, 10,000 rows per page. Our request arrives on page 3 and is saved to **Bronze** exactly as received, with a fingerprint (a hash) of its contents.
2. **Clean.** In **Silver**, text dates become real timestamps and "N/A" becomes a proper blank. The 12 rules run. This request passes, so it is stored as one clean row. Had it been closed *before* it was opened, it would have gone to **quarantine** with the reason `closed_before_created`.
3. **Model.** In **Gold**, it becomes one row in `fact_service_requests`, linked to NYPD in `dim_agency`, "Noise - Residential" in `dim_complaint_type`, Brooklyn 11226 in `dim_location` and its date in `dim_date`. Its resolution time, 2.6 hours, is calculated once here.
4. **Verify.** The checks confirm it appears exactly once and that every link points to a real dimension row.
5. **Answer.** It now counts toward "Brooklyn's requests", "NYPD's median resolution time" and "top complaint types".
6. **Tomorrow.** If the request is re-opened and updated, it comes back in tomorrow's window. Bronze records the new version and Silver updates the row in place. It never becomes two rows.

## What can the output be used for?

- **City operations:** spot agencies whose resolution times are slipping, and neighbourhoods whose backlog is ageing.
- **Resource planning:** complaint peaks by day and hour show when to staff up. For example, noise complaints peak late on weekend nights.
- **Public accountability:** a transparent, reproducible record of how quickly the City responds, borough by borough.
- **Dashboards:** the `rpt_*` tables are small and ready to chart in Databricks AI/BI Dashboards, Power BI or Tableau with no extra work.
- **Further analysis and ML:** predict resolution time from complaint type, agency and location, or detect unusual spikes in a ZIP code.

## Where it could go next

Full history back to 2010, a status-history table ("how long did this sit in *Assigned*?"), alerts when rejection rates jump, CI/CD with automated deploys, and a live dashboard. All are described in [Production roadmap](#production-roadmap).

---

# Part 2: Run it yourself

This is the exact path used to build and demo the project, entirely in the browser on Databricks Free Edition. No command line is needed.

### Step 1. Get a free API token

1. Create a free account at [data.cityofnewyork.us](https://data.cityofnewyork.us).
2. Open **[developer settings](https://data.cityofnewyork.us/profile/edit/developer_settings)** and click **Create New App Token**.
3. Copy the token somewhere private. Never paste it into code, chat or GitHub.

Without a token the API throttles hard. During source analysis, repeated anonymous calls returned `503`.

### Step 2. Bring the code into Databricks

1. Log in to [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Go to **Workspace -> Home -> Create -> Git folder**.
3. Paste `https://github.com/dhruvpurohitvit/ETL-data-pipline` and click **Create Git folder**.

### Step 3. Store the token safely

Free Edition has no simple UI for secret scopes, so the token goes in a private Unity Catalog Volume.

1. Open **SQL Editor** and run:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.nyc311_ops;
   CREATE VOLUME IF NOT EXISTS workspace.nyc311_ops.secrets;
   ```
2. Save the token in a text file named exactly `nyc311_app_token`, with **no** `.txt` extension.
3. Go to **Catalog -> workspace -> nyc311_ops -> Volumes -> secrets -> Upload to this volume** and upload the file.
4. Delete the local copy.

If Windows added `.txt` anyway, rename the file inside Databricks from any notebook:
```python
dbutils.fs.mv("/Volumes/workspace/nyc311_ops/secrets/nyc311_app_token.txt",
              "/Volumes/workspace/nyc311_ops/secrets/nyc311_app_token")
```

The code also accepts a secret scope `nyc311/app_token` or an environment variable. See [Secrets](#secrets-and-security).

### Step 4. Run setup once

Open `notebooks/00_setup` in the Git folder, connect to **Serverless** and click **Run all**. It creates the schemas and tables, and then:

- confirms the token is found (printing only its *length*, never the token itself)
- makes one real API call to prove the workspace can reach the internet

It is safe to run any number of times.

### Step 5. Create the Job

Go to **Jobs & Pipelines -> Create -> Job** and name it `nyc311_pipeline`. Add five **Notebook** tasks. For each one, set **Source: Workspace**, pick the notebook from the Git folder, and set **Compute: Serverless**. Each task depends on the one before it.

| # | Task name | Notebook | Depends on | Retries | Retry interval | Timeout |
|---|---|---|---|---|---|---|
| 1 | `ingest_bronze` | `01_bronze_ingest` | - | 2 | 3 min | 60 min |
| 2 | `silver_transform` | `02_silver_transform` | `ingest_bronze` | 2 | 3 min | 30 min |
| 3 | `gold_model` | `03_gold_model` | `silver_transform` | 2 | 3 min | 30 min |
| 4 | `assertions_summary` | `04_assertions_summary` | `gold_model` | 1 | 1 min | 15 min |
| 5 | `business_queries` | `05_business_queries` | `assertions_summary` | 2 | 1 min | 15 min |

Retries and timeouts are set in each task's form. Then, in the job's right-hand panel:

- **Schedules & Triggers -> Add trigger -> Scheduled:** every day at 06:15, time zone `America/New_York`. That is after the City's overnight refresh.
- **Job notifications -> On failure:** your email.
- **Max concurrent runs: 1.** Two runs at once would fight over the watermark.

The same job is defined as code in [`databricks.yml`](databricks.yml) (an Asset Bundle) and [`jobs/nyc311_pipeline_job.json`](jobs/nyc311_pipeline_job.json), for teams that deploy through the Databricks CLI.

### Step 6. Run it

Click **Run now**, then open the run from the **Runs** tab. The boxes turn green from left to right.

| Task | What it does | Typical time |
|---|---|---|
| `ingest_bronze` | Downloads every page from the API into Bronze | Most of the run, depending on the API |
| `silver_transform` | Cleans, checks, quarantines, updates Silver, moves the bookmark | About 1 minute |
| `gold_model` | Rebuilds the star schema | Under 1 minute |
| `assertions_summary` | 14 checks; fails the job if any break | Under 1 minute |
| `business_queries` | 10 answers, saved as tables and sentences | About 1 minute |

### Step 7. Run it again to prove there are no duplicates

Click **Run now** a second time. The second run only fetches what changed since the first, and it re-reads a 24-hour overlap on purpose, to be safe. Then check:

```sql
-- One row per task per run, newest first
SELECT run_id, task_name, rows_read, rows_inserted, rows_updated, rows_skipped, rows_rejected
FROM workspace.nyc311_ops.pipeline_run_log
ORDER BY started_at DESC;

-- Must return two identical numbers: no request is stored twice
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT unique_key) AS distinct_requests
FROM workspace.nyc311_silver.requests;
```

In the second run, Bronze shows `rows_skipped`: rows from the overlap it already had, which are counted but not stored again. Silver shows `rows_updated`: requests that changed, such as ones that were closed, updated in place.

### Step 8. Open the dashboard

In the Git folder, open `dashboards/nyc311_analytics.lvdash.json`. Databricks shows it as a dashboard. Pick the **Serverless Starter Warehouse** when asked. If the file opens as plain text instead, use **Dashboards -> Create -> Import dashboard from file** and upload it. Click **Publish** for a clean, read-only view to present.

### After the demo

Pause the schedule (**Schedules & Triggers -> Pause**) so the job stops using Free Edition quota. To remove everything, delete the job and drop the four `nyc311_*` schemas.

### Keeping Databricks up to date

The Job reads notebooks from the Git folder. After any push to GitHub, open the Git folder, click the branch name (**main**), then click **Pull**. A job built from `databricks.yml` reads GitHub directly and needs no pull.

---

# Part 3: The output

Everything lands in Unity Catalog under **Catalog -> workspace**:

| Schema | What is in it | Use it for |
|---|---|---|
| `nyc311_bronze` | `requests_raw`: every version of every record, exactly as received | Audit and replay |
| `nyc311_silver` | `requests`: clean, one row per request. `quarantine`: every failed check with its reason | Trustworthy detail and data quality review |
| `nyc311_gold` | Star schema, `rpt_*` answer tables and `rpt_business_answers` | Analysis, dashboards and the business answers |
| `nyc311_ops` | `pipeline_run_log`, `api_page_log`, `pipeline_watermarks`, and the `secrets` volume | Monitoring and debugging |

## The ten business answers

The last job task writes **`workspace.nyc311_gold.rpt_business_answers`**: one row per question, containing the question, the Gold tables used, where the full result is, and the answer in a sentence. This is the place to start.

```sql
SELECT question_no, question, gold_tables_used, answer
FROM workspace.nyc311_gold.rpt_business_answers
ORDER BY question_no;
```

The same summary is printed at the end of the `business_queries` task in every job run: click the task's box in the run to see it.

| # | Business question | Gold tables the query reads | Full result table |
|---|---|---|---|
| 1 | Which borough has the most 311 requests? | `fact_service_requests`, `dim_location` | `rpt_requests_by_borough` |
| 2 | Which agencies take the longest to close a request? | `fact_service_requests`, `dim_agency` | `rpt_resolution_by_agency` |
| 3 | Where is the open backlog, and how old is it? | `fact_service_requests`, `dim_location`, `dim_agency` | `rpt_open_backlog` |
| 4 | What are the most common complaints, and when do they peak? | `fact_service_requests`, `dim_complaint_type`, `dim_date` | `rpt_top_complaint_types` |
| 5 | Which ZIP codes file the most requests, and about what? | `fact_service_requests`, `dim_location`, `dim_complaint_type` | `rpt_top_zips` |
| 6 | What share of each agency's requests is resolved within 1 day and within 7 days? | `fact_service_requests`, `dim_agency` | `rpt_agency_sla` |
| 7 | How do people report problems (phone, online, app), and does it differ by borough? | `fact_service_requests`, `dim_location` | `rpt_channel_mix_by_borough` |
| 8 | Which kinds of problem wait longest for a fix? | `fact_service_requests`, `dim_complaint_type` | `rpt_slowest_complaint_types` |
| 9 | For the same complaint, is any borough served much slower than the city average? | `fact_service_requests`, `dim_complaint_type`, `dim_location` | `rpt_borough_equity` |
| 10 | Is the City keeping up: how many requests are opened vs closed each day? | `fact_service_requests`, `dim_date` | `rpt_daily_opened_vs_closed` |

**Why these ten.** Questions 1 to 5 describe demand: where requests come from and what they are about. Questions 6 to 10 are the ones an operations or performance team asks: are we meeting service levels (6), where to invest in channels and call-centre staff (7), which problems to prioritise (8), whether service is fair across boroughs (9), and whether the backlog is growing (10).

**Example, question 1, from the first Databricks run (2026-12-10):**

> Bronx has the most requests: 147,731, 33.44% of the total. Then: Brooklyn 123,346 (27.92%), Manhattan 107,055 (24.24%), Queens 57,066 (12.92%), Staten Island 6,505 (1.47%), Unknown 26 (0.01%).

The six boroughs add up to exactly 441,729, the number of rows in Gold. No request was lost or counted twice.

**How to read these numbers.** The pipeline loads requests *updated* in a time window, not *created* in it. The City's daily refresh re-stamps many older requests, so a window includes old requests that were touched as well as new ones. Read the answers as "requests updated in this window". That is likely why the Bronx leads here, while Brooklyn usually files the most new requests.

## The analytics dashboard

[`dashboards/nyc311_analytics.lvdash.json`](dashboards/nyc311_analytics.lvdash.json) is a Databricks AI/BI dashboard with four pages:

| Page | Shows |
|---|---|
| **Overview** | Six headline numbers (requests, open backlog, % closed, median hours to close, % closed within 7 days, records rejected), the opened-vs-closed trend (Q10), requests by borough (Q1) and the top complaint types (Q4) |
| **Service performance** | Median time to close by agency (Q2), service level within 1 and 7 days (Q6), the slowest problems (Q8), and the same complaint compared across boroughs (Q9) |
| **Demand and backlog** | Open backlog by agency and borough (Q3), top ZIP codes (Q5), and reporting channel by borough (Q7) |
| **Answers and pipeline health** | All 10 questions with their plain-English answers, the run log with row counts for every task of every run, and quarantined records by rule |

The dashboard has no logic of its own. It reads the `rpt_*` tables that job task 5 refreshes, plus the fact, quarantine and run-log tables for the headline numbers, so it always agrees with the scheduled answers.

**To open it:** in the Git folder, open `dashboards/nyc311_analytics.lvdash.json`. Databricks opens `.lvdash.json` files as dashboards. Alternatively, go to **Dashboards -> Create -> Import dashboard from file** and upload the file. Pick the **Serverless Starter Warehouse** when asked, then click **Publish** to share a read-only view.

![Dashboard: requests opened vs closed per day](docs/screenshots/11_dashboard_trend.png)

The JSON is generated by [`dashboards/build_dashboard.py`](dashboards/build_dashboard.py): edit the layout there and re-run it, rather than editing the JSON by hand. Every widget's query was executed against test Gold tables in Spark before committing.

## Monitoring output

| Table | Grain | Answers |
|---|---|---|
| `nyc311_ops.pipeline_run_log` | One row per task per run | Did it succeed? How many rows were read, inserted, updated, skipped and rejected? How long did it take? What was the error? |
| `nyc311_ops.api_page_log` | One row per API page | Which offsets, how many rows, how many retries, how long each page took |
| `nyc311_ops.pipeline_watermarks` | One row per pipeline | Where the next run will start |
| `nyc311_silver.quarantine` | One row per rule broken per record per run | Which records failed, which rule, why, and the original payload |

---

# Part 4: Every file, explained

```
ETL-data-pipline/
|
|-- README.md                  This document
|-- DATA_QUALITY.md            Every quality rule, why it exists, and the real numbers found
|-- PLAN_NYC311.md             The original design plan, written before building
|-- queries.sql                The 10 business queries (the only copy; the job reads this file)
|-- databricks.yml             The Job as code (Databricks Asset Bundle)
|-- requirements-dev.txt       Python packages for running the tests locally
|-- .env.example               Template for a local token file (.env itself is never committed)
|-- .gitignore                 Keeps secrets and build files out of Git
|
|-- src/                       The logic. Plain Python modules the notebooks import.
|   |-- config.py              Every setting in one place: API, page size, windows, tables, thresholds, token lookup
|   |-- api_client.py          Talks to the API: pagination, retries, backoff, rate limits, page logging
|   |-- incremental.py         The bookmark: reads and advances the watermark, computes each run's window
|   |-- bronze.py              Lands raw records, fingerprints each one, MERGEs without duplicates
|   |-- quality.py             The 11 record-level quality rules, in plain Python so they are unit tested
|   |-- silver.py              Cleaning and typing, quarantine, MERGE into the clean table
|   |-- gold.py                Builds the star schema: one fact table and four dimensions
|   |-- monitoring.py          Run log, page log, and RunLogger (logs success or failure for every task)
|   |-- reports.py             Turns queries.sql into report tables and plain-English answers
|
|-- notebooks/                 What Databricks runs. Thin: each one calls into src/.
|   |-- 00_setup.py            One-off: create schemas and tables, check token and API access
|   |-- 01_bronze_ingest.py    Job task 1: API -> Bronze
|   |-- 02_silver_transform.py Job task 2: Bronze -> Silver + quarantine, then advance the watermark
|   |-- 03_gold_model.py       Job task 3: Silver -> Gold star schema
|   |-- 04_assertions_summary.py Job task 4: 14 checks; fails the job if data is wrong
|   |-- 05_business_queries.py Job task 5: the 10 answers, as tables and sentences
|
|-- tests/                     130 automated tests: no internet, no Spark, about 1 second
|   |-- test_api_client.py     Pagination, retries, backoff, fatal vs retryable errors (API mocked)
|   |-- test_quality.py        Every quality rule, hashing, window maths, config sanity
|   |-- test_reports.py        queries.sql parsing and the wording of every answer
|   |-- validate_queries.py    Checks queries.sql is valid Databricks SQL using only real Gold columns
|   |-- validate_schema_consistency.py  Checks each layer only reads columns the previous one creates
|   |-- conftest.py            Shared test setup
|
|-- jobs/
|   |-- nyc311_pipeline_job.json  The same Job in JSON, for the Jobs UI or API
|
|-- dashboards/
|   |-- nyc311_analytics.lvdash.json  The 4-page AI/BI dashboard (open it in Databricks)
|   |-- build_dashboard.py     Generates the dashboard JSON; edit the layout here
|
|-- docs/
    |-- source_notes.md        What was measured about the API before building
    |-- screenshots/           Evidence from real runs (shown below)
```

**Why notebooks are thin.** The logic lives in `src/` as normal Python, so it can be unit tested on a laptop in about a second. Notebooks only wire it to Spark. Testing code that is locked inside notebooks is hard.

**Run order.** `00_setup` runs once. After that, the Job runs `01` -> `02` -> `03` -> `04` -> `05` in that order, every time. Each step only starts if the one before it succeeded.

---

# Part 5: Technical reference

## Architecture

### System view

Four zones, left to right: the **source**, the **compute** that the Databricks Job runs, the **Delta lakehouse** governed by Unity Catalog, and the **consumers**. Ops tables sit underneath and record every run.

```mermaid
flowchart LR
    subgraph SRC["1 - Source"]
        API["NYC Open Data<br/>Socrata SODA API<br/>dataset erm2-nwe9"]
        TOKEN[/"App token<br/>UC Volume or secret scope<br/>never in Git"/]
    end

    subgraph COMPUTE["2 - Compute: Databricks Job on serverless, daily 06:15 NY"]
        direction TB
        T1["Task 1 ingest_bronze<br/>api_client.py<br/>paged, ordered, retried"]
        T2["Task 2 silver_transform<br/>quality.py: 12 rules<br/>silver.py: MERGE"]
        T3["Task 3 gold_model<br/>gold.py: star schema"]
        T4["Task 4 assertions_summary<br/>14 checks, fail fast"]
        T5["Task 5 business_queries<br/>queries.sql: 10 questions"]
        T1 --> T2 --> T3 --> T4 --> T5
    end

    subgraph LAKE["3 - Delta Lakehouse, Unity Catalog: workspace"]
        direction TB
        B[("BRONZE<br/>requests_raw<br/>every observation, raw")]
        S[("SILVER<br/>requests: 1 row per request<br/>quarantine: failed rules")]
        G[("GOLD<br/>fact_service_requests<br/>4 dimensions<br/>rpt_* + rpt_business_answers")]
        B --> S --> G
    end

    subgraph USE["4 - Consumers"]
        DASH["AI/BI dashboard<br/>4 pages, 20 widgets"]
        SQL["SQL Editor<br/>analysts, ad hoc"]
    end

    OPS[("OPS<br/>pipeline_watermarks<br/>pipeline_run_log<br/>api_page_log")]

    TOKEN -.-> T1
    API ==>|"HTTPS JSON<br/>10k rows per page"| T1
    T1 -->|"MERGE insert-only"| B
    T2 -->|"MERGE upsert"| S
    T3 -->|"rebuild"| G
    T5 -->|"CTAS"| G
    G --> DASH
    G --> SQL
    COMPUTE -.->|"counts, status, errors"| OPS
    OPS -.->|"load window"| T1
```

### One run, step by step

The watermark is the heart of the incremental design: it is read first and moved last, so a failed run is simply repeated.

```mermaid
sequenceDiagram
    autonumber
    participant J as Databricks Job
    participant W as ops.pipeline_watermarks
    participant A as SODA API
    participant B as Bronze
    participant S as Silver + quarantine
    participant G as Gold
    J->>W: read last :updated_at
    Note over J: window = watermark - 24h overlap ... now
    loop every page of 10,000 rows
        J->>A: $where :updated_at in window, $order :updated_at,:id
        A-->>J: rows (retry with backoff on 429 / 5xx / timeout)
    end
    J->>B: MERGE on (unique_key, record_hash): overlap rows skipped
    J->>S: 12 quality rules, then MERGE on unique_key
    J->>S: failed rows -> quarantine with reason
    J->>W: advance watermark (only after Bronze and Silver succeed)
    J->>G: rebuild star schema, 14 assertions, 10 report tables
```

### Components and design decisions

| Layer | Holds | Write pattern | Why this way |
|---|---|---|---|
| **Source** | NYC 311 requests since 2010, tens of millions of rows | Read over HTTPS | Public, real, changes every day: a genuine incremental problem |
| **Bronze** | Every API observation, untyped, with ingest metadata | `MERGE` on `(unique_key, record_hash)`, insert-only | Full history and replay. The overlap window cannot create duplicates |
| **Silver** | Clean, typed, current state: one row per request | `MERGE` on `unique_key`; updates only if content changed and the record is newer | Late or out-of-order updates never overwrite newer data |
| **Quarantine** | Every rule a record broke, with severity, reason and the raw payload | Append, idempotent per run | Bad data is visible and auditable, never silently dropped |
| **Gold** | Star schema (1 fact, 4 dimensions) plus `rpt_*` answer tables | Full rebuild from Silver | Simple and always consistent at this size (about 0.5 million rows) |
| **Ops** | Watermark, run log, page log | `MERGE` and append | Exactly-once windows, and an audit of every run and API page |
| **Orchestration** | Five-task Databricks Job | Dependencies, retries, timeouts, daily schedule | A failing task stops everything downstream |
| **Consumers** | AI/BI dashboard and SQL | Read-only from Gold | One source of truth: the dashboard has no logic of its own |

### What the business user sees

The end of the pipeline: the dashboard reads only Gold tables, refreshed by every run.

![Dashboard: requests by borough and top complaint types](docs/screenshots/12_dashboard_borough_complaints.png)

## Source and API

| Property | Value |
|---|---|
| Dataset | [311 Service Requests](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9) (`erm2-nwe9`) |
| Endpoint | `https://data.cityofnewyork.us/resource/erm2-nwe9.json` |
| API | Socrata SODA 2.1, `$select=:*,*` to include system fields |
| Auth | Free app token, sent as the `X-App-Token` header |
| Cursor | `:updated_at`, the Socrata system timestamp of the last write |
| Initial window | `:updated_at` from 4 days ago to 2 days ago (`LOOKBACK_DAYS = 4`, `INITIAL_END_OFFSET_DAYS = 2`) |
| Later windows | From the watermark minus 24 hours to now |
| Paging | `$limit=10000` with `$offset`, ordered by `:updated_at,:id`; hard stop at 200 pages |
| Resilience | 180 s read timeout, 5 retries per page with exponential backoff (capped at 60 s), honours `Retry-After`, retries 429 and 5xx, fails fast on 4xx |

**Why the window is short.** The City's daily refresh re-stamps about 200,000 existing rows a day, so a window by update time is far larger than one by creation time:

| Measured on the live API | Rows |
|---|---|
| Created in the last 30 days (2026-12-09) | 329,811 |
| Created in the last 7 days (2026-12-09) | 67,585 |
| **Updated** in a 2-day window (2026-12-10) | **441,518** |

The first Databricks run used a 5-day update window, passed 80,000 rows and timed out. A 2-day window is still about 45 pages, which is plenty to exercise pagination, and fits the Free Edition quota.

**Why `$order=:updated_at,:id`.** Offset paging is only stable with a total order. Without `$order`, Socrata may skip or repeat rows between pages. Both `unique_key` and `:updated_at,:id` give a total order, but their speed differs enormously on a filtered window:

| `$order` | Measured (2026-12-10, 441k-row window) |
|---|---|
| `unique_key` | 1,000 rows in 90 s; deeper pages timed out |
| `:id` | First page timed out at 180 s |
| **`:updated_at,:id`** | **10,000 rows in 17 s; 22 s at offset 200,000** |

Ordering by the filtered column lets the server walk the matching rows in index order instead of sorting the whole window for every page. The first run, with the old order, spent 25 minutes in ingest. With the new order, pages measured 8 to 24 seconds each (the API's speed varies from minute to minute), so the same 45-page window takes roughly 6 to 18 minutes, and a daily incremental run a few minutes. Larger pages were tested and rejected: 25,000 rows took anywhere from 17 to 71 seconds, with no reliable gain, and a failed big page costs more to retry.

Field-level findings from source analysis (types, `:updated_at` behaviour, throttling) are in [`docs/source_notes.md`](docs/source_notes.md).

## Incremental loading

**The contract:**

1. Read the watermark from `ops.pipeline_watermarks`.
2. Build the window: from the watermark minus `INCREMENTAL_OVERLAP_HOURS` (24) to now.
3. Paginate the API and `MERGE` into Bronze.
4. Process Silver.
5. **Only then** advance the watermark, to the window end passed from task 1.

Step 5 is last on purpose. If steps 3 or 4 fail, the watermark does not move and the next run re-reads the same window. Re-reading is harmless because every write is a `MERGE` on a business key. The API client raises `IncompleteFetchError` if any page fails after all its retries, so a partial fetch can never pass for a complete one. That guarantee was exercised for real: see the retry screenshot below.

**Why MERGE everywhere:**

| Layer | Key | On match |
|---|---|---|
| Bronze | `(unique_key, record_hash)` | Nothing. There is no `WHEN MATCHED` clause, so a record already held in the same state is skipped and counted. |
| Silver | `unique_key` | Update **only if** `record_hash` differs **and** the incoming record is not older |

The Silver guard matters because the 24-hour overlap can legitimately re-read an older observation, and that must not overwrite newer state.

**The `:updated_at` caveat.** The publisher stamps `:updated_at` in bulk: thousands of rows share one timestamp. It records when the publisher touched the row, not when the request changed. That is why **`record_hash` excludes every Socrata system field**. If it included them, each bulk refresh would make every record look changed, and Bronze would grow without bound. This is pinned by `test_hash_ignores_socrata_system_fields`.

Setting `USE_UPDATED_AT_CURSOR = False` switches to a fallback: `created_date` or `closed_date` inside the window. That fallback misses edits that change neither date, which is why it is not the default.

**Proving no duplicates on re-run** (assignment task 2):

1. Bronze `rows_skipped` in the run log: overlap rows already held in this exact state.
2. Silver `rows_updated`: changed requests updated in place.
3. Assertions 1, 2 and 8 fail the job if `unique_key` repeats in Silver or Gold, or if re-MERGEing a run's own Bronze rows would insert anything.
4. `COUNT(*) = COUNT(DISTINCT unique_key)` on `silver.requests`, shown in Part 2, Step 7.

Before deploying, the whole pipeline was replayed on local Spark 3.4 + Delta 2.4 against 6,000 live records. On the second pass Bronze inserted 0 and skipped 6,000, Silver inserted 0 and updated 0, and Gold counts were identical.

## Data model and grains

| Table | Grain: one row per... | Notes |
|---|---|---|
| `bronze.requests_raw` | **distinct observed state** of a request: `(unique_key, record_hash)` | Append-only. An unchanged record adds nothing; a changed one adds a row. |
| `silver.requests` | **service request** (`unique_key`) | Current state, updated in place |
| `silver.quarantine` | **violation per run**: `(run_id, unique_key, rule_name)` | A record breaking two rules appears twice |
| `gold.fact_service_requests` | **service request** (`unique_key`), latest state | Transaction-grain fact; `COUNT(*)` counts requests |
| `gold.dim_agency` | agency code | |
| `gold.dim_complaint_type` | `complaint_type` + `descriptor` | A null descriptor is a real member, not an error |
| `gold.dim_location` | `borough` + `incident_zip` + `community_board` | Includes a ZIP-level centroid |
| `gold.dim_date` | calendar date | Built with `sequence()` over the real Silver range, so there are no gaps |
| `gold.rpt_*` | one row per result line of its query | Refreshed by task 5 |
| `gold.rpt_business_answers` | business question | Question, tables used, answer sentence, run id |

**Fact measures.** `resolution_hours` is populated only for closed requests with `closed_date >= created_date`, so `AVG()` is honest without a `WHERE`. `open_age_days` is populated only for open requests. The two are never both set, which notebook 04 asserts.

**Hash surrogate keys.** Keys are SHA-256 of the business key rather than sequences. This keeps Gold rebuildable with stable keys, lets fact and dimensions compute the same key independently, and makes rebuilds verifiable. Null business-key parts become the literal `UNKNOWN` before hashing, so every fact foreign key resolves and no request is lost to an inner join. That is checked by assertion 3. The cost is 64-character keys; see the roadmap.

## Data quality

Full rules, thresholds, valid nulls and measured results: **[DATA_QUALITY.md](DATA_QUALITY.md)**.

There are 12 rules at three severities: 11 checked on each record in `quality.py`, plus one batch rule in `silver.py` for a key seen twice in one load. 7 reject and 5 warn:

- `critical` / `error`: **rejected**. The record is not in Silver; it is in `quarantine` with the rule, reason, severity and full original payload.
- `warning`: **kept** in Silver with the one bad field nulled, and still logged to `quarantine`.

| First Databricks run (2026-12-10) | Count |
|---|---|
| Records read into Silver | 441,734 |
| Accepted | 441,729 |
| Rejected: `closed_before_created` | 5 |
| Warnings kept with the field nulled: `invalid_zip_format` | 2 |
| Exact duplicate observations absorbed by the Bronze MERGE | 141 |
| Requests with no borough, kept as `UNKNOWN` | 26 |

Row accounting balances exactly (`read = inserted + updated + skipped + rejected`), and assertion 4 enforces it on every run. Open requests with no `closed_date` are correctly **valid**. Treating them as errors would have deleted the whole backlog and made question 3 meaningless.

The rules exist once, in plain Python ([`src/quality.py`](src/quality.py)), applied through a single UDF. There is no second SQL copy that could drift.

## Orchestration and monitoring

**Job:** five sequential tasks on serverless compute.

| Setting | Value | Why |
|---|---|---|
| Schedule | Daily 06:15 `America/New_York` | After the City's overnight refresh (observed `max(:updated_at)` at 02:32 ET) |
| Retries | 2 per task, 3 min apart (1 min for the last two); 1 for assertions. Serverless auto-optimization off, so these are the only retries | API errors are usually transient; a failed assertion is a real data problem, so repeating it only hides the signal |
| Timeouts | 60 / 30 / 30 / 15 / 15 min | Fail rather than burn quota on a stuck API |
| Concurrency | 1 run at a time | Concurrent runs would read overlapping windows and race on the watermark |
| Notifications | Email on failure | |
| Ships as | `PAUSED` in `databricks.yml` | Deploying never silently starts consuming quota |

**`ops.pipeline_run_log`**, one row per task per run, holds: `run_id, task_name, status, rows_read, rows_inserted, rows_updated, rows_skipped, rows_rejected, pages_fetched, started_at, ended_at, duration_s, error_message`.

It is written on **success and failure**. `RunLogger` is a context manager that logs the error and then re-raises it, so the task still goes red and the retry policy still applies. A failure to write the log itself is caught, so it can never mask the real exception.

**`ops.api_page_log`**, one row per page, holds `page_number, offset, rows, status_code, retries, duration_s`. It is kept separate from the run log because the grain differs; the run log carries a `pages_fetched` rollup.

## Queries

[`queries.sql`](queries.sql) holds the ten queries. It is the **only** copy: task 5 reads the file at run time.

1. **Requests by borough:** count, share and rank. Null borough is kept as `UNKNOWN` so the shares total 100%.
2. **Resolution time by agency:** mean, median and p90 (`percentile_approx`). **Closed requests only**, because open ones would understate every average. Agencies with fewer than 10 closed requests are excluded as noise.
3. **Open backlog by borough and agency:** age buckets of 0-7, 8-30 and 31+ days. Open requests only.
4. **Top complaint types:** peak day and hour via `MAX_BY`, so the label belongs to the largest count, plus the weekday/weekend split.
5. **Top ZIP codes**, each with its most common complaint: a `ROW_NUMBER` argmax with a deterministic tie-break.
6. **Service level by agency:** the share closed within 24 hours and within 168 hours, `COUNT_IF` over closed requests. At least 50 closed requests are required, and the list is ordered worst first.
7. **Reporting channel by borough:** phone, online, mobile and other shares of `open_data_channel_type`. NULL and unexpected values fall into "other", so the shares always total 100%.
8. **Slowest complaint types:** median and p90 days to close, plus how many are still open. At least 50 closed requests are required.
9. **Service equity:** for the 5 complaint types with the most closed requests, each borough's median against the citywide median for the **same** type, as a ratio. Comparing like with like avoids blaming a borough for having harder problems.
10. **Opened vs closed per day:** the last 14 days of data, driven from `dim_date` so a day with no activity shows as zero rather than a gap. Opened counts by `created_date_key`, closed by `closed_date_key`.

Every result states its grain in a comment. [`tests/validate_queries.py`](tests/validate_queries.py) confirms all ten parse as Databricks SQL and reference only real Gold columns. [`tests/test_reports.py`](tests/test_reports.py) confirms the file holds exactly one query per report and pins the wording of each answer. All ten queries, and every dashboard widget, were also executed in local Spark 3.5 against test Gold tables before committing.

## Secrets and security

- **Nothing secret is in Git**, in any commit. `.env` is gitignored, and `.env.example` holds a placeholder.
- The token is resolved at run time, first match wins: the `NYC311_APP_TOKEN` environment variable (local), then the Databricks secret scope `nyc311/app_token`, then the Unity Catalog Volume file `/Volumes/workspace/nyc311_ops/secrets/nyc311_app_token`.
- The token is sent as a header, never in a URL, and is **never printed, logged or written to a table**. Setup prints only its length. A missing token raises `TokenNotFoundError`, whose message names the three locations and contains no token.
- Fatal API statuses (401/403) fail immediately rather than retrying, so a bad token cannot hammer the API.

## Testing

```bash
pip install -r requirements-dev.txt
pytest tests/ -q                            # 130 tests, about 1 second, no network, no Spark
python tests/validate_queries.py            # SQL syntax and column check (needs sqlglot)
python tests/validate_schema_consistency.py # cross-layer column check
```

| File | Covers |
|---|---|
| `test_api_client.py` | Pagination, backoff, `Retry-After`, fatal vs retryable codes, token in header, page logging. The API is mocked and sleep is injected, so tests are instant. |
| `test_quality.py` | Every quality rule, normalisation, hashing, window maths, `$where` construction, config sanity |
| `test_reports.py` | `queries.sql` parsing, Gold-table detection, answer wording, Decimal handling |
| `validate_queries.py` | Each query parses as Databricks SQL and uses only real Gold columns |
| `validate_schema_consistency.py` | Silver reads only columns Bronze creates, the Silver DDL matches what the transform emits, and Gold reads only real Silver columns |

There are deliberately **no Spark unit tests**. The Spark logic is verified by notebook 04 against real data on every run. The cross-layer gap that unit tests cannot see is closed statically by `validate_schema_consistency.py`.

A pre-deployment run on local Spark + Delta caught two bugs unit tests could not:

1. An implicit table format that only worked because Databricks defaults to Delta.
2. Socrata's `Z`-suffixed timestamps, which Spark's parser rejects. Silver would have failed on every row.

Both were fixed before the first Databricks run.

## Screenshots

From real runs on Databricks Free Edition, 2026-12-10.

| | |
|---|---|
| Job task graph | ![Job task graph](docs/screenshots/01_job_task_graph.png) |
| Second run: all five tasks green in 7 min 07 s | ![Successful run](docs/screenshots/02_job_run_success.png) |
| Second run is incremental: row counts per task | ![Rerun run log](docs/screenshots/04_rerun_run_log.png) |
| Retry in action: ingest on attempt 2 | ![Retry](docs/screenshots/08_retry_visible.png) |
| Row counts per task (`ops.pipeline_run_log`) | ![Run log](docs/screenshots/07_run_log.png) |
| Quarantine by rule | ![Quarantine](docs/screenshots/05_quarantine_summary.png) |
| Question 1, requests by borough | ![Query results](docs/screenshots/09_query_results.png) |
| Bronze, Silver, Gold and Ops schemas in Unity Catalog | ![Catalog](docs/screenshots/10_catalog_schemas.png) |
| Dashboard: Q10, opened vs closed per day | ![Dashboard trend](docs/screenshots/11_dashboard_trend.png) |
| Dashboard: Q1 by borough and Q4 top complaints | ![Dashboard bars](docs/screenshots/12_dashboard_borough_complaints.png) |

**The second run proves the incremental design.** Its numbers reconcile exactly:

| Task | Read | Inserted | Skipped | Rejected | Meaning |
|---|---|---|---|---|---|
| ingest_bronze | 138,273 | 121,252 | 17,021 | 0 | The 24-hour overlap re-read 17,021 observations already in Bronze. The `(unique_key, record_hash)` MERGE ignored them. |
| silver_transform | 121,252 | 120,527 | 454 | 271 | 454 requests were already held in the same or a newer state. 271 failed a rejecting rule (critical or error) and went to quarantine. |
| gold_model | 562,256 | 562,256 | 0 | 0 | 441,729 from run 1 + 120,527 new = 562,256. |
| business_queries | 10 | 155 | 0 | 0 | 10 report tables (155 rows) plus `rpt_business_answers`. |

After the second run, Silver holds 562,256 rows and 562,256 distinct `unique_key` values: no duplicates. Silver `rows_updated` is 0 because an update needs changed content *and* a newer `:updated_at`. Socrata bulk re-stamps change the timestamp but not the content, so the record hash absorbs them. Runtime fell from 27 min 51 s (run 1, first full load, before the `$order` fix) to 7 min 07 s.

The retry is real. The first attempt timed out on page 9 (`IncompleteFetchError`), the watermark did not move, and the automatic retry completed the load. That failure led to the `$order` change described under [Source and API](#source-and-api).

## Assumptions

1. **`unique_key` is a genuine primary key.** It was verified on 4,500 real records with no duplicates, and assertions re-check it on every run.
2. **`:updated_at` moves forward on every edit.** Source analysis supports this; Socrata does not formally guarantee it. The 24-hour overlap absorbs boundary imprecision.
3. **A 2-day update window is representative** for demonstrating the pipeline. It is not a historical backfill.
4. **A missing `closed_date` means the request is open**, not that data is missing. The `status` field supports this.
5. **`closed_date < created_date` is always an error.** The observed cases were seconds apart, which looks like clock skew between City systems.
6. **Timestamps are New York local time without a zone** (Socrata floating timestamps). They are not converted, so a resolution time spanning a DST change can be off by an hour.
7. **The NYC bounding box is the right geographic filter.** A coordinate outside it is a geocoding error.
8. **Gold can be fully rebuilt each run.** This holds at this volume, but would not for a multi-year load.
9. **The City's daily refresh completes before 06:15 ET.**

## Limitations

1. **2-day initial window, not the full dataset.** This is a Free Edition constraint: by update time, 2 days is already about 440,000 rows.
2. **A long gap between runs means a big catch-up**, at about 200,000 updated rows per day. Keep the daily schedule on before a demo so the live run only has a day to catch up.
3. **`:updated_at` is coarse.** Bulk stamps show that a row was touched, not what changed.
4. **No status history.** Bronze keeps every observed version, but there is no typed status-change fact, so "time in *Assigned*" is not answerable yet.
5. **No late-data handling beyond the overlap.** An edit older than `watermark - 24h` that does not bump `:updated_at` would be missed.
6. **The quality rules are a fixed contract.** There is no anomaly or drift detection.
7. **Gold is a full rebuild.** This is simple and idempotent, but costs O(Silver) per run.
8. **The quality rules run as a Python UDF.** This takes seconds at this volume, and buys one testable copy of the logic instead of two.
9. **Schema drift is detected and logged, not modelled.** New fields survive in `raw_record`.
10. **No partitioning or Z-ordering.** It is unnecessary at this volume and required at hundreds of millions of rows.
11. **`429` handling is unit-tested, not field-verified.** Source analysis reproduced `503`s but never a `429`.
12. **Recover a failed Silver task with Repair run, not a fresh run.** Silver reads the Bronze rows tagged with the current `run_id`. Retries and *Repair run* reuse that `run_id`, so they are safe. If Silver exhausts its retries and a *new* run starts first, the new Bronze MERGE skips the observations the failed run already stored, so Silver never sees them. Recovery: run `02_silver_transform` with the failed `run_id` in its widget. Production fix: have Silver process every Bronze `run_id` that has no successful Silver entry in `pipeline_run_log`.

## Production roadmap

- **CI/CD:** GitHub Actions running `pytest` and `databricks bundle validate` on every PR, then `bundle deploy` to staging on merge.
- **Secrets:** a secret scope backed by a cloud KMS with rotation, replacing the Volume fallback, which exists only because Free Edition lacks a scope UI.
- **Alerting:** a SQL alert when the rejection rate exceeds its trailing mean, an alert when a day has no run-log row (the job did not run, which failure email cannot catch), and freshness monitoring on `max(created_date)`.
- **Status history:** `fact_request_status_history` at `(unique_key, status, valid_from, valid_to)` grain, built from the Bronze observation history that already exists.
- **Layout:** partition Bronze by ingest date and Silver by month, Z-order on `unique_key`, and schedule `OPTIMIZE` and `VACUUM`.
- **Vectorised quality:** generate Spark SQL expressions from the Python rules, keeping the rules as the tested specification.
- **Data contracts:** enforce expectations at write time (Delta Live Tables or Great Expectations) and publish the contract upstream.
- **Backfill:** a parameterised window to re-ingest a date range without touching the watermark.
- **Throughput:** fetch pages in parallel (offsets are known after a `count(*)`), within the API's rate limit, to cut ingest time several-fold.
- **Cost controls:** job tags for cost attribution, and a row-count circuit breaker that fails fast if a window is implausibly large.

## Assignment checklist

| Requirement | Where it is met |
|---|---|
| Source -> ingestion -> raw -> cleaned -> modelled -> SQL analysis | Tasks 1 to 5; [Architecture](#architecture) |
| Medallion structure | `nyc311_bronze`, `nyc311_silver`, `nyc311_gold` |
| Platform: Databricks Free Edition, PySpark, Delta Lake | Everything runs on serverless; all tables are Delta |
| 1. Ingestion with pagination and rate limits | [`src/api_client.py`](src/api_client.py); [Source and API](#source-and-api) |
| 2. Incremental, no duplicates on re-run | Watermark + MERGE; [Incremental loading](#incremental-loading); Part 2, Step 7 |
| 3. Nulls, duplicates, types, invalid values; rejects stored with a reason | [`src/quality.py`](src/quality.py), `silver.quarantine`, [DATA_QUALITY.md](DATA_QUALITY.md) |
| 4. Star schema with the grain of each table explained | [Data model and grains](#data-model-and-grains) |
| 5. Scheduling, retries / failure handling, row counts every run | [Orchestration and monitoring](#orchestration-and-monitoring), `ops.pipeline_run_log` |
| Pipeline code | `src/`, `notebooks/`, `databricks.yml`, `jobs/` |
| README with architecture, source, setup, assumptions | This document |
| DATA_QUALITY.md | [DATA_QUALITY.md](DATA_QUALITY.md) |
| queries.sql with 5 queries | [queries.sql](queries.sql) holds 10; answers in `rpt_business_answers` |
| SQL analysis / dashboard | [The analytics dashboard](#the-analytics-dashboard), `dashboards/` |
| Screenshots of successful runs | [Screenshots](#screenshots), `docs/screenshots/` |
| No secrets committed | [Secrets and security](#secrets-and-security) |

## Demo script

1. Walk through this README's diagram and the Job task graph (1 minute).
2. Click **Run now**. While it runs, explain pagination, backoff, the watermark and the two MERGE strategies.
3. Show Bronze, Silver, `quarantine`, Gold and `pipeline_run_log`.
4. Show the re-run evidence: Bronze `rows_skipped`, Silver `rows_updated`, and the distinct-key check.
5. Open the dashboard: the Overview page, then the Answers page.
6. State the limits plainly (Free Edition, 2-day update window), then pause the schedule.
