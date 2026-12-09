# PLAN.md: NYC 311 Pipeline (Upperthrust Data Engineering Take-Home)

## 1. Goal

A working, live-demoable pipeline on **Databricks Free Edition** (PySpark, Delta Lake, SQL), written in VS Code, stored on GitHub.

```
NYC 311 SODA API (paginated) -> Bronze -> Silver (clean + quarantine + MERGE) -> Gold (star schema) -> 5 SQL queries
                  Databricks Job: daily schedule, retries, ops.pipeline_run_log
```

Assignment requires: (1) ingestion with pagination and rate limits, (2) incremental load with no duplicates on re-run, (3) cleaning and data quality with rejected records and reasons, (4) fact/dimension tables with grain explained, (5) schedule, retries, row counts logged per run.
Deliverables in repo root: code, `README.md` (architecture diagram, source, setup, assumptions), `DATA_QUALITY.md`, `queries.sql` (5 queries), screenshots, **no secrets**.
Scoring: live demo 25%, ingestion and incremental 15%, data quality 15%, modelling and SQL 15%, orchestration 10%, code and security 10%, docs 10%. **A reliable run beats a big scope.**
Submit: GitHub link to careers@upperthrust.com by Thursday (confirm exact time).

## 2. Rules

- **Secrets:** the Socrata app token is required (requests fail without it). Never commit it, print it, paste it into notebooks or screenshots. Load order: Databricks secret (`dbutils.secrets.get`) if Free Edition supports it; else a private file in a workspace Volume read at runtime; local dev uses env var `NYC311_APP_TOKEN`. Commit `.env.example` only. Send it as header `X-App-Token`.
- **Simple and explainable.** Every line must be explainable in a live walkthrough. Plain PySpark and SQL, comments on the *why*, flat modules.
- **Idempotent everything.** Safe to run twice.
- **Free Edition limits:** serverless only, one 2X-Small SQL warehouse, max 5 concurrent job tasks, restricted outbound internet, a daily quota that disables compute when exceeded. Keep the data window small. Do not burn quota on repeated full loads.
- **Do not overbuild.** Cut list in Section 8 is binding.
- **Honest docs.** Do not document anything unimplemented. State limitations.

## 3. Source

- Endpoint: `https://data.cityofnewyork.us/resource/erm2-nwe9.json` (311 Service Requests 2020 to Present). Real pagination with `$limit`, `$offset`, `$order`. Default page is 1000 rows, Socrata caps `$limit` at 50,000.
- Window: **last 30 days**, configurable (`LOOKBACK_DAYS`). Check the real count in Phase 0 and shrink to 14 days if the load exceeds about 10 minutes.
- Page size: 10,000 (configurable). Order by `unique_key` for stable paging.
- **Phase 0 must verify** (do not assume): reachability from Databricks with the token, real field names and types, whether `:updated_at` can be selected and filtered (`$select=:*,*`, `$where=:updated_at > '...'`), observed 429s or throttling, rows per window.

## 4. Design

**Schemas:** `bronze`, `silver`, `gold`, `ops` (verify catalog with `SELECT current_catalog()`).

**API client (`src/api_client.py`):** `requests.Session`, timeout, header token, `$limit/$offset/$order` loop until a short or empty page. Retry with exponential backoff on 429/5xx/timeouts, honour `Retry-After`, stop immediately on 400/401/403/404. A run is **incomplete** if any page fails after retries. Never advance the watermark then. Log every page (offset, rows, status, retries, duration).

**Bronze** `bronze.requests_raw` (keep all source fields; extra columns `run_id, ingested_at, page_number, record_hash`):
- Written with MERGE on `(unique_key, record_hash)`: unchanged record seen again = skipped, changed record = new observation row. A re-run adds 0 rows. Bronze keeps change history of observations.

**Silver:**
- `silver.requests` (current state, one row per `unique_key`): standardised names, parsed timestamps, trimmed text (empty to null), ZIP as string, lat/long as double.
- `silver.quarantine`: `unique_key, rule_name, reason, severity, raw_record (json), run_id, rejected_at`.
- MERGE on `unique_key`: not matched = insert, matched and `record_hash` differs (and incoming is not older) = update, same hash = skip. Count inserted, updated, skipped, rejected.
- Rules (keep this list, no weighted score): missing `unique_key` or `created_date` (critical); unparseable dates; `closed_date` before `created_date`; latitude or longitude outside valid range or outside a documented NYC bounding box; invalid ZIP format; missing agency or complaint type; duplicate `unique_key` within a batch (keep latest, log the rest). A missing `closed_date` on an open request is **valid**, not rejected. Document which nulls are acceptable.

**Incremental:** table `ops.pipeline_watermarks` (`pipeline_name, watermark, last_run_id, updated_at`). Run = read watermark, subtract overlap (`INCREMENTAL_OVERLAP_HOURS`, default 24), query records changed since then, paginate, write Bronze, process Silver, **only then** advance the watermark. If `:updated_at` works use it. If not, fallback: `created_date >= start OR closed_date >= start`, and document that other later edits may be missed.
Demo trick for new rows: `INITIAL_END_OFFSET_DAYS` makes the first load end 2 days ago, so the next run genuinely inserts new requests and updates ones that closed meanwhile.

**Gold** (rebuilt from Silver with `CREATE OR REPLACE`, idempotent; grains go in the README):

| Table | Grain (one row per...) |
|---|---|
| fact_service_requests | service request (`unique_key`), latest state; measures: `resolution_hours` (valid closed only), `is_closed`, `open_age_days` |
| dim_agency | agency code |
| dim_complaint_type | complaint_type + descriptor |
| dim_location | borough + incident_zip (+ community board) |
| dim_date | calendar date |

Hash-based keys are fine. Explain the choice.

**Ops:** `ops.pipeline_run_log` (`run_id, task_name, status, rows_read, rows_inserted, rows_updated, rows_skipped, rows_rejected, pages_fetched, started_at, ended_at, duration_s, error_message`), written for success **and** failure (try/except, log, re-raise). Per-page API details can live in the same table or a small `ops.api_page_log`. Pick one and document it.

**Job:** tasks `ingest_bronze -> silver_transform -> gold_model -> assertions_summary`; 2 retries per task with an interval; **daily schedule**; failure email; pause the schedule after the demo. Job is the orchestrator, notebooks stay thin and call `src/`. No `main.py`. Define as code (Asset Bundle) if CLI works on Free Edition, otherwise create in the UI and export JSON to `jobs/`.

**Assertions task** (fails the Job on failure): no duplicate `unique_key` in Silver and Gold, every fact FK resolves, `accepted + rejected = read`, quarantine rows all have a reason, Bronze re-run produced 0 inserts.

## 5. Repo structure

```
README.md            # diagram, source, setup, grains, assumptions, "what I'd change for production"
DATA_QUALITY.md      # real counts: issues found and how handled
queries.sql          # 5 queries
PLAN.md  .gitignore  .env.example
src/    config.py api_client.py bronze.py silver.py quality.py incremental.py gold.py monitoring.py
notebooks/  00_setup.py 01_bronze_ingest.py 02_silver_transform.py 03_gold_model.py 04_assertions_summary.py
jobs/    tests/ (few pytest, mocked API)    docs/ (source_notes.md, screenshots/)
```
Notebooks are Databricks-source `.py` files. Flat `src/` modules (no packaging) so Git-folder imports work.

## 6. Workflow: VS Code to Databricks

Write in VS Code, push to GitHub, Databricks **Git folder** pulls, run in Databricks. Pure-Python logic (API client with mocked responses, cleaning helpers) is tested locally with pytest. No local Spark. Optional unverified: Databricks CLI plus token for syncing, check in Phase 0, never commit it.

## 7. Phases (stop after each)

**P0 Discovery:** token handling in this workspace, API reachability, real schema, `:updated_at` test, row count for the window, rate-limit behaviour, catalog and Jobs availability. Write `docs/source_notes.md`.
**P1 Skeleton:** repo, `.gitignore` first, `config.py`, `monitoring.py`, `00_setup.py`, Git folder linked.
**P2 Bronze:** `api_client.py` (+ few tests), `bronze.py`, ingest notebook. Prove multi-page load and that a re-run adds 0 rows.
**P3 Silver:** `silver.py`, `quality.py`, `incremental.py`. Prove insert, update, skip counts and quarantine reasons.
**P4 Gold and SQL:** `gold.py`, `queries.sql` with 5 queries, each verified:
1. Requests by borough (count, % of total, rank)
2. Resolution time by agency (average, median via `percentile_approx`, valid closed only)
3. Open backlog by borough and agency with age buckets (0-7, 8-30, 31+ days)
4. Top complaint types, with volume by day of week and hour
5. Top ZIP codes with their most common complaint type
**P5 Orchestration:** assertions notebook, Job with retries, daily schedule, failure email. One clean run, one deliberate failure-and-retry visible in the run log.
**P6 Docs:** README (Mermaid diagram, grains, assumptions, limitations, "What I'd change for production": CI/CD, alerting, secrets management, schema-drift checks, true CDC, partitioning), `DATA_QUALITY.md` from real counts, screenshots (no token visible).
**Stretch, in cut order:** status-change history table, queries 6 to 10, marts, schema-drift logging, longer window.
**Final:** clean run, second run showing 0 inserts and 0 updates, submit, pause schedule.

## 8. Cut list (do NOT build unless stretch time remains)

12-month load, weighted quality score, status-history fact, marts, 10 separate docs, integration tests needing Spark, `pyproject.toml` packaging, separate `task_runs` and `quality_results` tables.

## 9. Definition of done

- [ ] Job runs end to end from a clean state, no errors
- [ ] Load shows more than one API page, page log present
- [ ] Re-run: 0 inserted, 0 updated, no duplicate keys
- [ ] A later run inserts genuinely new requests and updates changed ones
- [ ] Quarantine has real rows with reasons, matching `DATA_QUALITY.md`
- [ ] Grains documented, no double counting
- [ ] Run log has row counts for every task of every run
- [ ] 5 tested queries in `queries.sql`
- [ ] No secrets (`git grep -iE "token|secret|password"` clean), screenshots hide the token
- [ ] User can explain every file aloud

## 10. Demo script

1. README diagram and Job task graph (1 min). 2. Trigger a run, explain pagination, backoff and MERGE while it runs. 3. Show Bronze, Silver, quarantine, Gold, run log. 4. Re-run and show 0 changes, then a later-window run showing inserts and updates. 5. Run 2 to 3 queries. 6. State limits honestly (free tier, 30-day window), pause the schedule.
