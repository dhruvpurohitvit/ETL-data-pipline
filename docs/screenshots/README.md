# Screenshots

Evidence for the demo, from Databricks Free Edition. Shown inline in the
main [README](../../README.md#screenshots).

| File | Shows | Status |
|---|---|---|
| `01_job_task_graph.png` | The task graph in Workflows | Done |
| `02_job_run_success.png` | Second run, all five tasks green, 7 min 07 s | Done |
| `03_api_page_log.png` | Multiple pages with offsets and retries | To capture |
| `04_rerun_run_log.png` | Second run row counts: Bronze skipped 17,021 overlap rows | Done |
| `04b_rerun_no_duplicates.png` | Silver 562,256 rows = 562,256 distinct keys | To add |
| `05_quarantine_summary.png` | Quarantined records by rule | Done |
| `06_business_answers.png` | `rpt_business_answers`: each question, its Gold tables and its answer | To add |
| `07_run_log.png` | `ops.pipeline_run_log` row counts per task | Done |
| `08_retry_visible.png` | Ingest on attempt 2 after a real timeout | Done |
| `09_query_results.png` | Query 1, requests by borough | Done |
| `10_catalog_schemas.png` | Bronze, Silver, Gold and Ops schemas in Unity Catalog | Done |
| `11_dashboard_trend.png` | Dashboard Overview: Q10 opened vs closed per day | Done |
| `12_dashboard_borough_complaints.png` | Dashboard Overview: Q1 borough and Q4 complaint bars | Done |

**Before capturing: make sure no token is visible** - not in a notebook
cell, not in a URL, not in an environment variable panel. Notebook
`00_setup.py` only ever prints the token's length, never its value.
