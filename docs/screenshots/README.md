# Screenshots

Evidence for the demo. Capture these after a clean run.

| File | Shows |
|---|---|
| `01_job_task_graph.png` | The four-task DAG in Workflows |
| `02_job_run_success.png` | A green end-to-end run with durations |
| `03_api_page_log.png` | Multiple pages with offsets and retries |
| `04_bronze_rerun_zero.png` | Second run: 0 inserted, 0 updated |
| `05_quarantine_rows.png` | Real quarantined records with reasons |
| `06_gold_star_schema.png` | Fact joined to all four dimensions |
| `07_run_log.png` | `ops.pipeline_run_log` row counts per task |
| `08_retry_visible.png` | A deliberate failure and its retry |
| `09_query_results.png` | Output of 2-3 queries from `queries.sql` |

**Before capturing: make sure no token is visible** - not in a notebook
cell, not in a URL, not in an environment variable panel. Notebook
`00_setup.py` only ever prints the token's length, never its value.
