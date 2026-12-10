# Data quality

How the pipeline decides whether a 311 record is usable, what it does with
the ones that are not, and the real numbers from the live dataset.

The guiding rule: **nothing is discarded silently.** Every record that fails
a check lands in `nyc311_silver.quarantine` with a named rule, a
human-readable reason, a severity, and the full original payload.

---

## 1. Severity model

Three levels. Deliberately **no weighted quality score** - a score tells you
a row is "0.4 bad" without telling you what to do about it. A severity tells
you whether the row is in Silver or not.

| Severity | Meaning | Lands in Silver? | In quarantine? |
|---|---|---|---|
| `critical` | The record cannot be identified or placed in time. | **No** | Yes |
| `error` | Identifiable, but a core business field is unusable and would corrupt the fact table. | **No** | Yes |
| `warning` | One secondary field is bad. The record is still useful. | **Yes**, with that single field nulled | Yes |

So `quarantine` holds **every** violation, and the `is_rejected` column
(true when severity is `critical` or `error`) tells you whether the record
actually made it into `silver.requests`.

Why warnings are quarantined too: a request with a broken ZIP is still
perfectly good for "which agency is slowest". Throwing the whole row away to
protect one field would lose more information than it saves. But the bad ZIP
still needs to be visible to someone, so it is logged rather than quietly
nulled.

---

## 2. The rules

Defined once, in plain Python, in [`src/quality.py`](src/quality.py). Unit
tested without Spark in [`tests/test_quality.py`](tests/test_quality.py).

### Rejecting rules

| Rule | Severity | Fires when | Why it rejects |
|---|---|---|---|
| `missing_unique_key` | `critical` | `unique_key` null or blank | Without it the record cannot be identified, de-duplicated or MERGEd. It is the business key for every layer. |
| `missing_created_date` | `critical` | `created_date` null or blank | Cannot be placed in time, so no date dimension, no age, no trend. |
| `unparseable_created_date` | `critical` | Present but matches no known timestamp format | Same consequence as missing, but a different cause - reported separately so a format change in the source is visible rather than looking like missing data. |
| `unparseable_closed_date` | `error` | `closed_date` present but will not parse | Resolution time would be silently wrong. |
| `closed_before_created` | `error` | `closed_date < created_date` | Produces negative resolution time, which poisons every average. |
| `missing_agency` | `error` | `agency` null or blank | Cannot join to `dim_agency`; the fact would be an orphan. |
| `missing_complaint_type` | `error` | `complaint_type` null or blank | Cannot join to `dim_complaint_type`. |

### Warning rules - row kept, field nulled

| Rule | Severity | Fires when | Action |
|---|---|---|---|
| `coordinates_out_of_range` | `warning` | Coordinates present but non-numeric, or outside valid earth coordinates | Both coordinates nulled |
| `coordinates_null_island` | `warning` | Latitude **and** longitude both exactly `0` | Both nulled |
| `coordinates_outside_nyc` | `warning` | Valid on earth, but outside the NYC bounding box | Both nulled |
| `invalid_zip_format` | `warning` | ZIP present but not 5 digits within 10001-11697 | ZIP nulled |
| `duplicate_unique_key_in_batch` | `warning` | Same `unique_key` seen more than once in one batch | Newest observation kept, the superseded ones logged |

`coordinates_null_island` exists separately because `(0, 0)` **is** a valid
earth coordinate, so the range rule cannot catch it - but it is the classic
"the geocoder returned nothing" sentinel, and "outside the NYC bounding box"
would under-describe it. The unit test for this was written after the rules
caught the distinction.

### Thresholds, and where they come from

| Threshold | Value | Source |
|---|---|---|
| NYC latitude | 40.47 - 40.92 | Extent of the five boroughs (Rockaway tip to north Bronx), padded |
| NYC longitude | -74.27 - -73.68 | Staten Island west to east Queens, padded |
| Valid ZIP | 5 digits, 10001 - 11697 | NYC ZIP range |
| Null placeholders | `""`, `n/a`, `na`, `none`, `null`, `unspecified`, `unknown`, `-` | Observed in the live data |

All in [`src/config.py`](src/config.py) - one place to change them.

**Why the placeholder list matters:** the source uses `Unspecified`, `N/A`
and `""` interchangeably to mean "no value". Treated as text, `Unspecified`
becomes a member of `dim_agency` and `dim_location` and shows up in reports
as if it were a real borough. They are normalised to proper `NULL`.

---

## 3. Which nulls are valid

This is the part most easily got wrong: **a null is not automatically an
error.** Rejecting these would throw away correct data and badly distort
every metric.

| Field | Null is valid when | Why |
|---|---|---|
| `closed_date` | The request is still open | **The single most important case.** About a quarter of requests in any recent window are open. Rejecting them would delete the entire backlog - and backlog is one of the five required queries. |
| `latitude` / `longitude` | No geocode available | Many requests are reported against an intersection, a park or a borough rather than a point address. |
| `incident_zip` | Not address-based | Same reason. |
| `descriptor` | Complaint type needs no sub-type | Some types have no descriptor at all. `dim_complaint_type` handles null descriptor as a real member. |
| `borough` / `community_board` | Location not resolved to a boundary | Kept as `UNKNOWN` in `dim_location` so no fact is orphaned and percentages still total 100%. |
| `resolution_hours` | The request is open | Measure is populated **only** for validly closed requests, so `AVG(resolution_hours)` is honest without any `WHERE` clause. Asserted in notebook 04. |
| `open_age_days` | The request is closed | Mirror image of the above. The two measures are never both populated, so they cannot be summed by mistake. |
| `due_date` | Agency sets no SLA | Many agencies do not. |

---

## 4. Real measured results

### First full run on Databricks (2026-12-10)

The authoritative numbers, read from `ops.pipeline_run_log` and
`silver.quarantine` after the first successful job run on Databricks Free
Edition. Window: everything **updated** between 2026-12-06 and 2026-12-08.

| Stage | Read | Written | Notes |
|---|---|---|---|
| Bronze | 441,875 | 441,734 inserted | **141 duplicate observations skipped**: rows the API returned twice in identical state. The `(unique_key, record_hash)` MERGE absorbed them. |
| Silver | 441,734 | 441,729 inserted | **5 rejected** to quarantine |
| Gold | 441,729 | 441,729 facts | Every Silver row became exactly one fact |
| Assertions | 14 checks | 14 passed | |

Row accounting balanced exactly: `441,734 = 441,729 inserted + 0 updated +
0 skipped + 5 rejected`.

| Rule | Severity | Records | Outcome |
|---|---|---|---|
| `closed_before_created` | `error` | 5 | Rejected, kept in quarantine with reason |
| `invalid_zip_format` | `warning` | 2 | Kept in Silver with the ZIP nulled |

So quarantine holds 7 violations but only 5 rejections - the two bad ZIPs
are warnings. 26 requests (0.01%) have no borough and appear as `UNKNOWN`
in query 1 rather than being dropped.

The same pattern as the pre-flight sample below, at 70 times the volume:
critical rules never fired, coordinates were all inside NYC, and the only
rejections were closures stamped before creation.

### Pre-flight sample (2026-12-09)

Measured **2026-12-09** by running the **actual pipeline** end to end -
Bronze MERGE, the quality UDF, Silver MERGE, Gold rebuild and all
assertions - over **6,000 real records** fetched from the live API
(`created_date >= 2026-12-02`, 3 pages).

> Scope of this measurement: a real pipeline run on real data, executed on
> local Spark 3.4 + Delta 2.4 rather than in Databricks. The numbers below
> are read out of `pipeline_run_log` and `quarantine` exactly as they will
> be in the workspace, but they cover a 6,000-record slice. The first
> Databricks run above supersedes them. The dataset changes daily.

### Outcome

| Outcome | Records | Share |
|---|---|---|
| Accepted into Silver | 5,996 | 99.93% |
| Rejected to quarantine | 4 | 0.07% |
| **Total read** | **6,000** | 100% |

Row accounting balanced exactly - `rows_read 6000 = inserted 5996 +
updated 0 + skipped 0 + rejected 4` - which assertion 4 enforces.

### Violations by rule

| Rule | Severity | Count | Share |
|---|---|---|---|
| `closed_before_created` | `error` | 4 | 0.07% |

No other rule fired on this run. That is a genuine finding, not a gap:

- **Zero false positives.** Every coordinate fell inside the NYC bounding
  box (lat 40.50663-40.91027, lon -74.24912--73.70340) and every present
  ZIP passed the format and range check. The thresholds are not rejecting
  good data.
- **Critical rules did not fire** because this dataset's publisher does
  populate `unique_key`, `created_date`, `agency` and `complaint_type`
  reliably. The rules remain as a contract - if that ever changes, the
  pipeline quarantines rather than corrupting Gold.
- A separate 1,500-record sample of **2020** records (ordered by
  `unique_key`) produced **zero** violations of any kind, consistent with
  older records being fully processed and settled.

### The real rejections, in detail

All four were `closed_before_created` - and by margins of **seconds**, e.g.:

```
closed_date 2026-12-02T21:11:00 precedes created_date 2026-12-02T21:11:03
```

Almost certainly clock skew between two city systems rather than a genuine
time-travelling complaint. They are still rejected, because admitting them
would put a negative `resolution_hours` into the fact table and drag down
the average for that agency. The raw payload is in `quarantine`, so the
decision is reversible if the business wants a tolerance window instead.

### Valid nulls in the same run

Evidence that the "valid nulls" table above is not theoretical. Counts are from the 3,000-record subset profiled before the run (proportions hold across the full 6,000):

| Field | Null count | Share | Status |
|---|---|---|---|
| `closed_date` (open requests) | 806 | 26.9% | **Valid** - the backlog |
| `latitude` / `longitude` | 41 | 1.4% | **Valid** - no geocode |
| `incident_zip` | 12 | 0.4% | **Valid** - not address-based |
| `borough` | 2 | 0.07% | **Valid** - becomes `UNKNOWN` |
| `descriptor` | 0 | 0% | - |

Request status in that subset, confirming the backlog is real:

| Status | Count |
|---|---|
| Closed | 2,129 |
| In Progress | 800 |
| Open | 64 |
| Assigned | 7 |

Had `closed_date` been treated as a required field, **871 open requests
(29%) would have been destroyed** and query 3 (open backlog) would return
nothing.

---

## 5. Integrity checks enforced in the pipeline

`notebooks/04_assertions_summary.py` runs after Gold and **fails the job**
if any check fails. All checks run before anything raises, so one run
reports every problem rather than just the first.

| # | Assertion | Protects against |
|---|---|---|
| 1 | No duplicate `unique_key` in `silver.requests` | Broken MERGE grain |
| 2 | No duplicate `unique_key` in `fact_service_requests` | Double-counted measures |
| 3 | Every fact FK resolves to its dimension | Orphan facts vanishing from inner joins |
| 4 | `rows_read = inserted + updated + skipped + rejected` | Rows disappearing unaccounted for |
| 5 | Every quarantine row has a rule name and reason | A rejection nobody can explain |
| 6 | No null `unique_key` / `created_date` in Silver | Critical rules having been bypassed |
| 7 | No negative `resolution_hours`; populated only when closed | Corrupted averages |
| 8 | Re-MERGE of a run's Bronze rows inserts 0 | Non-idempotent ingest |

`closed_date_key` is explicitly allowed to be null (open requests), so check
3 only requires non-null keys to resolve.

---

## 6. Reading the quarantine table

Per-run summary - the authoritative version of section 4:

```sql
SELECT rule_name,
       severity,
       is_rejected,
       COUNT(*)                   AS violations,
       COUNT(DISTINCT unique_key) AS distinct_requests
FROM workspace.nyc311_silver.quarantine
WHERE run_id = '<run_id>'
GROUP BY rule_name, severity, is_rejected
ORDER BY violations DESC;
```

Investigate one rejected record end to end - `raw_record` is the untouched
API payload, so any rejection can be explained or replayed:

```sql
SELECT unique_key, rule_name, severity, reason, raw_record
FROM workspace.nyc311_silver.quarantine
WHERE is_rejected AND run_id = '<run_id>'
LIMIT 5;
```

Rejection rate over time - a spike usually means the source changed, not
that the rules broke:

```sql
SELECT run_id,
       rows_read,
       rows_rejected,
       ROUND(100.0 * rows_rejected / NULLIF(rows_read, 0), 3) AS pct_rejected
FROM workspace.nyc311_ops.pipeline_run_log
WHERE task_name = 'silver_transform'
ORDER BY started_at DESC;
```

`quarantine` is keyed by `run_id` and rewritten per run, so re-running a run
replaces its rows instead of appending duplicates.

---

## 7. Known limitations

Stated plainly rather than hidden.

1. **The rules are a contract, not a discovery tool.** They catch the failure
   modes we looked for. A new kind of corruption would pass until someone
   adds a rule. There is no anomaly detection or distribution drift check.
2. **Rejected records are not automatically reprocessed.** They sit in
   quarantine until a human looks. There is no repair-and-replay path.
3. **`closed_before_created` has zero tolerance.** A 3-second clock skew is
   rejected exactly like a 3-year error. A small tolerance would be more
   forgiving, and is a one-line change in `src/quality.py` - but it should
   be a business decision, not a silent default.
4. **Warnings null the field, they do not repair it.** An out-of-NYC
   coordinate could in principle be re-geocoded from `incident_address`. We
   do not attempt that.
5. **Quality is measured per run, not per dataset.** The rates above describe
   the records in a window, not the whole 311 history.
6. **The duplicate rule only sees one batch.** It catches a `unique_key`
   arriving twice in the same window. Cross-run change detection is handled
   separately, by `record_hash` in Bronze.
7. **Section 4 is a 6,000-row slice, not the full window.** It comes from a
   real end-to-end pipeline run, but on local Spark over 3 pages rather than
   the full 7-day window in Databricks. Absolute counts will be larger
   there; the tables in section 6 are always the source of truth.
