# Source notes - Phase 0 discovery

Everything here was **measured against the live API**, not assumed. Probes
run on **2026-12-09** with `curl`. Where a number would drift (row counts,
dataset freshness) the date is stated so the figure can be re-checked.

Re-run these probes before a demo; the dataset changes daily.

---

## Dataset

| Property | Value |
|---|---|
| Name | 311 Service Requests from 2010 to Present |
| Dataset id | `erm2-nwe9` |
| Endpoint | `https://data.cityofnewyork.us/resource/erm2-nwe9.json` |
| API | Socrata SODA 2.1 |
| Auth | `X-App-Token` header |

---

## 1. Reachability and auth

Anonymous requests **do** succeed, but are throttled aggressively. During
these probes several consecutive anonymous calls returned:

```json
{"message":"Service unavailable","errorCode":"service-unavailable","data":{}}
```

**Conclusion:** an app token is required for a reliable multi-page load. This
is exactly why the API client retries `503` with backoff - the failure mode
was observed, not imagined.

Token is sent as a header, never a query parameter, so it cannot leak into a
server access log or a screenshot of a URL.

> Reachability **from the Databricks workspace** must be confirmed by running
> `notebooks/00_setup.py`, which makes one small request. Free Edition
> restricts outbound internet, so this cannot be verified from a laptop.

---

## 2. Real field names and types

**Every value in the JSON response is a string** - including `latitude`,
`longitude` and all timestamps. Nothing is pre-typed. Hence Bronze stores
everything as `STRING` and all casting happens in Silver.

Timestamp format observed: `2026-12-07T17:10:25.000` - ISO 8601, no
timezone offset (Socrata "floating timestamp"). Socrata system fields use a
`Z` suffix: `2026-12-09T02:32:44.950Z`.

A full record observed in the load window had **43 business fields**. The
43 we map are listed in `src/bronze.SOURCE_FIELDS`.

### Nested and volatile fields - deliberately not promoted to columns

| Field | Why |
|---|---|
| `location` | GeoJSON object, e.g. `{"type":"Point","coordinates":[-73.97,40.68]}`. Fully derivable from `latitude`/`longitude`. |
| `:@computed_region_*` | Publisher-side spatial joins. Four were present (`f5dn_yrer`, `yeji_bk3q`, `sbqj_enih`, `92fq_4b7q`); the names change without notice, so mapping them invites schema drift. |

Both are still preserved verbatim inside Bronze's `raw_record`, so nothing
is lost and they can be promoted later without re-ingesting.

### Schema-drift check

`bronze.detect_new_fields()` runs on every ingest and logs any field the API
returns that has no column. Verified over a 3,000-record sample from the load
window: **no unmapped fields**.

---

## 3. `:updated_at` - verified usable as the incremental cursor

This was the key open question, and it has a nuanced answer.

**Selectable** - `$select=:*,*` returns the system fields:

```
:id, :created_at, :updated_at, :version
```

**Filterable** - this returns HTTP 200:

```
$where=:updated_at > '2026-12-01T00:00:00'
```

So `USE_UPDATED_AT_CURSOR = True` in `src/config.py`.

### Two real caveats, both handled

**a) `:updated_at` is a bulk-refresh stamp, not a per-record edit time.**
Thousands of rows share one identical timestamp:

```
:updated_at = 2025-12-26T17:24:52.461Z   (many rows)
:updated_at = 2026-12-01T02:33:14.091Z   (many rows)
```

It reflects when the publisher's pipeline last touched the row, not when a
citizen's request actually changed. It is still a sound cursor - an edit
always bumps it - but it is coarse, so a window boundary can land in the
middle of one bulk batch. `INCREMENTAL_OVERLAP_HOURS = 24` absorbs that.

**This directly determined the Bronze hash design.** Because the publisher
re-stamps `:updated_at` even when content is unchanged, `record_hash`
**excludes** all Socrata system fields. Including them would make every
record look changed on every run, Bronze would grow without bound, and
"a re-run inserts 0 rows" would never hold. Covered by
`test_hash_ignores_socrata_system_fields`.

**b) Aggregates over `:updated_at` are too expensive to serve.**
This consistently returns `service-unavailable`:

```
$select=count(*)&$where=:updated_at > '2026-12-07T00:00:00'
```

The column is not indexed for aggregation. So the client never asks for a
total count - it pages until it gets a short page, which is the only stop
condition that does not depend on an expensive query.

---

## 4. Row counts - why the window is 7 days

Measured with `$select=count(*)`:

| Window | Rows | Verdict |
|---|---|---|
| `created_date >= now - 30d` | **329,811** | Too heavy for Free Edition - ~33 pages, and the plan's own rule says shrink if a load exceeds ~10 min |
| `created_date >= now - 7d` | **67,585** | **Chosen.** ~7 pages at `PAGE_SIZE=10000` - proves real pagination, stays inside quota |

`LOOKBACK_DAYS = 7` in `src/config.py`. It is a single constant; raise it if
you have quota to spare.

A count over a 14-day window returned `service-unavailable` on each attempt,
which is itself evidence that this dataset's aggregates are unreliable under
load.

---

## 5. Dataset freshness

| Metric | Value (2026-12-09) |
|---|---|
| `max(created_date)` | `2026-12-08T02:06:32.000` |
| `max(:updated_at)` | `2026-12-09T02:32:44.950Z` |

Requests appear roughly a day after creation, and the publisher refreshes
daily in the early hours ET. The job is therefore scheduled at **06:15
America/New_York**, after that refresh.

This lag is also why `INITIAL_END_OFFSET_DAYS = 2` works as a demo aid: the
first load deliberately stops 2 days short of now, so the second run has
genuinely new requests to insert and requests that closed in between to
update.

---

## 6. Rate limiting and throttling - observed

| Behaviour | Observed |
|---|---|
| `503 service-unavailable` | **Yes, repeatedly**, on anonymous requests and on expensive aggregates |
| `429 Too Many Requests` | Not triggered during these probes |
| `Retry-After` header | Not seen on a 200 response; no `X-RateLimit-*` headers returned |
| Truncated JSON on 200 | Not observed, but handled - Socrata is documented to do this under load |

Since `429` and `Retry-After` were not reproduced live, that path is covered
by unit tests instead (`test_honours_retry_after_header`,
`test_retry_after_is_capped`, `test_retries_on_429_then_succeeds`) rather
than claimed as field-verified.

**Client behaviour:** retries `429` and `5xx` with exponential backoff
(2s, 4s, 8s, 16s, 32s, capped at 60s), honours `Retry-After` when present,
and stops immediately on `400/401/403/404` - retrying a bad token or a
malformed `$where` only burns quota.

---

## 7. Pagination

| Property | Value |
|---|---|
| Default page | 1,000 rows |
| Max `$limit` | 50,000 (Socrata cap) |
| Our `PAGE_SIZE` | 10,000 |
| `$order` | `unique_key` |

`$order` is **mandatory**, not cosmetic. Socrata `$offset` paging without a
stable sort can return rows in a different order per page, silently skipping
and duplicating records. Enforced by `test_order_is_always_sent_so_offset_paging_is_stable`.

Stop condition: a page shorter than `PAGE_SIZE`. When the result set is an
exact multiple of the page size, one extra request returns an empty page -
that is correct and expected (`test_exact_multiple_of_page_size_needs_a_final_empty_page`).

---

## 8. Data quality in the real load window

Rules in `src/quality.py` were run over **3,000 real records** from the load
window (`created_date >= 2026-12-02`). Findings are in
[`../DATA_QUALITY.md`](../DATA_QUALITY.md). Headline: 2 of 3,000 rejected
(0.07%), both `closed_before_created`.

Threshold sanity-check against the same sample - confirms the rules are
neither over- nor under-firing:

| Check | Observed in data | Configured bound | Verdict |
|---|---|---|---|
| Latitude | 40.50663 .. 40.91027 | 40.47 .. 40.92 | Inside, ~0.01 margin at the Bronx tip |
| Longitude | -74.24912 .. -73.70340 | -74.27 .. -73.68 | Inside |
| ZIP | 10001 .. 11694 | 10001 .. 11697 | Inside |
| Coords outside NYC box | 0 | - | No false positives |
| ZIPs failing the rule | 0 | - | No false positives |

---

## 9. Workspace facts to confirm before the demo

These need the workspace and cannot be checked from a laptop. Run
`notebooks/00_setup.py`, which prints each one:

- [ ] `SELECT current_catalog()` matches `config.CATALOG` (default `workspace`)
- [ ] Outbound HTTPS to `data.cityofnewyork.us` works from serverless compute
- [ ] Token resolves - via secret scope `nyc311/app_token`, or the Volume fallback
- [ ] Jobs / Workflows available, and whether the Databricks CLI can deploy the bundle

### Free Edition limits that shaped the design

| Limit | Consequence |
|---|---|
| Serverless only | No `job_clusters` block in `databricks.yml` |
| Max 5 concurrent job tasks | 4 sequential tasks - within the limit |
| Daily compute quota | 7-day window, not 30; Gold rebuilt rather than re-ingested |
| Restricted outbound internet | Must be verified in-workspace, step above |
