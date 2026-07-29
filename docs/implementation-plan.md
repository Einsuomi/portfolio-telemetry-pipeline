# Implementation plan

**Written:** 2026-07-29. Sequenced work for `docs/design.md` §9.

`design.md` is the *what and why*. This is the *order*, and the current position. If the
two disagree, `design.md` wins on design questions and this file is stale — fix it.

Read `design.md` first. Every decision below is already argued there; this file does not
re-argue any of them.

---

## Current position

**Done and deployed:**

- Catalog `portfolio_website` (created by SQL — the UC REST API refuses `CREATE CATALOG`
  against Free Edition Default Storage).
- Bundle: schemas `landing`/`metadata`/`bronze`/`silver`/`gold`, volume `landing.raw`,
  secret scope `portfolio-telemetry`. `prevent_destroy` on `landing`, `metadata`, `raw`.
- Secret *values* set by hand (4 keys). Never in the repo.
- `metadata.extract_watermark`, `metadata.deletion_requests`, `metadata.owner_traffic`
  created by `bundle run bootstrap`. All three empty — an empty watermark table means
  "no position, full load", which is the intended cold-start state.
- Jobs `bootstrap` and `daily` exist. `daily` has one task and **no schedule**.

**Written but never run:** `src/extract_supabase.py` (events only).

**Not started:** everything from bronze onward.

## Verified, so don't re-test

| Fact | When |
|---|---|
| Serverless egress reaches Supabase and Upstash (no account verification needed) | 2026-07-28 |
| `CREATE CATALOG` works in SQL, fails via the UC REST API on Default Storage | 2026-07-28 |
| Managed volumes are writable from serverless | 2026-07-28 |
| One pipeline can publish to multiple schemas (default publishing mode, fully-qualified dataset names) | 2026-07-29 |
| `rescuedDataColumn` is supported for Parquet as well as JSON — format choice is not constrained by it | 2026-07-29 |

---

## Phase 0 — verify partition-column behaviour

**Why first:** if a Hive partition column absent from an explicit schema lands in
`_rescued_data`, silver's `no_rescued_fields` expectation goes red on every row, and the
bronze design changes. Cheap to check, expensive to discover later.

`src/pipeline/explorations/partition_check.py`, throwaway:

1. Hand-write three tiny NDJSON files into a **scratch** volume path (not
   `raw/events/`). No Supabase call, no real data.
2. Read with an explicit schema + `cloudFiles.rescuedDataColumn`, and answer:
   - does `extract_dt` populate from the path when declared in the schema and named in
     `cloudFiles.partitionColumns`?
   - does a path column *absent* from the schema get ignored, or rescued?
3. Clean up the scratch path.

The docs say Auto Loader "does not consider partition columns for schema evolution",
which implies ignored — but it is not stated outright, and this is the project's rule:
verify in a notebook rather than design around an assumption.

**Independent of every other phase.** Nothing is committed unless the answer changes the
bronze design.

## Phase 1 — harden and run the extract (§9 step 3)

All in `src/extract_supabase.py`, ~20 lines. Still events-only, still `select=*`.

1. **Paging** — loop until an empty page; drop `if len(page) < page_size: break`.
   Rationale in `design.md` §4.
2. **Atomic landing** — write to a staging directory at the volume root, then
   `dbutils.fs.mv` into `raw/events/extract_dt=…/`. Never write directly into a path Auto
   Loader reads. Rationale in §3.
3. **Rename** `dt` → `extract_dt`. Do this before anything lands: the zone is immutable,
   so renaming afterwards leaves an orphan partition.
4. **`dbutils.jobs.taskValues.set("landed_rows", n)`** alongside the existing
   `notebook.exit` value. A condition task reads task values, not the exit value — this
   is the input the phase-2 gate will need.
5. Optional, low priority: 3-attempt retry with backoff on 5xx/timeout. Free Supabase
   projects pause on inactivity.

**The verification is the deliverable, not the diff:**

- `bundle deploy` → `bundle run daily`. The first run has no watermark, so this is a
  **full backfill of all `events` history**, not a 40-row smoke test.
- Confirm the file exists under `extract_dt=YYYY-MM-DD/` and the watermark advanced.
- **Run again immediately.** Expect 0 rows and an untouched watermark. This is the
  idempotency test and it is the one that actually proves §4.

*Commit: harden extract — full paging, atomic landing, extract_dt partition*

## Phase 2 — bronze (§9 step 4)

| File | Contents |
|---|---|
| `src/pipeline/utilities/schemas.py` | Explicit DDL string mirroring contract §3, one constant per source. The `pipeline/README.md` already reserves this spot. |
| `src/pipeline/transformations/bronze_events.py` | Streaming table: Auto Loader JSON, explicit schema, `rescuedDataColumn`, `cloudFiles.partitionColumns=extract_dt`, plus `_metadata.file_path`, `_metadata.file_modification_time`, `_ingest_ts` |
| `resources/pipeline.yml` | New bundle resource — serverless, **triggered** (`continuous: false`), `root_path: ../src/pipeline`, libraries glob `transformations/**`, catalog `${var.catalog}` |
| `resources/daily.job.yml` | Add the pipeline task with `depends_on: extract_supabase` |

Do **not** set `cloudFiles.schemaEvolutionMode`. With an explicit schema the default is
`none`, which is what §6 wants; `addNewColumns` is not permitted at all.

**Rescue test** — land a deliberately malformed file, confirm the bad field goes to
`_rescued_data` while the rest of the row survives. Use a **scratch path and a throwaway
table**. Reasons in §9 step 4.

Consider adding the condition task here (`landed_rows > 0` gating the pipeline task) —
Free Edition's scarce resource is serverless compute budget, and a pipeline update with
no new files still pays a cold start. Skip it if it complicates the first working
version; the task value already exists either way.

*Commit: bronze events streaming table + pipeline resource*

## Phase 3 — silver (§9 step 5)

`src/pipeline/transformations/silver_events.py`:

- typed casts from the bronze strings
- `env = 'prod'` filter
- `is_owner` from a join to `metadata.owner_traffic` (see **Manual steps** below)
- `path` parsed into `content_type` + `content_slug`
- `channel` resolved by the four ordered rules in contract §5 — **`src` wins over
  `referrer`**, and that precedence is load-bearing, not a tie-break
- anti-join on `metadata.deletion_requests`
- AUTO CDC, `keys=["id"]`, `sequence_by="id"`, SCD type 1
- expectations: `no_rescued_fields` fail-hard; `event_type` and `env` enums;
  `scroll_pct` between 0 and 100

`src/pipeline/transformations/silver_page_views.py` — the dwell rollup, a materialized
view. `MAX(dwell_seconds)`, `MAX(scroll_pct)`, furthest `section` per `view_id`, joined
onto that view's `page_view` row. `MAX` and not `SUM`: the client accumulator re-sends a
cumulative total on each flush, so summing beacons triples the real number.

*Two commits, one per dataset.*

## Phase 4+ — sketch only

- **Gold (§9 step 6).** Plan after real silver data exists. Sessionization gaps and bot
  thresholds are tuned against actual rows; planning them blind is guessing.
- **Chat and KV (§9 step 7).** Blocked on the two contract defects in `design.md` §7 —
  the chat tables are undocumented in contract §3, and contract §5 asks for transcript
  content in gold. Fix those in the site repo first. `chat_messages` needs an explicit
  column projection, not `select=*`.
- **Dashboard (§9 step 8).**

---

## Manual steps Tong owns

Not automatable, and two of them gate later phases.

1. **Seed `metadata.owner_traffic`** — before phase 3 is testable. Open the site from a
   known network, read back the newest row's `ip_hash`, insert one row with a note naming
   the device or network. Repeat per network (home wifi, phone, office) and again
   whenever the ISP rotates the IP. Because the join is in silver, a new row re-tags all
   history on the next refresh. **Never committed** — `CLAUDE.md` rule 3.
2. **Fix the two contract defects in the site repo** — before phase 5.
3. **Add the daily schedule** — after step 7, once all three tasks exist. Deliberately
   manual until then.

## Working rules for the implementing session

- Notebooks commit in Databricks **source format** (`.py`), never `.ipynb` — a committed
  notebook with outputs is the easiest way to leak real telemetry (`CLAUDE.md` rule 2).
- No query results, sample rows or `_rescued_data` payloads in any commit or doc.
- Tong runs `git add` and `git commit`. Feature branch → PR, never push `main`.
- If something here turns out to be wrong, say so and update the doc — it is the best
  thinking as of 2026-07-29, not law.
