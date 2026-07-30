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
- Jobs `bootstrap` and `daily` exist. `daily` has two tasks — `extract_supabase`, then the
  pipeline update — and **no schedule**.
- Pipeline `medallion` exists: serverless, triggered, `root_path: ../src/pipeline`,
  publishing by fully-qualified name.

- Phase 0 run and answered — Auto Loader partition-column behaviour verified, bronze
  design unchanged. See below and `design.md` §6.
- Phase 1 run — all three Supabase sources landed, full history, watermarks advanced, and
  a second run confirmed idempotency (`new_rows = 0`, watermarks untouched). The legacy
  `dt=` partitions were retired at the same time by resetting the watermark and
  full-reloading rather than by file surgery.
- Phase 2 run — bronze exists for all three sources and has ingested every landed file.
  **0 rescued rows**, and the rescue behaviour itself is verified. See `design.md` §6.

- Phase 3 done 2026-07-29 — silver exists for all three sources plus the dwell rollup, and
  the numbers reconcile end to end (phase 3). Two defects found by re-reading the code after
  the first green run are fixed: `channel` was a false `direct` on every dwell row, and every
  AUTO CDC flow needed an `extract_ts` tie-break. The pipeline now publishes its event log to
  `metadata.pipeline_events`, without which the expectations are unreadable.

- Phases 4 and 5 done 2026-07-30 — the KV extract plus all five gold tables, deployed and
  run. Every cross-check reconciles (phase 5). One bug was found by the run and fixed:
  `optout_estimate` was 0 on every day instead of NULL, because Spark's `greatest` **skips**
  NULLs rather than propagating them.
- The KV path landed **0 rows, correctly** — the Upstash keyspace has no live keys. Do not
  debug this; see phase 4.

**Not started:** the dashboard (§9 step 9), and the daily schedule.

## Verified, so don't re-test

| Fact | When |
|---|---|
| Serverless egress reaches Supabase and Upstash (no account verification needed) | 2026-07-28 |
| `CREATE CATALOG` works in SQL, fails via the UC REST API on Default Storage | 2026-07-28 |
| Managed volumes are writable from serverless | 2026-07-28 |
| One pipeline can publish to multiple schemas (default publishing mode, fully-qualified dataset names) | 2026-07-29 |
| `rescuedDataColumn` is supported for Parquet as well as JSON — format choice is not constrained by it | 2026-07-29 |
| A path column declared in the schema *and* in `cloudFiles.partitionColumns` populates from the directory name; nothing is rescued | 2026-07-29 |
| A path column **absent** from an explicit schema is ignored — not rescued, and not surfaced. Silent, not loud | 2026-07-29 |
| Postgres `timestamptz` (microseconds, `+00:00`) parses into a declared `TIMESTAMP` column — 0 rescued rows over all landed history | 2026-07-29 |
| `_rescued_data` catches an `INT`→string flip, a `BOOLEAN`→string flip *and* an added column, per field, preserving the rest of the row | 2026-07-29 |
| A pipeline `libraries` glob fails the update on **any** non-`.py`/`.sql` file it matches — a `.gitkeep` is enough (`UNSUPPORTED_LIBRARY_FILE_TYPE`) | 2026-07-29 |
| Bundle resource keys must be unique **across** resource types under the direct engine, not just within one | 2026-07-29 |
| AUTO CDC needs no `edition` setting — CDC requires *serverless* or Pro/Advanced-with-classic, and `medallion` is serverless. `create_auto_cdc_flow` ran with `edition` unset | 2026-07-29 |
| AUTO CDC does **not** error when two source rows share a key *and* a sequence value. The first silver update ran over bronze data already containing the 50-`id` overlap | 2026-07-29 |
| One pipeline dataset can *read* another by fully-qualified name and it resolves as a DAG edge, not as an external table — `silver.page_views` planned only after `silver.events` completed | 2026-07-29 |
| `dp.create_streaming_table` + `create_auto_cdc_flow` accept a fully-qualified target, so AUTO CDC works with the multi-schema layout | 2026-07-29 |
| `@dp.expect_or_fail` on a `@dp.temporary_view` is accepted, and expectation metrics *are* reported for a temp view. **Not** proven to fire — there were 0 rescued rows, so nothing exercised the failure path | 2026-07-29 |
| Expectations are evaluated on a dataset's input rows **before** `expect_or_drop` filters the write — `known_env` counted all 2024 rows while `production_traffic` dropped 1678 of them | 2026-07-29 |
| `databricks pipelines list-pipeline-events` returns no `details` field on any event, so expectation metrics are only reachable via a published `event_log` table (or the UI) | 2026-07-29 |
| Spark's `greatest`/`least` **skip** NULLs instead of propagating them — `greatest(NULL, 0)` is `0`. Wrapping an expression in one destroys NULL propagation for everything inside it | 2026-07-30 |
| A pipeline can publish materialized views into a third schema (`gold`) by fully-qualified name in the same update that maintains bronze and silver streaming tables | 2026-07-30 |
| Auto Loader on a landing directory that **does not exist yet** does not fail the update — `bronze.kv_counters` was created empty, with its declared schema, when no `raw/kv/` path had ever been written | 2026-07-30 |
| A gold materialized view can read another gold materialized view by fully-qualified name and it resolves as a DAG edge — `gold.daily`/`gold.content` planned only after `gold.visits` completed | 2026-07-30 |

## Decisions taken during implementation

| Decision | Where it landed | Status |
|---|---|---|
| Partition the landing zone on `extract_ts` (one directory per run, `YYYYMMDDTHHMMSSZ`) instead of `extract_dt`. Rationale in `design.md` §2. | This repo | Applied 2026-07-29 |
| Re-fetch a 50-`id` overlap so an out-of-order commit cannot slip behind the cursor. Rationale in `design.md` §4. | This repo only — the PostgREST query in `src/extract_supabase.py`. The site owns the *schema*; how the pipeline reads it is not the site's concern. | Applied 2026-07-29 |
| Extract all three Supabase sources in one task, not `events` alone. The two contract defects turned out to gate nothing — `design.md` §7, *hygiene, not gates*. | This repo | Applied 2026-07-29 |
| `chat_messages` projection is **computed** (known columns − excluded) and guarded by a PostgREST OpenAPI column check that **fails on an unknown column** rather than auto-including it. PostgREST has no "except" syntax, so this is how the rule becomes executable. | This repo | Applied 2026-07-29 |
| Bronze declares **real types**, not strings — only `extract_ts` stays `STRING`. An all-string bronze cannot rescue a type flip, which is half of what `design.md` §6 promises. Rationale and evidence in `design.md` §6. | This repo | Applied 2026-07-29 |
| Bronze covers **all three sources**, not `events` alone. Same reasoning as the extract decision above: the pattern is identical, the files were already landed, and "smallest slice" was written when only `events` existed. | This repo | Applied 2026-07-29 |
| Bronze tables are `bronze.events` / `bronze.chat_sessions` / `bronze.chat_messages`, not `bronze.bronze_events`. The schema already names the layer; the *file* keeps the `bronze_` prefix because all transformations share one flat folder. | This repo | Applied 2026-07-29 |
| Silver covers **all three sources plus the dwell rollup**, not events alone as phase 3 was written. Same reasoning as bronze: the pattern is one shape repeated, and half a layer leaves `gold_daily`'s `chat_turns_logged` blocked for nothing. | This repo | Applied 2026-07-29 |
| **Every** AUTO CDC flow sequences on `struct(<row's own column>, extract_ts)`. A re-landed duplicate carries the same key *and* the same sequence value, so the tie is guaranteed on all three sources, not just `chat_sessions` — the first draft of this row claimed an identity `id` made it impossible, which confused "unique per source row" with "unique per landed row". Harmless for the contract's columns, arbitrary for bronze's provenance columns; the tie-break makes the latter deterministic. `design.md` §4. | This repo | Applied 2026-07-29, corrected same day |
| `channel` is resolved on `page_view` rows only and left NULL on `page_dwell`. The dwell beacon sends no `referrer` and no `src` (`TrackBeacon.astro`), so resolving it would stamp `direct` — a positive claim that the visit came from nowhere — on roughly half the table. Gold reads channel from `silver.page_views`, where it comes from the view's own row. | This repo | Applied 2026-07-29 |
| The production filter is an `expect_or_drop` expectation, not a `.where()`. Same rows either way; the difference is that "how many rows were not production" becomes a number in the event log. It also puts `known_env` **before** the drop, which is the only place that check means anything — if the site renamed `prod`, a post-filter expectation could never fire because the rows would already be gone. | This repo | Applied 2026-07-29 |
| A fifth channel rule, `internal`, for a referrer on the site's own host. Contract §5 has no rule for it, so following the four literally files every homepage→essay click as `referral:tongnie.dev`. Fold into contract §5 when convenient — it is a rule change, not a defect. | This repo now; the *site* contract eventually | Applied 2026-07-29 |
| The erasure anti-join is spelled as a left outer join plus `IS NULL`. `left_anti` is **not** in Spark's stream-static join support matrix (inner, left outer and left semi are), and this form is the supported, equally stateless equivalent. | This repo | Applied 2026-07-29 |
| An `ip_hash`-keyed erasure request is resolved to `session_id`s through **bronze**`.chat_sessions`, not silver — in silver the mapping row is already gone, so the session would be erased and its turns would outlive it. `design.md` §7. | This repo | Applied 2026-07-29 |
| `channel` normalizes `src` through a one-entry alias map (`li` → `linkedin`). Contract §5 rule 1 passes `src` through verbatim, and the site tags its contact-info link `?src=li` (contract §4), so LinkedIn arrived under two channel names depending on the path. The raw tag stays in the `src` column, so the placement detail is not lost. | This repo | Applied 2026-07-29 |
| The pipeline **publishes its event log** to `metadata.pipeline_events`. `databricks pipelines list-pipeline-events` strips `details` from every event, so `data_quality.expectations` is unreachable from the CLI — and the expectations *are* the drift alarm (`design.md` §6). A check nobody can query is decoration. | This repo | Applied 2026-07-29 |
| **KV extract moved ahead of gold** (`design.md` §9 steps 6 and 8 swapped). 4 of `gold_daily`'s 12 columns are KV-derived, and a permanently-NULL column on a dashboard reads as "zero chat requests" — a false number, not a missing one. | This repo | Applied 2026-07-30 |
| The pipeline pins `spark.sql.session.timeZone: UTC`. The site keys its counters on `new Date().toISOString()` and `gold.daily` joins those against `to_date(events.ts)`; a non-UTC session shifts one side by a day and misaligns the join silently. | This repo | Applied 2026-07-30 |
| The KV `value` column is **STRING in bronze**, cast in silver. Redis has one value type, so BIGINT would assert something the protocol cannot express and rescue every row on the first run. This is a genuine exception to "bronze declares real types", not a repeat of the `extract_ts` one. | This repo | Applied 2026-07-30 |
| `run_if: ALL_DONE` on the pipeline task, so a failed extract does not strand the other one's files. Same failure-isolation reasoning `extract_supabase.py` already applies across its three sources. | This repo | Applied 2026-07-30 |
| Bot classification is **not** contract §5's flat order. Rules 1–3 read positive evidence and stay first; an `unclassifiable` era guard sits before rules 4–5, which both read the *absence* of a signal that did not exist before migration `0005`. Without it the entire pre-`0005` history is filed `suspected`. `design.md` §5. | This repo now; contract §5 eventually | Applied 2026-07-30 |
| A sixth class, `unknown` — contract §5's five rules have no fallback, and a visit with two views, a referrer and no dwell matches none of them. Kept distinct from `suspected`: "no signal either way" is not "looks like a crawler". | This repo now; contract §5 eventually | Applied 2026-07-30 |
| `bot_score` is **the count of bot-ward signals fired, 0–4**, not a probability. The contract names the column and never defines it; there is no labelled data to fit weights against, so a 0–100 score would dress a guess as a measurement (`design.md` §8). `bot_reasons[]` carries the evidence. | This repo now; contract §5 eventually | Applied 2026-07-30 |
| Burst = **≥3 distinct `ip_hash` within 30 seconds**, or one hash fetching multiple paths in one second. Contract §5 says "within seconds" with no number; 30 is the smallest round window containing both bursts the 2026-07-28 review recorded (13s and 22s). | This repo | Applied 2026-07-30 |
| `visit_id` is `sha2(session_key ‖ visit_start_ts)`, never a generated id. Gold recomputes in full and `gold.conversations.linked_visit_id` points at it, so a generated id would renumber every visit on every refresh. | This repo | Applied 2026-07-30 |
| Sessionization groups on `coalesce(ip_hash, 'anon:' \|\| id)`. A bare `PARTITION BY ip_hash` would fuse every hash-less production visit into one enormous fake visit. Not observed in the history yet; kept because it costs one line and the alternative failure is silent. `design.md` §5. | This repo | Applied 2026-07-30 |
| `gold.conversations` omits `first_user_question`, `transcript_md` (rule 4) **and** `cost_usd` (no price table exists). A `metadata.model_pricing` table is the right shape when the number becomes interesting — `tokens_in`/`tokens_out` are published, so it is a multiplication away. | This repo; contract §5 needs the first two removed | Applied 2026-07-30 |
| Chat silver is **not** filtered for dev traffic. `chat_sessions` has no `env` column, and unlike events nothing has measured how much local testing is in there, so a warn-level `has_ip_hash` expectation counts it first. Filtering on an unmeasured guess could empty the table; a `FULL REFRESH` applies the filter to all history once there is evidence. | This repo | Deferred 2026-07-29 |

Only the two **contract defects** in `design.md` §7 belong in the *site* repo, and neither
gates anything here. Everything else in this project is changed here.

**Unverified assumption, first run will tell:** the OpenAPI response shape at `/rest/v1/`.
The check accepts both Swagger 2.0 (`definitions`) and OpenAPI 3
(`components.schemas`) and fails loudly if it can read neither, which is the correct
failure for this table — but it has never been run. If it fails, `chat_messages` is
skipped and `events` and `chat_sessions` still land.

---

## Phase 0 — verify partition-column behaviour ✅ done 2026-07-29

**Why it was first:** if a Hive partition column absent from an explicit schema landed in
`_rescued_data`, silver's `no_rescued_fields` expectation would go red on every row and
the bronze design would have had to change.

Ran `src/pipeline/explorations/partition_check.py` — throwaway fixtures in a scratch
volume path, no Supabase call, no real data. Result in `design.md` §6 under *Verified
2026-07-29*. Both answers came back the way the design assumed: declared columns populate
from the path, undeclared ones are ignored rather than rescued.

**The bronze design stands.** One thing sharpened: an undeclared partition column fails
*silently* — it simply is not there — so bronze must declare every partition column it
wants. Not tested: whether `cloudFiles.partitionColumns` is load-bearing on its own. Both
it and the schema declaration are set, so it does not matter here.

The notebook is kept as written, still saying `extract_dt`, because that is what was
actually executed. It is the record of a test, not live code.

## Phase 1 — harden and run the extract (§9 steps 3 and 7) ✅ done 2026-07-29

All five items below shipped, and all four verifications passed: full history landed for
all three sources, `chat_messages` arrived with no `content` field, files sit under
`extract_ts=YYYYMMDDTHHMMSSZ/`, and a second immediate run reported `new_rows = 0` with
untouched watermarks. `landed_rows` was non-zero on that second run, as predicted — the
50-`id` overlap, not a bug.

All in `src/extract_supabase.py`. Grew past "~20 lines, events-only" once the chat
sources turned out not to be blocked — it now runs all three, each with its own watermark
row, landing directory and failure boundary, so one source going red costs the others
nothing.

1. **Paging** — loop until an empty page; drop `if len(page) < page_size: break`.
   Rationale in `design.md` §4.
2. **Atomic landing** — write to a staging directory at the volume root, then
   `dbutils.fs.mv` into `raw/events/extract_ts=…/`. Never write directly into a path Auto
   Loader reads. Rationale in §3.
3. **Rename** `dt` → `extract_ts`, one directory per run in `YYYYMMDDTHHMMSSZ` form
   (decided 2026-07-29, rationale in `design.md` §2). Do this before anything lands: the
   zone is immutable, so renaming afterwards leaves an orphan partition. The run stamp
   moves out of the filename and into the directory name, so the file itself is just
   `events.ndjson`.
4. **`dbutils.jobs.taskValues.set("landed_rows", n)`** alongside the existing
   `notebook.exit` value. A condition task reads task values, not the exit value — this
   is the input the phase-2 gate will need.
5. Optional, low priority: 3-attempt retry with backoff on 5xx/timeout. Free Supabase
   projects pause on inactivity.

**The verification is the deliverable, not the diff:**

- `bundle deploy` → `bundle run daily`. No source has a watermark, so this is a **full
  backfill of all history for all three tables**, not a 40-row smoke test.
- Confirm `chat_messages` landed **without a `content` field**. `head -c 300` one line of
  the file. This is the one check that cannot be deferred — rule 4, and the landing zone
  is immutable.
- Confirm the file exists under `extract_ts=YYYYMMDDTHHMMSSZ/` and the watermark advanced.
- **Run again immediately.** Expect `new_rows = 0` and an **untouched watermark**. This
  is the idempotency test and it is the one that actually proves §4.
  - Note `landed_rows` will *not* be 0 — the 50-`id` overlap returns the tail of what was
    just landed, and a second file lands containing it. That is expected, not a bug. The
    number to watch is `new_rows`, and the proof is that the watermark did not move.

*Commit: harden extract — full paging, atomic landing, extract_ts partition*

## Phase 2 — bronze (§9 step 4) ✅ done 2026-07-29

| File | Contents |
|---|---|
| `src/pipeline/utilities/schemas.py` | Explicit DDL string per source — plus `extract_ts STRING` and `_rescued_data STRING`, neither of which is in the contract. `events` mirrors contract §3; the two chat schemas come from migrations `0002`/`0003`, because §3 does not document them (defect 1). |
| `src/pipeline/utilities/landing.py` | One shared Auto Loader reader. The options are load-bearing for drift detection, and a source that quietly lost one would still run and still look healthy — sharing the reader makes forgetting one impossible rather than unlikely. |
| `src/pipeline/transformations/bronze_{events,chat_sessions,chat_messages}.py` | One streaming table each, published as `${catalog}.bronze.<source>`. Body is one call to `landing_stream`. |
| `resources/pipeline.yml` | Pipeline `medallion` — serverless, **triggered**, `root_path: ../src/pipeline`, libraries glob `transformations/**`, `configuration.catalog`. Keyed `medallion` because `telemetry` is taken by the secret scope. |
| `resources/daily.job.yml` | Pipeline task added with `depends_on: extract_supabase`. |

Do **not** set `cloudFiles.schemaEvolutionMode`. With an explicit schema the default is
`none`, which is what §6 wants; `addNewColumns` is not permitted at all.

**Rescue test** — done, `explorations/rescue_check.py`, nine assertions, all passing.
Results in `design.md` §6. It asserts and exits with a verdict rather than leaving tables
to eyeball, which is what makes it runnable as a job; `partition_check.py` stayed
eyeball-style because its question was genuinely open.

**Condition task — deliberately skipped for now.** The `new_rows` task value exists and is
correct, but the gate is only worth wiring once `extract_kv` lands and the job's shape
stops moving. Nothing is lost by waiting: skipping an update is safe anyway, since an
un-ingested file is not a lost file.

*Commit: bronze streaming tables + medallion pipeline resource*

## Phase 3 — silver (§9 step 5) — built and running 2026-07-29, **numbers not yet checked**

Four datasets and one shared utility. Every one of them is a streaming table fed by AUTO CDC
except the rollup, which is a materialized view for the reason `design.md` §5 gives.

| File | Contents |
|---|---|
| `src/pipeline/utilities/silver.py` | `bronze_stream` (the one cast), `erased_ip_hashes` / `erased_session_ids`, and `without_erased`. Shared for the same reason `landing.py` is: getting one of them subtly wrong in one file would still run and still look healthy. |
| `transformations/silver_events.py` | The layer's only real enrichment: production filter, `is_owner`, `content_type`/`content_slug`, `channel`. AUTO CDC on `id`. |
| `transformations/silver_page_views.py` | The dwell rollup, a materialized view. `MAX(dwell_seconds)`, `MAX(scroll_pct)`, furthest `section` per `view_id`, left-joined onto that view's `page_view` row. |
| `transformations/silver_chat_sessions.py` | AUTO CDC on `session_id`, sequenced by `struct(started_at, extract_ts)`. |
| `transformations/silver_chat_messages.py` | AUTO CDC on `id` — **not** `session_id`, which identifies the conversation rather than the turn. |

Decisions that came out of writing it are in *Decisions taken* above; the ones that changed
`design.md` are the per-source key columns (§4) and what the erasure anti-join does not do
on its own (§7). Three points from the earlier draft of this section survived unchanged and
are worth keeping in view:

- **One cast, not a wall of them** — `to_timestamp(extract_ts, "yyyyMMdd'T'HHmmss'Z'")`.
  Every other column already arrives typed, because bronze declares real types.
- **The production filter is not `env = 'prod'`.** `env` is NULL on all 1843 rows before
  `id 1854`, and `NULL = 'prod'` is NULL, so the obvious filter silently drops every one —
  including 192 genuine production events. `coalesce(env,'prod')` is the opposite mistake:
  it readmits 1651 rows of local dev traffic. The filter is
  `env = 'prod' OR (env IS NULL AND ip_hash IS NOT NULL)`, and the second clause is measured
  rather than guessed: `ip_hash IS NOT NULL` is **exactly** equivalent to
  `country IS NOT NULL` across all 1843 rows, i.e. the set that carried Vercel edge headers.
  That is "reached the edge", **not** "reached production" — see the preview-traffic finding
  below, which is the one thing the first run changed about this clause.
- **`src` wins over `referrer`** in channel resolution, and that precedence is load-bearing:
  a CV click arrives carrying the referrer of whichever viewer rendered the PDF.

**AUTO CDC needs no `edition` change.** The earlier draft flagged `edition: ADVANCED` as a
gate to check first. It is not one: CDC requires *serverless* or Pro/Advanced-with-classic,
and `medallion` is serverless. `edition` stays unset.

**What two updates on 2026-07-29 proved.** Both completed green, and the second processed
nothing new (no `Completed a streaming update of …` line for any silver flow), which is the
shape idempotency should have. Structural facts are in *Verified, so don't re-test* above.
The most useful one is silent: `no_rescued_fields` is `expect_or_fail`, and the update
completed — so **every row that reached silver had a NULL `_rescued_data`**, across all three
sources.

**Measured after the `FULL REFRESH` that shipped the two fixes.** No row-level data below —
counts and cross-checks only, per `CLAUDE.md` rule 2.

| Check | Result |
|---|---|
| Deduplication actually happened | `bronze.events` holds **2024 rows / 1924 distinct `id`s**; `chat_messages` **64 / 32** (every turn landed twice); `chat_sessions` **12 / 10**. Silver collapsed all of it. |
| `silver.events` = its own distinct `id` count | 246 = 246 |
| Production filter, recomputed independently in SQL | `count(DISTINCT id)` passing the filter in bronze = **246**, exactly `silver.events`. The filter does what the design says, verified without asking the pipeline to confirm itself. |
| Warn expectations | `unknown_env` 0, `unknown_event_type` 0, `scroll_pct` out of range 0 — all clean. |
| `channel` NULL on exactly the dwell rows | 0 `page_dwell` rows with a channel; all 215 `page_views` rows have one. |
| Dwell rollup | 18 of 215 views have dwell. The other 197 are almost all the 193 pre-`env` views, which predate dwell instrumentation entirely. |
| Chat dev noise (the deferred decision) | **1 of 10** sessions has a NULL `ip_hash`. Not the 89% events had — leave chat unfiltered. |

**Two findings the numbers produced:**

1. **The pre-`env` filter admits Tong's own preview traffic.** 17 of 215 page views carry a
   `vercel.com` referrer and one a preview-deployment host. Preview deployments get Vercel
   edge headers exactly like production, so `ip_hash IS NOT NULL` means "reached the edge",
   not "reached production" — the earlier wording of this section overstated it. Nothing in
   the row records the host it was sent *to*, so for the pre-`env` era it is unrecoverable.
   Owner tagging catches the subset whose `ip_hash` is seeded, and gold excludes those.
2. **`li` and `linkedin` are two channels for LinkedIn.** Contract §5 rule 1 passes `src`
   through verbatim, and the site tags its contact-info link `?src=li` (contract §4), while a
   LinkedIn *referrer* maps to `linkedin` under rule 2. Both readings are defensible — they
   are genuinely different placements — but a dashboard grouping by `channel` will show them
   as unrelated. Unresolved; see *Open questions*.

**Expectation metrics, once the event log was published** to
`metadata.pipeline_events` — they are unreachable from `databricks pipelines
list-pipeline-events`, which strips the `details` field from every event:

| Flow | Expectation | Passed | Failed |
|---|---|---|---|
| `silver.events` | `no_rescued_fields`, `known_env`, `known_event_type`, `scroll_pct_in_range` | 2024 each | 0 each |
| `silver.events` | `production_traffic` | 346 | 1678 |
| `silver.chat_sessions` | `no_rescued_fields`, `known_provider` | 12 | 0 |
| `silver.chat_sessions` | `has_ip_hash` | 11 | 1 |
| `silver.chat_messages` | `no_rescued_fields`, `known_role`, `token_counts_not_negative` | 64 | 0 |

**Two things fall out of that table, and both settle open questions.**

1. **Expectations are evaluated before `expect_or_drop` filters.** `known_env` reports 2024
   passed — every row in bronze, not the 346 that survived the production filter. That was
   the assumption behind putting the enum checks *beside* the drop rather than after it, and
   it is the only arrangement in which they can catch the site renaming `prod`. Confirmed
   rather than assumed.
2. **The AUTO CDC collapse is exactly the duplicate count.** 346 rows passed the filter and
   `silver.events` holds 246, a difference of **100** — precisely the 100 duplicate rows in
   bronze (2024 − 1924), which all happen to fall in the production set. Every number in this
   phase reconciles: 2024 = 346 + 1678, and 346 = 246 distinct + 100 re-landed copies.

*One commit per dataset, plus one for the shared utility and the docs.*

## Phase 4 — KV extract (§9 step 6) — written 2026-07-30, **not yet run**

Moved ahead of gold. 4 of `gold_daily`'s 12 columns are KV-derived, and shipping that table
with them permanently NULL would put "0 chat requests" on a dashboard for days that simply
had not been measured — a false number rather than a missing one.

| File | Contents |
|---|---|
| `src/extract_kv.py` | Full snapshot, no watermark row — every run re-observes every live key, so there is no position to remember. SCAN over an **allowlist** of two patterns, plus a second guard that refuses to write anything matching `chat:rl:`. |
| `utilities/schemas.py` | `KV_COUNTERS_SCHEMA` — `key` and `value` both STRING. |
| `transformations/bronze_kv_counters.py` | One row per key per run. Not append-only in the "new rows only" sense: the same key returns with a new value every run, and that history is the point. |
| `transformations/silver_kv_counters.py` | Parses the key into `(metric, day)`, casts the count, AUTO CDC keyed on `(metric, day)`. |
| `resources/daily.job.yml` | `extract_kv` task, parallel to `extract_supabase`; the pipeline task now depends on both with `run_if: ALL_DONE`. |
| `resources/pipeline.yml` | `spark.sql.session.timeZone: UTC`. |

Three decisions worth naming, all argued in the files themselves:

- **`value` is STRING, and it is not the exception `extract_ts` is.** Redis has exactly one
  value type, so a counter arrives as the JSON string `"37"`. Declaring BIGINT would assert
  a type the protocol cannot express and every row would rescue on the first run — the
  permanently-red alarm `design.md` §6 warns gets muted. The cast moves to silver with a
  warn-level `numeric_value` expectation. Nothing is lost: unlike a Postgres column there is
  no upstream type to flip.
- **SCAN loops until the cursor returns `"0"`, never until a batch is empty.** Redis applies
  MATCH *after* fetching a batch, so scanning a keyspace mostly full of `chat:rl:*` returns
  empty batches with a live cursor. Breaking on the first one would land a fraction of the
  counters and look successful — the same class of bug as the short-page break §4 rejects
  for PostgREST.
- **The privacy rule is checked twice**, in the extract and again as an `expect_or_fail` in
  silver. The extract's guard protects the landing zone, which is where the mistake would be
  permanent; silver's applies to every file ever landed on every `FULL REFRESH`.

**Ran 2026-07-30 and landed 0 rows — correctly, and this is not a bug to chase.** Probed
Upstash directly with a throwaway notebook (deleted after): `PING` → PONG, `DBSIZE` → 1,
`SCAN MATCH *` → empty set with a terminal cursor. The one key `DBSIZE` counts is
expired-pending-eviction; there are **no live keys**. Contract §1 explains why — the counters
originally had a 26-hour TTL, and the 60-day TTL this pipeline depends on shipped *after* the
last conversation (2026-07-28), so nothing survives and no chat has happened since.

**Still unverified, and the first real chat request is what settles it.** An empty keyspace
cannot show that the scan *finds* a key, so `landed_rows = 0` is consistent with both
"correct" and "a pattern matching nothing". The three checks below could not run and are
still owed:

- the landed file contains **no `chat:rl:` key** (`head -c 300`, one line — the check that
  cannot be deferred, `CLAUDE.md` rule 4);
- `silver.kv_counters` holds one row per `(metric, day)`, not one per run;
- a second immediate run *replaces* today's row rather than adding one.

**Do not settle this by writing a probe key.** The landing zone is immutable, so a test
counter picked up by a run in between would be there permanently.

## Phase 5 — gold (§9 step 8) — written 2026-07-30, **not yet run**

Five materialized views. Every one, for the reason `design.md` §5 gives: each is a judgement
about a row given its neighbours, and the neighbours have not all arrived.

| File | Contents |
|---|---|
| `utilities/gold.py` | The two thresholds and the LLM crawler list. Shared for the same reason `landing.py` is: a visit gap meaning 30 minutes in one file and 20 in another links a chat to the wrong visit with no error anywhere. |
| `transformations/gold_page_views.py` | **Owns sessionization, alone.** Assigning a view to a visit is a per-view question, so `gold.visits` has only to aggregate what is decided here. |
| `transformations/gold_visits.py` | Aggregation plus the ordered bot classification. |
| `transformations/gold_conversations.py` | Turns and tokens per session, `linked_visit_id`. No content columns, no `cost_usd`. |
| `transformations/gold_daily.py` | Date spine, traffic, crawler classes, chat volume, `optout_estimate`. |
| `transformations/gold_content.py` | Per-slug views, human views, reading time, channel split. |

The design decisions are in `design.md` §5 rather than repeated here — the classification
order and its era guard, the sixth `unknown` class, `bot_score` as a signal count, the
30-second burst window, the deterministic `visit_id`, and why sessionization coalesces a
null `ip_hash`. Two more that live only in the code:

- **`gold.daily` distinguishes "no chat that day" from "we never saw that day".** A counter
  key is created lazily by the first request of its day, so absence inside the observed
  window means zero. Before the first day any counter was ever seen, the key has passed its
  60-day TTL and absence means *unknown* — written as NULL, because "0 chat requests" for a
  day that predates the first snapshot is a fabricated number.
- **`optout_estimate` is published only when the arithmetic is trustworthy — NULL
  otherwise, never 0.** Two ways it fails to be, and both share a shape: the honest output
  is "no claim", and `0` is a claim. A **missing term** (`chat_requests_kv` NULL because the
  counter expired before this pipeline first ran) propagates. A **negative residual** means
  the two systems disagree: `chat:budget` increments on every request including the ones
  that go on to be logged, so `requests >= turns` holds by construction, and a negative
  result says the counter is undercounting — most likely KV unconfigured on the site, which
  `limits.ts` fails open on silently. Clamping that to 0 would report "nobody opted out"
  exactly when the measurement is known to be broken. Day-boundary skew lands here too,
  which is the right home for it. Nothing is lost: every term is a column in the same row.

**Measured 2026-07-30**, aggregates only, per `CLAUDE.md` rule 2. Every cross-check
reconciles:

| Check | Result |
|---|---|
| Sessionization adds and drops nothing | `gold.page_views` **216** = `silver.page_views` **216** |
| Every view is assigned | **0** null `visit_id`, **106** distinct visits |
| The visit rollup is a partition of the views | `sum(gold.visits.n_views)` **216** = `gold.page_views` **216**, exactly |
| The date spine has no holes | `gold.daily` **49** rows = `datediff(max, min) + 1` **49**; **16** of those days had traffic |
| Daily reconciles to the grain | `sum(gold.daily.views)` **216** = `gold.page_views` **216** |
| Other tables | `gold.visits` 106, `gold.conversations` 10, `gold.content` 7 slugs, none with an empty `channel_breakdown` |
| Chat linkage | **3** of 10 conversations resolved to a visit — the rest have no `ip_hash` match inside a visit window |

**The `bot_class` distribution is the result worth reading**, because it is the one the era
guard was written for:

| Class | Visits |
|---|---|
| `unclassifiable` | 76 |
| `burst` | 23 |
| `human_likely` | 4 |
| `headless` | 1 |
| `declared` | 1 |
| `unknown` | 1 |

76 of 106 visits landing in `unclassifiable` **is the era guard working**, not a failure to
classify: those are the pre-migration-`0005` visits with no `view_id`, no `bot_name`, no
`is_webdriver` and no possible dwell row. Had the contract's flat order been implemented
literally, every one of them would have been filed `suspected` — a positive claim that 72% of
the site's history was crawler traffic. The internal consistency checks hold too:
`unclassifiable` visits all have `bot_score` 0, and no `human_likely` visit carries a bot
reason.

### The one bug the run found

`optout_estimate` came back **0 on all 49 days** instead of NULL. `chat_requests_kv` was NULL
everywhere (no counters exist yet), so the subtraction was NULL — but **`greatest` skips
NULLs in Spark rather than propagating them**, so `greatest(NULL, 0)` is `0`, not NULL. The
clamp meant to stop a negative number published a fabricated one instead: "0 opt-outs" for
days that were never measured, which is precisely the failure the KV-coverage logic three
paragraphs up exists to prevent.

Worth remembering as a class of bug rather than a one-off — `greatest`/`least` are
null-skipping, unlike arithmetic, so wrapping an expression in one silently destroys the
NULL-propagation the rest of the calculation depends on.

The clamp was then removed entirely rather than repaired. Tong's question — *"they are all
null, and I have used the don't-log feature at least once"* — is what settled it: the clamp
existed to stop a negative number, but a negative number here is **evidence the counter is
broken**, not a rounding artefact to be tidied away. Both cases collapse into one rule,
`when(optout >= 0, optout)`, which yields NULL for a missing term *and* for a disagreement
between the two systems. Re-ran: 49 NULL, 0 non-NULL, `sum(views)` unchanged at 216.

## Phase 6 — schedule, failure alerting and the morning digest — done 2026-07-30

| What | Where |
|---|---|
| `daily` runs at **02:00 UTC**, unpaused | `resources/daily.job.yml` |
| Failure email | `email_notifications.on_failure` on the job |
| Morning digest at **02:30 UTC** | `resources/digest.alert.yml` |

**Scheduled in UTC, not `Europe/Helsinki`.** Every date in the pipeline is already a UTC
date, and a DST-observing zone would slide the run relative to the KV day boundary twice a
year for no benefit. 02:00 rather than just after midnight gives a request in flight at
23:59:59 time to commit and covers the §4 commit race. The hour is not load-bearing: the KV
extract snapshots every live key on every run, so a day's final value is read correctly
whenever the job fires.

### The digest is an alert used as a report

Databricks has no send-me-a-query-result primitive — only alerts, which email when a
condition is met. So the condition is made trivially true (`COUNT` of returned rows > 0) and
the payload rides in the notification body as `{{QUERY_RESULT_TABLE}}`, which renders the
result as an HTML table. `retrigger_seconds: 1` is what makes it recur: an alert otherwise
notifies only on the OK → TRIGGERED transition, so a permanently-true condition would email
once and go quiet forever.

Rejected: a job task sending mail itself. It needs an SMTP or provider credential this repo
does not have and should not acquire for one email a day — and serverless egress is verified
for HTTPS, not for SMTP ports.

**Two things the first deploy taught, both worth keeping:**

- **An alert can only notify a workspace user or a notification destination.** A plain
  `user_email` for an address that is not the workspace account fails deploy with
  `Failed to get user id for email`. The address therefore lives in a workspace notification
  destination and the repo names only the destination. Job `email_notifications`, by
  contrast, accept any address — the two APIs differ here.
- **Both the warehouse id and the destination id are resolved by `lookup`, never hardcoded**,
  for the same reason `databricks.yml` does not commit the workspace URL: an opaque
  workspace id says nothing in a public repo and goes stale if the object is recreated.

**`aggregation` must not be set on the source column, and this cost a wrong email to
learn.** The first version used `aggregation: COUNT` to force the condition true. Databricks
applies the aggregation to the query *before* rendering the notification, so the email
arrived carrying a single cell — `count(metric)`, the number 15 — an artifact of the trick
rather than any data, while the actual report never left the workspace. `IS_NOT_NULL` on the
un-aggregated first row (`metric`, literally the string `'date'`) is true just as reliably
and leaves the result set intact.

The lesson generalises past this file: **the alert firing and the email being useful are two
different things, and only the first is observable from the CLI.** The first test verified
`state = TRIGGERED` and stopped there, which proved delivery and nothing about content.
Tong read the actual email and found the defect. Where an output cannot be inspected from
here, the check is not done until someone has looked at it.

**Verified end to end twice**, each by temporarily moving the schedule three minutes out and
restoring it: `TRIGGERED` at 13:20:27 UTC (wrong content, found by reading it) and again at
13:28:25 UTC after the fix. An alarm nobody has heard ring is not an alarm.

### What the digest carries

Yesterday's `date`, page views, visits, human visits excluding the owner, distinct
countries, median dwell, top content, declared and LLM crawler hits, chat sessions, sessions
that asked something, turns logged and the opt-out estimate — plus **prev-7-day totals for
page views and human visits**, because a single day's count means nothing without a
baseline, and **one row per arrival channel**, which is where the `?src=` tagging finally
pays off: `arrived via cv` is the number that says an application produced a visit.

Vertical (`metric` / `value`) rather than one wide row — 16 columns across is unreadable in
an inbox. The cost is that every value is cast to STRING, since one column holds a date,
counts and `not measured` alike.

### A gap this leaves

The digest reports; it does not check. If the pipeline silently produces *wrong* numbers —
as `optout_estimate` did on the first run — the digest will faithfully email the wrong
number. Failure email covers a red pipeline, and the silver expectations cover drift, but
nothing watches for a plausible-looking bad value. Not worth building now; worth knowing.

## Phase 7 — dashboard (§9 step 9)

Not started.

Chat extracts were §9 step 7 and are **already done** — see *Decisions taken* above. They
were never blocked; `design.md` §7 now explains why the "blocked" label was wrong.

---

## Manual steps Tong owns

Not automatable. Only the first one gates anything.

1. **Seed `metadata.owner_traffic`** — ✅ first row added 2026-07-29. Repeat per network
   (home wifi, phone, office) and again whenever the ISP rotates the IP. Because the join
   is in silver, a new row re-tags all history on the next **`FULL REFRESH`** — not on the
   next update, because an AUTO CDC target only rewrites rows whose key arrives again
   (`design.md` §7). **Never committed** — `CLAUDE.md` rule 3.

   Insert it **by prefix match from bronze**, never by pasting the hash. The value then
   exists only in the two places it should — the source rows and this table — and never in
   a shell history, a terminal scrollback or a session transcript:

   ```sql
   MERGE INTO portfolio_website.metadata.owner_traffic t
   USING (SELECT DISTINCT ip_hash FROM portfolio_website.bronze.events
          WHERE ip_hash LIKE '<first-8-chars>%') s
   ON t.ip_hash = s.ip_hash
   WHEN NOT MATCHED THEN INSERT (ip_hash, note, added_at)
   VALUES (s.ip_hash, '<which network or device>', current_timestamp());
   ```

   `MERGE`, not `INSERT`: the `owner_traffic_pk` constraint is informational in Delta
   rather than enforced, so a re-run of a plain `INSERT` would duplicate silently.

   **Not a gap — 1651 of the pre-`1854` rows are local dev traffic.** Investigated
   2026-07-29: a null `ip_hash` correlates 100% with a null `country`, while `device`
   (derived from `user-agent`) survives. Vercel edge headers absent, ordinary client
   headers present — `astro dev` on localhost. The site already fixed this with `getEnv()`,
   whose own comment records the same 89% figure. Nothing to tag and nothing to chase.
2. **Reconcile the site contract** — **not a gate**, do it when convenient. The list grew
   when gold was built, because gold is where the contract was least specific. None of these
   blocks anything: each is already decided and implemented here, and the value of fixing
   the contract is that a future reader does not build to the superseded version.

   | Contract | Change needed | Why |
   |---|---|---|
   | §3 | Document the chat tables at all | They are absent, so "the contract owns the column list" is untrue for chat — the columns came from migrations `0002`/`0003` |
   | §5 `gold_conversations` | Drop `first_user_question` and `transcript_md` | Message content never enters the lake — rule 4, `design.md` §7. Replace with `first_question_topic` if the derived-label work ever happens |
   | §5 bot rules | Add the era guard, and a sixth `unknown` class | The five rules are flat and have no fallback; applied literally they file the whole pre-`0005` history as `suspected`. `design.md` §5 |
   | §5 `bot_score` | Define it | Named but never defined. Built here as the count of bot-ward signals, 0–4 |
   | §5 bot rule 3 | Put a number on "within seconds" | Built here as 30 seconds, from the two bursts the 2026-07-28 review measured |
   | §5 channel resolution | Add the fifth `internal` rule | Already noted 2026-07-29; still outstanding |
3. ~~**Add the daily schedule**~~ — done 2026-07-30, after one clean manual run so the first
   scheduled run was not also the first run. See phase 6.
4. **Recreate the `tong-personal-email` notification destination** if the workspace is ever
   rebuilt. Bundles have no resource type for notification destinations, so it is created by
   hand like the secret values — and `${var.digest_inbox}` looks it up *by name*, so a
   missing destination fails `bundle deploy` loudly rather than silently emailing nobody:

   ```bash
   databricks notification-destinations create --profile prod --json \
     '{"display_name":"tong-personal-email","config":{"email":{"addresses":["<address>"]}}}'
   ```

   The address deliberately lives only in the workspace. It is not a secret — it is already
   in this repo's git history as the commit author — but there is no reason to put it in a
   file for scrapers as well.

## Working rules for the implementing session

- Notebooks commit in Databricks **source format** (`.py`), never `.ipynb` — a committed
  notebook with outputs is the easiest way to leak real telemetry (`CLAUDE.md` rule 2).
- No query results, sample rows or `_rescued_data` payloads in any commit or doc.
- Tong runs `git add` and `git commit`. Feature branch → PR, never push `main`.
- If something here turns out to be wrong, say so and update the doc — it is the best
  thinking as of 2026-07-29, not law.
