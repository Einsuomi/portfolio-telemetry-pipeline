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

**Not started:** gold, and the KV extract.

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

## Phase 4+ — sketch only

- **Gold (§9 step 6).** Plan after real silver data exists. Sessionization gaps and bot
  thresholds are tuned against actual rows; planning them blind is guessing.
- **KV extract (§9 step 8).** `src/extract_kv.py`, a second job task. Full snapshot every
  run, no `extract_watermark` row, no cron — the 60-day TTL covers it. Scan
  **`chat:budget:*` and `chat:unlogged:*` only, never `chat:*`** — the same keyspace holds
  per-visitor `chat:rl:<ip_hash>` rate-limit keys that must not reach the volume. Silver
  keys on `(metric, day)` and sequences on `extract_ts`.
- **Dashboard (§9 step 9).**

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
2. **Fix the two contract defects in the site repo** — **not a gate**, do it when
   convenient. Document the chat tables in contract §3, and replace
   `first_user_question`/`transcript_md` in §5 with `first_question_topic`. The value is a
   shared two-repo agreement, not permission to proceed — `design.md` §7 explains why an
   earlier draft had this backwards.
3. **Add the daily schedule** — after the KV task exists, so a partial job never runs on a
   schedule.

## Working rules for the implementing session

- Notebooks commit in Databricks **source format** (`.py`), never `.ipynb` — a committed
  notebook with outputs is the easiest way to leak real telemetry (`CLAUDE.md` rule 2).
- No query results, sample rows or `_rescued_data` payloads in any commit or doc.
- Tong runs `git add` and `git commit`. Feature branch → PR, never push `main`.
- If something here turns out to be wrong, say so and update the doc — it is the best
  thinking as of 2026-07-29, not law.
