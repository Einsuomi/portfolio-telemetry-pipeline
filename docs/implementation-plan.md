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

**Not started:** silver onward, and the KV extract.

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

## Phase 3 — silver (§9 step 5) — **next**

`src/pipeline/transformations/silver_events.py`, reading `${catalog}.bronze.events`:

- **one** cast, not a wall of them: `to_timestamp(extract_ts, "yyyyMMdd'T'HHmmss'Z'")`.
  Every other column is already typed — bronze declares real types (decided 2026-07-29,
  `design.md` §6), and `extract_ts` is the sole exception because the partition value is
  path-safe rather than Spark-castable. An earlier draft of this line said "typed casts
  from the bronze strings", which was the mistake that decision corrects.
- **the `env` filter, which is not simply `env = 'prod'`.** `env` is NULL on all 1843 rows
  before `id 1854` — the column postdates them — and `NULL = 'prod'` is NULL, so the
  obvious filter silently drops every one, including 192 genuine production events.
  `coalesce(env,'prod')` is the wrong fix: it readmits 1651 rows of local dev traffic.

  Use `env = 'prod' OR (env IS NULL AND ip_hash IS NOT NULL)`. That second clause is
  well-founded rather than a heuristic — measured 2026-07-29, `ip_hash IS NOT NULL` is
  **exactly** equivalent to `country IS NOT NULL` across all 1843 rows, i.e. it is the set
  that carried Vercel edge headers, i.e. the set that actually reached production. Dev
  traffic has neither. Worth a comment in the code saying so, because it reads like a
  hack and is not one.
- `is_owner` from a join to `metadata.owner_traffic` (see **Manual steps** below)
- `path` parsed into `content_type` + `content_slug`
- `channel` resolved by the four ordered rules in contract §5 — **`src` wins over
  `referrer`**, and that precedence is load-bearing, not a tie-break
- anti-join on `metadata.deletion_requests`
- AUTO CDC, `keys=["id"]`, `sequence_by="id"`, SCD type 1. **Check first** whether Free
  Edition serverless allows it — the pipeline API documents AUTO CDC as requiring
  `edition: ADVANCED`, and `edition` is not currently set on `medallion`. If it is refused,
  that is a real design question (a `MERGE`-free dedupe in silver), not a config tweak.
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
   is in silver, a new row re-tags all history on the next refresh. **Never committed** —
   `CLAUDE.md` rule 3.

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
