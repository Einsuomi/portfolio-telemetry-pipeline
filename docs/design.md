# Design: Supabase → Databricks medallion

**Status:** agreed 2026-07-28, revised 2026-07-29 and 2026-07-30 against what was actually
built and verified. Unity Catalog objects, all three Supabase extracts, bronze, silver, the
KV extract and all five gold tables exist and have run. One caveat carried deliberately: the
Upstash keyspace is **currently empty**, so the KV path has landed zero rows — correctly, but
its scan-finds-keys behaviour is therefore unproven. See §9 step 6.
**Source contract:** [`docs/telemetry-gold-schema.md`](https://github.com/Einsuomi/portfolio-website-2026/blob/main/docs/telemetry-gold-schema.md)
in the site repo. That document owns the source schema and the gold table definitions;
this one owns how the pipeline gets from one to the other.
**Sequenced work:** [`implementation-plan.md`](implementation-plan.md) — this document is
the *what and why*, that one is the *order*.

---

## 1. What the source actually is

Worth stating plainly, because it makes the hard parts of this problem disappear:

- `public.events` and `public.chat_messages` have `bigint generated always as identity`
  primary keys and are **INSERT-only by RLS** — no updates, no client deletes. An `id`
  watermark is therefore exact *against mutation*: nothing ever changes behind the
  cursor, so no CDC, no logical replication and no Lakeflow Connect connector is needed.
  It is **not** exact against out-of-order commits — see §4.
- `public.chat_sessions` has a text primary key and no identity column, so it watermarks
  on `started_at` with a one-hour lookback and dedupes on `session_id` downstream. It is
  no less immutable than the other two — `0002_chat.sql` grants `anon` INSERT only and
  states the session row is written once, with turn count and duration derived from
  `chat_messages` at read time. The lookback is about commit visibility, not mutation.
- The KV counters (Upstash) are not in Postgres at all, and have no watermark of any
  kind. See below.
- Volume is ~40 production rows a day. This architecture is deliberately over-sized;
  see §7.

### The KV counters

Three daily keys, incremented by the site's own rate and budget limiter
(`src/lib/chatbot/limits.ts`) and read here as a side effect:

| Key | Meaning |
|---|---|
| `chat:budget:<day>` | every chat request, incremented *before* the opt-out branch, so it is blind to the toggle |
| `chat:unlogged:<day>:error` | the model call or provider failed |
| `chat:unlogged:<day>:blocked` | an abuse control refused it |

`chat:budget` is a real ceiling — it degrades the chat to "unavailable" once exceeded.
The 60-day TTL exists *for this pipeline*, which `limits.ts` says outright, and it is why
no cron is needed on the KV side.

**Every run takes a full snapshot; there is no incremental position to remember.** The
TTL guarantees that any run inside the window sees every key that still exists, and
unlike a Postgres row a counter's *value* keeps changing throughout its day. The extract
is not looking for new rows, it is re-observing the same keys. That is why the landing
zone matters more here than anywhere else in the pipeline: Postgres rows might one day be
purged, but KV keys genuinely self-destruct on a timer, and the landed snapshots are the
only durable history that will ever exist. The contract makes the point painfully — an
opt-out signal was proven to work but "the KV counter expired after 26 hours, so that
signal could never become a trend."

**Scan an allowlist of prefixes — `chat:budget:*` and `chat:unlogged:*` — never
`chat:*`.** The same keyspace holds `chat:rl:<ip_hash>`, a 60-second per-visitor
rate-limit key. It is ephemeral, absent from the contract, and keyed by visitor. A
wildcard scan would land per-visitor keys in an immutable volume for no analytical
reason.

What the counters buy is a number that is otherwise unobtainable. When a visitor turns
"Don't log" on, nothing at all is written to `chat_sessions` or `chat_messages` — no row,
no marker, no trace, which is the privacy page's promise kept literally. `chat:budget` is
incremented anyway, so opt-out *volume* falls out of a subtraction while opt-out
*identity* remains impossible:

```
optout_estimate = chat_requests_kv − chat_turns_logged − chat_unlogged_error − chat_unlogged_blocked
```

The two `unlogged` counters exist precisely so that failures and blocks do not silently
inflate that residual. It stays an *estimate* rather than a count because it is a
residual across two systems with independent day boundaries.

## 2. Shape

```
Lakeflow job (daily, TRIGGERED — never continuous)
├── task 1  extract_supabase.py  → /Volumes/portfolio_website/landing/raw/{events,chat_sessions,chat_messages}/extract_ts=YYYYMMDDTHHMMSSZ/*.ndjson
├── task 2  extract_kv.py        → /Volumes/portfolio_website/landing/raw/kv/extract_ts=YYYYMMDDTHHMMSSZ/kv.ndjson
└── task 3  pipeline update      → bronze → silver → gold   (depends on 1 and 2, run_if ALL_DONE)
```

Extraction runs as a task inside the same job — not GitHub Actions, not an external
host. One platform, one bundle, secrets in a Databricks scope.

The two extracts run **in parallel and the pipeline waits for both to finish, not to
succeed**. They share no watermark, no secret and no source, so serialising them would buy
nothing; and a failure in one must not strand the other's files, because gold recomputes in
full and an un-ingested file is not a lost file. The worst case of running anyway is a day
of NULL counters that the next successful run repairs — the worst case of blocking is that
an Upstash outage also stops the events history from being ingested.

**The pipeline pins `spark.sql.session.timeZone` to UTC.** `to_date` on a timestamp renders
it in the session timezone, and the site builds its KV counter keys from
`new Date().toISOString()`, which is UTC by construction. `gold.daily` joins those keys
against `to_date(events.ts)`, so a non-UTC session would shift one side of that join by a
day and quietly misalign every row — including `optout_estimate`, which is a subtraction
across the two. Pinned rather than inherited, because the failure is silent.

Catalog `portfolio_website`; schemas `landing`, `metadata`, `bronze`, `silver`, `gold`;
one volume `raw` under `landing` with a subdirectory per source. **One pipeline publishes
to all three medallion schemas** — verified 2026-07-29: the default publishing mode
accepts fully-qualified dataset names (`@dp.table(name="catalog.schema.table")`), so the
Free Edition "one active pipeline per type" limit does not force a single flat schema.

`extract_ts` is the extract *run* timestamp — when bytes arrived — not an event
timestamp. The distinction is what makes a replay reproducible, so the column is named
for it rather than the ambiguous `dt`.

**One directory per run, not per day.** A date partition also works and was the original
choice: two runs in the same day land under different filenames and never collide. But
then the partition value identifies a *day* while the thing a replay replays is a *run*,
and recovering which run a row came from means regex-parsing `_metadata.file_path`. One
directory per run makes the partition value *be* the run identity. At one run a day the
extra directories cost nothing, and a daily rollup derives its date with `to_date`.

The format is `YYYYMMDDTHHMMSSZ` — compact and colon-free, because `:` does not belong in
a path. It sorts lexicographically in chronological order. Spark cannot cast that form to
a `TIMESTAMP`, so bronze declares it `STRING` and silver does the `to_timestamp`, which
is where typing belongs anyway (§6: bronze lands faithfully, silver judges).

## 3. Why land files instead of reading Postgres directly

A direct JDBC/REST read into a Delta table each run is simpler and was rejected. Landing
immutable NDJSON in a Unity Catalog Volume buys three things:

1. **The lake becomes the system of record.** `purge_old_chat()` exists in the source
   schema, free Supabase projects pause on inactivity, and `events` has no read path for
   the anon key. Postgres is not a durable home for this history.
2. **Schema changes become retroactive.** When a column is added to the bronze schema, a
   `FULL REFRESH` re-reads every landed file under the new definition and reconstructs
   history — instead of "null before the change, populated after". This is the single
   biggest practical benefit and it is only available because the raw bytes were kept.
3. **Replay is a supported operation**, not a recovery scenario. Drop bronze, rerun, get
   the same result.

### Format: NDJSON, not Parquet

One JSON object per line, no wrapping array. Parquet was considered and rejected — it
does support `rescuedDataColumn` (DBR 11.3+), so drift detection would still work, but:

- **It destroys the retroactive-schema property above.** Parquet fixes a schema at write
  time, so the extractor would have to infer types — the exact inference §6 rejects. Add
  a column on the site and every historical file carries a different schema to merge.
- **`jsonb` has no fixed shape.** In NDJSON it is just nested JSON. In Parquet you pick
  struct (per-file drift) or stringify (a lossy transform the extractor now owns).
- **It moves failure into the extractor**, the one component that must never lose data.
  `pyarrow` infers per batch: a field null in all of today's rows becomes `null` type and
  collides with tomorrow's `string`.
- **Size is irrelevant** at ~40 rows/day — a Parquet footer outweighs the data.
- **`head` on an NDJSON file shows exactly what Supabase returned.** That is what "the
  lake is the system of record" has to mean to be worth anything.

Parquet wins over hundreds of MB/day from a stable typed source. Neither applies. If size
ever did matter, gzip the NDJSON — Auto Loader reads it transparently.

### How a file becomes visible

The extract writes to a staging directory at the volume root, then moves the finished
file into `raw/<source>/extract_ts=…/`. It never writes directly into a path Auto Loader
reads.

A write that dies half way would otherwise leave a truncated file in a zone that is
immutable by policy and `prevent_destroy` by configuration. That is worse than it sounds:
a truncated last line is a **corrupt** record, and `rescuedDataColumn` explicitly does not
cover those — only type and schema mismatches. It would fail bronze rather than land in
`_rescued_data`, and the only fix would be hand-deleting from a guarded volume.

## 4. Idempotency: at-least-once extract, idempotent silver

Deliberately *not* chasing exactly-once extraction. The watermark lives in a small
`metadata.extract_watermark` Delta table and is committed after a successful write; a run
that dies in between re-lands overlapping rows on the next attempt.

That duplication is absorbed downstream — silver applies AUTO CDC, SCD type 1, one flow per
source. Built 2026-07-29; the key columns are not the same for all three, which is the part
worth stating rather than assuming:

| Silver table | `keys` | `sequence_by` | Why |
|---|---|---|---|
| `events` | `id` | `struct(id, extract_ts)` | identity bigint, never updated — it identifies a source row exactly |
| `chat_messages` | `id` | `struct(id, extract_ts)` | same. **Not** `session_id` — that identifies the conversation, not the turn |
| `chat_sessions` | `session_id` | `struct(started_at, extract_ts)` | text PK, no identity column |

The `extract_ts` in every sequence is a tie-break, and the tie is guaranteed rather than
hypothetical: **a re-landed duplicate carries the same key *and* the same sequence value**,
because it is the same source row observed twice. An earlier version of this table claimed
an identity `id` made a tie impossible; that confuses "unique per source row" with "unique
per landed row", and the whole point of §4 is that those differ.

What the tie costs is bounded and easy to overstate. The copies agree on every column the
source owns, so no analytic number depends on which one wins. They disagree on the four
provenance columns bronze adds — `extract_ts`, `_source_file`, `_source_file_ts`,
`_ingest_ts` — so an arbitrary winner means "which file did this row come from" can answer
differently after a `FULL REFRESH`. Ordering by the observing run makes it the most recent
landing, deterministically. Confirmed empirically at the same time: **AUTO CDC does not
error on a tie** — the first silver update ran over bronze data that already contained the
50-`id` overlap.

Making the extractor simple and the transform idempotent is cheaper and more robust than
making the extractor perfect. SCD type 1 rather than 2 everywhere: a beacon and a chat turn
are immutable facts, so there is no history to keep, and the only "update" that ever
arrives is a re-landing of a row already held.

**Why `id` and not an ingest timestamp.** Both work: re-landed duplicates agree on every
column the source owns, because it is INSERT-only, so whichever copy AUTO CDC keeps, silver
is the same. But `current_timestamp()` is fixed per micro-batch, so its value depends on
which file lands in which batch — safe here, yet it forces a reader to reason about batch
scheduling to see that. `id` is `bigint generated always as identity` and never updated,
so it is monotonic, unique and identical on every replay. Bronze still carries an
`_ingest_ts` column because "when did this row enter the lake" is useful for debugging;
it just isn't what silver sequences on. `chat_sessions` has no identity column and
sequences on `started_at` instead.

`extract_ts` is not an exception to this rule, which is worth being explicit about since it
now appears in all three sequences. It is the *run* that produced the file — a stable
property of the landed path, identical on every replay — where `current_timestamp()` is
fixed per micro-batch and therefore depends on which file landed in which batch. The
objection above is to a value that changes between replays, not to observation time as such.

**A watermark is not exact against out-of-order commits.** Both watermark columns are
stamped when a transaction *starts* — `now()` for `started_at`, and an identity value,
which Postgres allocates at INSERT outside transaction control. Visibility happens at
*commit*. Two overlapping inserts can therefore commit in the opposite order to their
watermark values:

> A opens a transaction and takes `started_at = 09:04:59.8` (or `id = 100`), then stalls
> on a cold function or a pool wait. B opens at `09:05:00.1` (`id = 101`) and commits
> immediately. The extract runs in between: it sees B, not A, and advances the watermark
> to B. A commits a moment later — already *behind* the cursor. A strict `>` never
> returns it again.

The row was not late in time. It was late in *visibility*, and it arrived already behind
a cursor that had moved past it.

`chat_sessions` handles this with the one-hour lookback — an hour covers the worst-case
transaction duration plus clock skew, against a single INSERT that takes milliseconds,
and the only cost of that margin is duplicate rows. `events` and `chat_messages` do not
handle it. An earlier draft of this document called their `id` watermark simply "exact",
which conflated immunity from mutation with immunity from this.

The exposure is small enough to state rather than fear: it needs two overlapping inserts
*and* the extract firing in the millisecond gap between their commits, against ~40 rows a
day and one run a day. **Applied to `events` on 2026-07-29** as `?id=gt.<watermark − 50>`
— the same at-least-once-plus-idempotent-silver bargain this section opens with. The unit
follows the watermark column: 50 *ids* for an identity bigint, one *hour* for
`chat_sessions` because it watermarks on a timestamp.

| Source | Overlap | State |
|---|---|---|
| `events` | 50 ids | in code |
| `chat_messages` | same pattern when built | not built — §9 step 8 |
| `chat_sessions` | one hour on `started_at` | designed, not built |

`chat_messages` has the identical race — same identity sequence, same allocate-at-INSERT
semantics — but far less exposure, because it takes concurrent inserts to trigger and
chat volume is a handful of conversations a week. Overlap size should track insert
*rate*: 50 ids is roughly a day of `events` traffic and several months of chat. It is
kept the same anyway, because the cost is 50 duplicate rows per run either way — the time
span differs, the row count does not — and tuning per source to save nothing is the
incremental cleverness §8 warns against.

It is not quite free, and the cost is operational rather than correctness. Once a
watermark exists the overlap returns rows on **every** run, so:

- a file lands every run, even on a day with no traffic — harmless (silver dedupes,
  ~50 rows is nothing), but the landing zone now has one file per run rather than one
  per run-with-data;
- "how many rows came back" stops meaning "was there anything new". The extract therefore
  reports both, and the phase-2 condition task gates on `new_rows`, not `landed_rows`.
  Gating on `landed_rows` would never skip anything.

Skipping a pipeline update is safe even when the file contains a genuinely late row: an
un-ingested file is not a lost file, and Auto Loader picks it up on the next update.

The honest alternative was to skip the fix entirely and document the race — at this
volume it would very likely never fire. It was taken because the cost above is bounded
and visible, whereas the failure it prevents is silent and permanent.

**Paging runs until an empty page**, rather than stopping on the first short page.
PostgREST caps a response at the server's `db-max-rows`; if that cap is below the
requested page size, a short-page break would end the loop after one page and advance the
watermark. Not data loss — the next run resumes — but a backfill would trickle one page
per day. One extra request per run buys immunity to a server-side setting this repo does
not control.

## 5. Streaming tables vs materialized views

| Layer | Object | Why |
|---|---|---|
| bronze | streaming table (Auto Loader) | append-only, checkpointed, exactly-once file discovery |
| silver rows — typed, production-only, owner-tagged, path parsed, `channel` resolved | streaming table + AUTO CDC | 1:1 with source rows |
| view rollup (dwell max per `view_id`) | **materialized view** | a dwell beacon arrives in a later batch than its page_view — a stateful join in streaming, trivial in a recompute |
| silver KV counters — one row per `(metric, day)` | streaming table + AUTO CDC | every run re-observes the same keys, so the newest observation wins |
| gold visits / bot class / daily / content | **materialized view** | sessionization is `lag` + cumulative sum over a 30-minute gap; burst detection is a window over all history |

The KV row is the one place `extract_ts` carries correctness rather than context.
Everywhere else it is a partition column recording when bytes arrived; here the *same*
key reappears in every snapshot with a *different* value, and the only thing ordering
those observations is when we took them — so silver keys on `(metric, day)` and
sequences on `extract_ts`. Today's key is still climbing and is superseded tomorrow; a
past day's key is already final. A day with no chat has no key at all, so absence means
zero and the daily rollup left-joins off a date spine rather than expecting a row.

**The rule that decides each row of that table: incremental is correct when a row's
answer never changes after it is written; recompute is required when a later row can
change an earlier row's answer.** A raw event is an immutable fact, so bronze and silver
are incremental. Every gold object is a *judgment about a row given its neighbours*, and
the neighbours have not all arrived — a dwell beacon lands in a later batch than its
`page_view`; a late event moves a session boundary on rows already emitted; `burst` looks
at rows before *and* after; `suspected` means "never seen again", which is only decidable
in hindsight.

Note that "streaming table" is a processing model, not a schedule. The pipeline is
TRIGGERED: it wakes, consumes what is new, and shuts the compute down. A streaming table
*is* the incremental mechanism — the alternative is not "incremental", it is hand-rolling
a second offset table and a `MERGE`, which is only done for the Supabase extract because
nothing else was available there.

Full recompute in gold is therefore not a limitation being accepted — it is precisely the
replayability the contract asks for in §2 ("each iteration must be replayable over all
history"). Materialized views also do not commit you to full recompute: Databricks
refreshes one incrementally when the query shape allows and falls back when it does not,
so the decision is delegated rather than given up.

A consequence worth stating: **gold numbers are not immutable.** Loosening the burst
threshold changes last month's visit count. That is the definition improving
retroactively, not a data error, and it is what keeps the whole series comparable.
Immutability lives in the landing zone; gold is the current best interpretation of it.

*Identities* are the exception, and they are held to a stricter rule than the numbers.
`visit_id` is `sha2(session_key ‖ visit_start_ts)`, not a generated id: gold recomputes in
full on every update and `gold.conversations.linked_visit_id` points at it, so a generated
id would renumber every visit on every refresh and silently break that reference. Same
input, same id, every time.

This section decides how gold refreshes. What gold is *shaped* like — five denormalized
materialized views rather than a star schema or a vault — is argued separately in
[`gold-modeling-decision.md`](gold-modeling-decision.md), which also names what would
reverse each call.

### Sessionization has no identity to group by when `ip_hash` is NULL

Written out because the obvious `PARTITION BY ip_hash` is wrong in a way that produces a
plausible-looking answer rather than an error.

`ip_hash` is null whenever the site could not hash the client IP — either no
`x-forwarded-for` header (`astro dev` on localhost, which silver already filters out) **or**
`IP_HASH_SALT` unset in the deployed environment (`api/track.ts` line 199). The second case
produces a genuine production visit with no identity, and grouping on a bare NULL would put
every such stranger in one partition and let the 30-minute rule chain them into a single
enormous fake visit.

The key is therefore `coalesce(ip_hash, 'anon:' || id)`, which makes each hash-less view its
own single-view visit. Over-counting visits is a much better failure than fusing strangers,
and "we cannot group these" is the truthful answer. `never seen again` is likewise forced
false for a null hash: a visitor who cannot be identified cannot be claimed never to have
returned.

Not observed in the history so far — before `id 1854`, a null `ip_hash` correlates 100% with
a null `country`, i.e. all of it is the localhost case. The one `coalesce` is kept anyway
because it costs a line and the alternative failure is silent.

### Bot classification: two changes to contract §5, and a definition it never gave

The contract lists five ordered rules, first match wins. Making them executable needed
three decisions, all of them in `gold_visits.py`.

**1. The order is not flat.** Rules 1–3 fire on evidence that is *present* — a crawler
token, a webdriver flag, a cluster of hits within seconds. Rules 4–5 both turn on whether a
dwell beacon *exists*. But `dwell_seconds`, `view_id`, `bot_name` and `is_webdriver` were
all added by site migration `0005`, so **every beacon before it has no dwell row by
construction**, not because nobody read the page. Applied flat, rule 4 would file the entire
pre-`0005` history — 193 of 215 production page views — as `suspected`, a positive claim the
data cannot support. So an era guard sits *between* the two groups:

```
declared → headless → burst → [no post-0005 signal? → unclassifiable] → suspected → human_likely → unknown
```

Burst still works on old rows, because it needs only `ts`, `ip_hash` and `path`. The era
test is "did any view in this visit carry a column `0005` introduced", not a hardcoded
`id < 1854` — the same fact, expressed as the mechanism rather than as a number copied out
of the data.

**2. The five rules have no fallback.** A visit with two views, a referrer and no dwell
matches none of them. `unknown` is the honest sixth class, and keeping it distinct from
`suspected` is the point: one says "no signal either way", the other says "this looks like a
crawler".

**3. `bot_score` is named in the contract but never defined.** It is **the count of
bot-ward signals that fired, 0–4** — not a probability. There is no labelled data to fit
weights against, and a weighted 0–100 score would dress a guess as a measurement (§8).
`bot_reasons[]` carries the actual evidence, and lists *every* signal that fired rather than
only the one that won the class, because "declared crawler that also arrived in a burst"
says more than the class alone.

**The burst window is 30 seconds and ≥3 distinct hashes.** Contract §5 says "within seconds
of one another" without a number; the traffic review that produced the rule recorded 6 IPs
across FR/DE/PL in 13 seconds and 5 CN mobile IPs in 22 seconds, so 30 is the smallest round
window containing both observed events rather than a number picked for feeling right.

A class is a judgement **as of now**. `suspected` means "never seen again", which is only
decidable in hindsight — a visit from this morning genuinely cannot be assessed. Nothing
special is done about that: gold recomputes in full, so a visitor who returns tomorrow
reclassifies both visits tomorrow. Self-correction is what the materialized view buys, and
it is the same property that makes gold numbers non-immutable above.

## 6. Schema and drift detection

Bronze reads with an **explicitly provided schema** (DDL string mirroring §3 of the
contract) plus `cloudFiles.rescuedDataColumn`. Not inference, not `schemaHints`.

`extract_ts` is declared in that schema as a `STRING` and named in
`cloudFiles.partitionColumns`, rather than left to Hive-partition inference. Bronze also
carries `_metadata.file_path`, which is what lets a suspect row be traced back to the
file it landed in.

### Bronze declares real types, not strings

Decided 2026-07-29, correcting an earlier draft of `implementation-plan.md` that had
silver doing "typed casts from the bronze strings". **`extract_ts` is the only column that
stays a `STRING`**, and for a specific reason — `YYYYMMDDTHHMMSSZ` is path-safe but not
Spark-castable (§2). Every other column takes the type contract §3 gives it: `id BIGINT`,
`ts TIMESTAMP`, `dwell_seconds INT`, `is_webdriver BOOLEAN`.

The exception got over-generalised into a rule, and the rule quietly costs the thing this
section is for. An all-`STRING` bronze cannot detect a type flip: `dwell_seconds: "abc"`
parses as a string, rescues nothing, and casts to `NULL` in silver — the site breaks the
contract, no expectation fires, and the dashboard keeps drawing with a hole in it.
Declared `INT`, the same value lands in `_rescued_data` and silver goes red the same day.
"One rule covers new columns, renames *and* type flips" is only true of a typed bronze.

The risk this took on was that `timestamptz` values arrive with microseconds and a
`+00:00` offset, and if Spark's JSON reader would not parse that shape then every row
rescues and the alarm is red from the first run — the muted-check failure this section
warns about below. Settled empirically rather than argued: the first bronze run over the
already-landed files returned **0 rescued rows across all three sources**, with no null
timestamps.

This does not weaken "bronze lands faithfully": a declared type is not a judgement about
whether a row is *wanted*, it is a statement of what the contract said the column was.
When reality disagrees, the value is preserved in `_rescued_data` rather than dropped.

### Verified 2026-07-29 — how Auto Loader treats a path column

`explorations/partition_check.py`, throwaway fixtures in a scratch path. The fixture rows
deliberately carried no partition field in the body, so any value appearing in the output
could only have come from the directory name.

- **Declared in the schema and named in `cloudFiles.partitionColumns`** → the column
  populates from the path and `_rescued_data` stays null.
- **Present in the path but absent from the schema** → **ignored.** It does not appear in
  the output and it does not land in `_rescued_data`.

The second result is the one that mattered. Had an undeclared path column been rescued,
`no_rescued_fields` would have been red on every row from the first run and the drift
alarm this whole design rests on would have been worthless. It is not — but the flip side
is that an undeclared partition column vanishes *silently* rather than failing, so bronze
must declare every one it wants.

This is also where Auto Loader differs from the batch reader. `spark.read.parquet()` does
Hive partition discovery for free; Auto Loader with an explicit schema surfaces only what
was declared. That convenience comes from inference, which §6 gives up on purpose.

Not tested: whether `cloudFiles.partitionColumns` is load-bearing or whether declaring
the column in the schema is sufficient on its own. Both are set, so it does not matter
here — noted so nobody reads more into the check than it measured.

Rescue is **per field**: a column arriving in an unexpected shape lands in
`_rescued_data` and nulls itself, while the rest of the row lands normally. No row is
ever lost to one bad field.

### Verified 2026-07-29 — what `_rescued_data` actually catches

`explorations/rescue_check.py`, four invented rows in a scratch path against a throwaway
table. One clean row, an `INT` column sent a string, a `BOOLEAN` column sent a string, and
a row carrying a column the schema has never heard of. All nine assertions passed:

- **Both type flips are rescued** — which is the payoff for typing bronze above, and the
  one result that would have been impossible to get from an all-`STRING` schema.
- **The added column is rescued *and its name is preserved* in the payload.** That is what
  makes the retroactive-schema property of §3 real: the bytes are captured, so declaring
  the column later and running `FULL REFRESH` reconstructs history rather than leaving it
  null before the change.
- **Rescue is per field, confirmed rather than assumed** — every row landed, and the
  columns that were not malformed were populated on all four, including the three broken
  ones. One bad field never costs a beacon.
- **The offending column nulls itself** rather than landing a coerced or garbage value.

Deliberately not run against the real landing zone: it is immutable by policy and
`prevent_destroy` by configuration, so a corrupt file landed there would be permanent.

Silver then asserts the contract:

```python
@dp.expect_or_fail("no_rescued_fields", "_rescued_data IS NULL")
```

One rule covers new columns, renames *and* type flips. Plus a few value expectations for
semantic drift that no schema mode can see — `event_type` and `env` enums, `scroll_pct`
between 0 and 100.

Those value checks only *warn*, which makes them worth nothing unless the counts can be read,
and they cannot be read from the CLI: `databricks pipelines list-pipeline-events` strips the
`details` field from every event, so `data_quality.expectations` is simply absent. The
pipeline therefore publishes its event log to `metadata.pipeline_events`, where a violated
expectation is a `SELECT` rather than a tab in the UI (discovered and fixed 2026-07-29). A
check nobody can query is decoration.

**Rejected: `cloudFiles.schemaEvolutionMode = failOnNewColumns`.** It buys exactly one
case over the default (a new column) and that case is the one the source contract calls
normal — "every column is nullable and additive"; migration `0005` added seven at once.
It still misses type drift entirely, and it puts the failure in bronze, where a red
pipeline leaves you with nothing to inspect. Bronze lands faithfully; silver judges.

**`addNewColumns` is not a live option at all** — an earlier draft rejected it on the
grounds that Lakeflow's automatic restart makes evolution silent. True, but beside the
point: `addNewColumns` is the default only when *no* schema is provided, and it is not
permitted when one is. With an explicit schema the default is `none`, which combined with
`rescuedDataColumn` is already the behaviour wanted here. The conclusion stood; the
reasoning was wrong.

### The fix loop when silver goes red

```sql
select _rescued_data, count(*), min(ts), max(ts)
from bronze_events where _rescued_data is not null group by 1;
```

- **Site added a column you want** → add it to the schema, redeploy, `FULL REFRESH`
  bronze so history is reconstructed rather than left null.
- **Type drift (a bug on the site)** → fix is in the site repo. Bronze already
  quarantined the values; already-landed rows stay wrong because the file literally
  contains the bad value.
- **A column you don't care about** → still add it to the schema and ignore it
  downstream. A permanently-red pipeline gets muted, and a muted check is worse than no
  check. Muting often means the contract is wrong and should be relaxed.

## 7. Chat content: metadata only

Message text is **not** replicated into the lake. Gold keeps `session_id` and
`linked_visit_id`, so pulling one transcript is a single PostgREST call — the join is not
severed, reading the text is just made deliberate.

Two loops, different cadence and different consumers:

| | Reading Q&A | Analytics |
|---|---|---|
| Question | what did they ask, where did the bot fail | how many, how long, which channel, what cost |
| Path | `npm run gaps` → Supabase live | this pipeline → gold |
| Cadence | monthly, human-in-the-loop | daily, automated |

**Why:** the site's privacy page promises deletion on request. Metadata keyed by
`session_id` is mechanically deletable; message content spreads by hand into corpus
entries and eval cases, where nothing links back to the session. That copy is the one
that can't be chased.

**How deletion actually works** — an earlier draft said "delete from bronze, rerun,
`VACUUM`", which is wrong: the landing zone is immutable and every layer is rebuilt from
it, so a bronze delete does not survive a replay. Instead the subject is recorded in
`metadata.deletion_requests` and anti-joined in silver. The landed bytes stay untouched
and the deletion survives every `FULL REFRESH`. `subject_type` is generic (`session_id`
or `ip_hash`) because it is genuinely unknown which identifier a request will arrive
with — `session_id` is per-visit and visible to the user, `ip_hash` is stable across
visits but salted server-side and therefore unknowable to the person asking.

Two things the anti-join does not do on its own, both learned while building it
(2026-07-29):

- **Erasure takes effect on a `FULL REFRESH` of silver, not on the next run.** A streaming
  AUTO CDC target only rewrites rows whose key arrives again, so a request recorded after a
  row was written leaves that row in place. The refresh is the operational step erasure
  needs — cheap, repeatable, and it never touches the landed bytes, which is the property
  the previous paragraph is about. The same is true of `owner_traffic`: a newly seeded hash
  re-tags history on the next *full* refresh, not the next update.
- **An `ip_hash`-keyed request has to be resolved to `session_id`s through bronze.** Silver
  cannot do it: by the time the messages are filtered, `silver.chat_sessions` has already
  dropped the row that holds the mapping, so the session would be erased and its turns
  would survive it. `bronze.chat_sessions` still has the pair, which is the whole point of a
  layer that lands faithfully.

### `chat_messages` is the one source that cannot use `select=*`

Every other source is pulled with `select=*` so that the site's column list arrives *in
the data* and any drift surfaces downstream. `chat_messages` has a `content` column, so
`*` would write every message ever typed into an immutable volume on the first run.
It needs an explicit projection: `id, session_id, role, created_at, input_tokens,
output_tokens`. (`chat_sessions` has no content column and is unaffected.)

The cost is that drift detection weakens for that one table, asymmetrically:

- **Renames and removals stay loud** — PostgREST 400s on a `select` naming a column that
  no longer exists, so the extract fails.
- **Additions go silent.** A new column is never requested, never lands, never reaches
  `_rescued_data`, and silver stays green. Worse, the usual fix — add it to the schema,
  `FULL REFRESH`, history reconstructs — *does not work*, because the bytes were never
  landed. The failure flips from loud-and-replayable to silent-and-unrecoverable.

Additions are also the case the contract calls normal ("every column is nullable and
additive"), so the projection needs a substitute for the check it loses.

**PostgREST has no "everything except X" syntax.** `?select=` takes an explicit list or
`*`; there is no exclusion operator. But the rule — *every column of `chat_messages`
except `content`* — can still be made executable rather than documentary, because
PostgREST describes every table's columns in the OpenAPI document at `/rest/v1/`. That
costs one request and never touches a message:

```
columns(chat_messages) from OpenAPI  −  {content}  →  the select list
```

The extract therefore holds a known column set, subtracts the excluded ones to build the
projection, and compares the live set against the known one before fetching anything.

**It fails on an unknown column rather than auto-including it.** Auto-include would make
additions land automatically, which sounds strictly better and is not: a new column may
be content under another name — a system prompt, a raw response, a feedback box — and the
landing zone is precisely where that mistake would persist. Failing closed costs one
bounded gap; auto-including costs rule 4. `content` is kept *in* the known set rather than
simply omitted, so the guard can tell "a column we know and refuse" from "a column we have
never seen".

The residual risk is honest but small: the guard makes drift **loud**, not recoverable —
a column added between two runs is still absent from the file landed in between. It is
recoverable in practice only because the source rows still exist, which holds exactly as
long as `purge_old_chat` stays unscheduled. If that cron is ever enabled, this becomes a
genuine one-way door and the projection must be verified before every run, not after.

### Two contract defects to fix in the site repo — hygiene, not gates

An earlier draft called these blockers for the chat extract. **They are not**, and
treating them as gates was wrong twice over: it held up work that had no dependency on
them, and it pointed attention at a document when the real safeguard is mechanical.

- Defect 2 blocks nothing at all — this section already decided rule 4 wins over contract
  §5. The decision is *made*; fixing the contract stops a future reader building the wrong
  thing.
- Defect 1 does not make the column list unknowable. Migrations `0002`/`0003` are the
  executable truth and the contract is a transcription of them. What protects
  `chat_messages` is the OpenAPI check above, not the prose.

What the contract genuinely buys is a *shared, versioned agreement* between two repos, so
that a column change is a deliberate act on both sides instead of a surprise. Worth
fixing. Not worth waiting for.

1. **§3 of the contract does not document the chat tables at all.** It covers
   `public.events` and the KV counters only, so "the contract owns the column list" is
   currently untrue for chat — the columns above were read out of migrations `0002`,
   `0003` and `0004`.
2. **§5 asks for message content in gold.** `gold_conversations` is specified with
   `first_user_question` and `transcript_md`, which contradicts this section and
   `CLAUDE.md` rule 4. This document is the later decision and rule 4 is binding, so §7
   wins — but leave the contract as written and whoever builds gold will build to it and
   land transcripts.

   **Built 2026-07-30 without them**, so the risk in that last sentence is now historical
   rather than live: `gold.conversations` has `session_id`, turns, tokens and
   `linked_visit_id`, and the file says in its own docstring why the two columns are
   absent. The contract still needs correcting so a *future* reader does not re-add them.

   `cost_usd` is missing from that table too, for a duller reason: nothing in the lake knows
   what a token costs. Doing it properly means a `metadata.model_pricing` table keyed by
   `(provider, model, effective_from)`, so a price change re-applies to history instead of
   silently restating it — the same "a table, not a constant" pattern `owner_traffic` uses.
   Deferred until the number is interesting; `tokens_in` and `tokens_out` are published, so
   it is a multiplication away.

### Derived labels — the reconciliation, not yet

Reversible: `purge_old_chat()` is defined in `0002_chat.sql` but its `cron.schedule` call
is commented out, so it has never run and all history is still in Supabase. A later
backfill remains possible.

The middle option is to land *derived labels* computed at extract time with the text
discarded. **Not yet** — chat volume is currently a handful of conversations a week, and a
topic distribution over three of them is noise. When volume justifies it, the property
that makes a label safe is a **small closed vocabulary**: ten enum values cannot
reconstruct a question, whereas a free-text "summary" is content wearing a costume.

- `topic` — closed enum (`experience | tech_stack | projects | availability |
  compensation | education | visa | contact | other`). The only one needing a model call.
- `hit_gap` — boolean, matched against the bot's own known fallback strings.
  Deterministic, no model, and it answers "where did the bot fail" in aggregate.
- `question_chars`, `n_questions`, `lang` — free, and `lang` matters on a bilingual site.

Land them under their own path, keyed by `(session_id, message_id)`, so the "no content"
guarantee stays *inspectable* — anyone can open the file and see only enums and integers.
This also fixes defect 2 above: replace `first_user_question` with
`first_question_topic`, same analytical question, no transcript in the lake.

One tension to name honestly: contract §2 says "derive at source only what is destroyed
at source", and content is *not* destroyed at source. Deriving at extract time is
therefore normally the wrong place. The mitigation is that unlike the raw IP this is
**re-derivable** — while the Supabase row exists you can re-run the labeller with a better
vocabulary and re-land the file. "Stamped forever" is much softer here than at the edge.

## 8. Sizing, honestly

At ~40 rows a day this is wildly over-sized for the data, and that is fine as long as
it's stated. The justification is that a working medallion over production telemetry you
own — and can therefore discuss freely in an interview — is worth more than a
right-sized script. It is **not load-bearing**: nothing on the live site depends on it,
and it must never become a dependency of anything.

The corollary is a design rule: **don't add incremental cleverness.** `FULL REFRESH` on
the whole pipeline takes seconds and every raw file is still in the Volume, so "fix the
definition, full refresh" is the correct answer to almost every schema question. What
this architecture buys is replayability, not throughput.

## 9. Build order

The strategic order. [`implementation-plan.md`](implementation-plan.md) carries the
task-level detail and current position.

1. ~~**Verify serverless egress**~~ — done 2026-07-28. Supabase and Upstash both reachable
   from serverless with no account verification.
2. ~~Volume + secret scope + `metadata.extract_watermark`~~ — done, plus
   `deletion_requests` and `owner_traffic`.
3. ~~`extract_supabase.py`~~ — done 2026-07-29, and for all three sources rather than
   `events` alone (see step 7). Full history landed; idempotency confirmed by a second run
   that moved no watermark.
4. ~~Bronze streaming tables with the explicit schema~~ — done 2026-07-29. One table per
   source, one shared Auto Loader reader, published to the `bronze` schema by
   fully-qualified name. Rescue confirmed against a deliberately malformed file **in a
   scratch path against a throwaway table, not the real landing zone** — corrupting a zone
   that is immutable by policy and `prevent_destroy` by configuration would mean living
   with it forever or hand-deleting from a guarded volume. Results above under *Verified
   2026-07-29*.
5. ~~**Silver**~~ — done 2026-07-29. All three sources plus the dwell rollup, not events
   alone: AUTO CDC keyed per source (§4), erasure anti-joined (§7), and the production filter
   written as an expectation so the dev-traffic drop count is observable. `edition: ADVANCED`
   was not needed — CDC requires serverless, which `medallion` already is. Every count
   reconciles: 2024 landed rows → 1678 dropped as non-production → 346 passing → 246 after
   AUTO CDC collapsed exactly the 100 duplicates the extract's overlap created.
6. ~~**KV extract**~~ — **built and run 2026-07-30, moved ahead of gold.** Counters are
   documented in contract §3 and independent of everything above. It moved because 4 of
   `gold_daily`'s 12 columns are KV-derived, and the alternative was publishing a table whose
   chat columns were permanently NULL — which on a dashboard reads as "zero chat requests", a
   false claim rather than a missing one.

   **It landed zero rows, and that is the correct answer.** Probed directly on 2026-07-30:
   `PING` returns PONG, `DBSIZE` returns 1, and `SCAN MATCH *` returns an empty set with a
   terminal cursor — i.e. the one key Redis still counts is expired-pending-eviction and
   there are **no live keys at all**. The reason is in contract §1: the counters originally
   carried a 26-hour TTL, and the 60-day TTL that makes this pipeline possible shipped
   *after* the most recent conversation (2026-07-28). Nothing written under the old TTL
   survives, and no chat has happened since.

   **The honest gap:** an empty keyspace cannot prove that the scan *finds* a key when one
   exists. `landed_rows = 0` is therefore consistent with both "working correctly" and "a
   pattern that matches nothing", and the first real chat request is what will separate them.
   The loop shape itself is the part most likely to be wrong — Redis applies `MATCH` after
   fetching a batch, so a keyspace dominated by `chat:rl:*` returns empty batches with a live
   cursor, which is why the loop terminates on the cursor rather than on an empty batch.
   Do **not** settle this by writing a probe key: the landing zone is immutable, so a test
   counter caught by a run in between would be permanent.
7. ~~Chat extracts~~ — **done 2026-07-29, ahead of this order.** `chat_sessions` and
   `chat_messages` were added to the extract alongside `events`. Nothing was ever blocked:
   see §7, *hygiene, not gates*. The step survives only as a record that the original
   sequencing was wrong.
8. **Gold** — sessionization → bot classification → conversations → daily/content. Built
   2026-07-30; five materialized views, `gold.page_views` owning sessionization alone so
   `gold.visits` has only to aggregate it.
9. AI/BI dashboard, then a screenshot back onto the site's project page.

The daily job stayed **manually triggered** until the KV task existed — a partial job should
never run on a schedule. All three tasks exist as of 2026-07-30, so a schedule is now safe
to add.

A note on this list, since it has now been revised twice. Step 7 originally read "chat and
KV extracts, blocked on the two contract defects" — four things lumped into one gate, and
**none** of the four turned out to be blocked. The lesson is not that the doc was careless;
it is that a coarse "blocked" label hides which specific thing is actually stuck, and the
answer to "why is this blocked" should always name a mechanism, not a document.
