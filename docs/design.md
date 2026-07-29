# Design: Supabase → Databricks medallion

**Status:** agreed 2026-07-28, revised 2026-07-29 against what was actually built and
verified. Unity Catalog objects and the `events` extract exist; bronze onward does not.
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
  watermark is therefore *exact*, not approximate. No CDC, no logical replication, no
  Lakeflow Connect connector needed.
- `public.chat_sessions` has a text primary key and no identity column. Watermark on
  `started_at` with a one-hour lookback, dedupe on `session_id` downstream.
- The KV counters (Upstash) are not in Postgres at all. Separate REST extract, 60-day
  TTL, so any run inside that window catches every daily key.
- Volume is ~40 production rows a day. This architecture is deliberately over-sized;
  see §7.

## 2. Shape

```
Lakeflow job (daily, TRIGGERED — never continuous)
├── task 1  extract_supabase.py  → /Volumes/portfolio_website/landing/raw/{events,chat_sessions,chat_messages}/extract_dt=YYYY-MM-DD/*.ndjson
├── task 2  extract_kv.py        → /Volumes/portfolio_website/landing/raw/kv/extract_dt=YYYY-MM-DD/counters.json
└── task 3  pipeline update      → bronze → silver → gold
```

Extraction runs as a task inside the same job — not GitHub Actions, not an external
host. One platform, one bundle, secrets in a Databricks scope.

Catalog `portfolio_website`; schemas `landing`, `metadata`, `bronze`, `silver`, `gold`;
one volume `raw` under `landing` with a subdirectory per source. **One pipeline publishes
to all three medallion schemas** — verified 2026-07-29: the default publishing mode
accepts fully-qualified dataset names (`@dp.table(name="catalog.schema.table")`), so the
Free Edition "one active pipeline per type" limit does not force a single flat schema.

`extract_dt` is the extract *run* date — when bytes arrived — not an event timestamp.
The distinction is what makes a replay reproducible, so the column is named for it rather
than the ambiguous `dt`.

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
file into `raw/<source>/extract_dt=…/`. It never writes directly into a path Auto Loader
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

That duplication is absorbed downstream — silver applies AUTO CDC (`keys=["id"]`,
`sequence_by="id"`, SCD type 1). Making the extractor simple and the transform idempotent
is cheaper and more robust than making the extractor perfect.

**Why `id` and not an ingest timestamp.** Both work: re-landed duplicates are
byte-identical because the source is INSERT-only, so whichever copy AUTO CDC keeps, silver
is the same. But `current_timestamp()` is fixed per micro-batch, so its value depends on
which file lands in which batch — safe here, yet it forces a reader to reason about batch
scheduling to see that. `id` is `bigint generated always as identity` and never updated,
so it is monotonic, unique and identical on every replay. Bronze still carries an
`_ingest_ts` column because "when did this row enter the lake" is useful for debugging;
it just isn't what silver sequences on. `chat_sessions` has no identity column and
sequences on `started_at` instead.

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
| silver rows — typed, `env='prod'`, owner-tagged, path parsed, `channel` resolved | streaming table + AUTO CDC | 1:1 with source rows |
| view rollup (dwell max per `view_id`) | **materialized view** | a dwell beacon arrives in a later batch than its page_view — a stateful join in streaming, trivial in a recompute |
| gold visits / bot class / daily / content | **materialized view** | sessionization is `lag` + cumulative sum over a 30-minute gap; burst detection is a window over all history |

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

## 6. Schema and drift detection

Bronze reads with an **explicitly provided schema** (DDL string mirroring §3 of the
contract) plus `cloudFiles.rescuedDataColumn`. Not inference, not `schemaHints`.

`extract_dt` is declared in that schema as a `DATE` and named in
`cloudFiles.partitionColumns`, rather than left to Hive-partition inference. Bronze also
carries `_metadata.file_path`, which is what lets a suspect row be traced back to the
file it landed in.

Rescue is **per field**: a column arriving in an unexpected shape lands in
`_rescued_data` and nulls itself, while the rest of the row lands normally. No row is
ever lost to one bad field.

Silver then asserts the contract:

```python
@dlt.expect_or_fail("no_rescued_fields", "_rescued_data IS NULL")
```

One rule covers new columns, renames *and* type flips. Plus a few value expectations for
semantic drift that no schema mode can see — `event_type` and `env` enums, `scroll_pct`
between 0 and 100.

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
additive"). So the projection needs a substitute for the check it loses: state the rule
in the contract as *"every column of `chat_messages` except `content`"*, and preferably
add a mechanical check — PostgREST serves an OpenAPI description at `/rest/v1/` listing
every table's columns, so the extract can compare that column set against a known list
and fail on drift without ever requesting the text. Verify the response shape in a
notebook before relying on it.

### Two contract defects to fix in the site repo

Both block the chat extract; neither blocks `events`.

1. **§3 of the contract does not document the chat tables at all.** It covers
   `public.events` and the KV counters only, so "the contract owns the column list" is
   currently untrue for chat — the columns above were read out of migrations `0002`,
   `0003` and `0004`.
2. **§5 asks for message content in gold.** `gold_conversations` is specified with
   `first_user_question` and `transcript_md`, which contradicts this section and
   `CLAUDE.md` rule 4. This document is the later decision and rule 4 is binding, so §7
   wins — but leave the contract as written and whoever builds gold will build to it and
   land transcripts.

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
3. `extract_supabase.py` for `events` only — smallest end-to-end slice. **Written, never
   run.**
4. Bronze streaming table with the explicit schema; confirm rescue behaves as expected by
   deliberately landing a malformed file — **in a scratch path against a throwaway table,
   not the real landing zone.** Deliberately corrupting a zone that is immutable by policy
   and `prevent_destroy` by configuration means living with it forever or hand-deleting
   from a guarded volume.
5. Silver for events (+ expectations), then the view rollup.
6. Gold: sessionization → bot classification → daily/content.
7. Chat and KV extracts. Blocked on the two contract defects in §7.
8. AI/BI dashboard, then a screenshot back onto the site's project page.

The daily job stays **manually triggered** until step 7 lands — a partial job should never
run on a schedule.
