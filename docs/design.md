# Design: Supabase → Databricks medallion

**Status:** agreed 2026-07-28, not yet built.
**Source contract:** [`docs/telemetry-gold-schema.md`](https://github.com/Einsuomi/portfolio-website-2026/blob/main/docs/telemetry-gold-schema.md)
in the site repo. That document owns the source schema and the gold table definitions;
this one owns how the pipeline gets from one to the other.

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
├── task 1  extract_supabase.py  → /Volumes/tel/landing/{events,chat_sessions,chat_messages}/dt=YYYY-MM-DD/*.ndjson
├── task 2  extract_kv.py        → /Volumes/tel/landing/kv/dt=YYYY-MM-DD/counters.json
└── task 3  pipeline update      → bronze → silver → gold
```

Extraction runs as a task inside the same job — not GitHub Actions, not an external
host. One platform, one bundle, secrets in a Databricks scope.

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

## 4. Idempotency: at-least-once extract, idempotent silver

Deliberately *not* chasing exactly-once extraction. The watermark lives in a small
`ops.extract_watermark` Delta table and is committed after a successful write; a run that
dies in between re-lands overlapping rows on the next attempt.

That duplication is absorbed downstream — silver applies AUTO CDC
(`keys=["id"]`, `sequence_by="_ingest_ts"`, SCD type 1). Making the extractor simple and
the transform idempotent is cheaper and more robust than making the extractor perfect.

## 5. Streaming tables vs materialized views

| Layer | Object | Why |
|---|---|---|
| bronze | streaming table (Auto Loader) | append-only, checkpointed, exactly-once file discovery |
| silver rows — typed, `env='prod'`, owner-tagged, path parsed, `channel` resolved | streaming table + AUTO CDC | 1:1 with source rows |
| view rollup (dwell max per `view_id`) | **materialized view** | a dwell beacon arrives in a later batch than its page_view — a stateful join in streaming, trivial in a recompute |
| gold visits / bot class / daily / content | **materialized view** | sessionization is `lag` + cumulative sum over a 30-minute gap; burst detection is a window over all history |

Full recompute in gold is not a limitation being accepted — it is precisely the
replayability the contract asks for in §2 ("each iteration must be replayable over all
history"). It also means **deletion only ever has to touch bronze**: silver and gold
regenerate without the deleted rows.

## 6. Schema and drift detection

Bronze reads with an **explicitly provided schema** (DDL string mirroring §3 of the
contract) plus `cloudFiles.rescuedDataColumn`. Not inference, not `schemaHints`.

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

**Rejected: the default `addNewColumns`.** In Lakeflow the restart is automatic, so
evolution is effectively silent — which is the wrong behaviour when the change was a
mistake. A renamed column would go null and the dashboard would quietly flatline.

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
`session_id` is mechanically deletable — delete from bronze, rerun, `VACUUM`. Message
content spreads by hand into corpus entries and eval cases, where nothing links back to
the session. That copy is the one that can't be chased.

Reversible: `purge_old_chat()` is defined in `0002_chat.sql` but its `cron.schedule` call
is commented out, so it has never run and all history is still in Supabase. A later
backfill remains possible. A future middle option is to replicate *derived* labels
(intent, question length, whether the answer hit a known gap) computed at extract time
with the text discarded — topic trends in gold, still zero transcripts stored.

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

1. **Verify serverless egress** — a notebook doing `requests.get()` against Supabase and
   Upstash. Free Edition is serverless-only; this proves or kills the design in 30
   seconds. Nothing else gets designed around it until this passes.
2. Volume + secret scope + `ops.extract_watermark`.
3. `extract_supabase.py` for `events` only — smallest end-to-end slice.
4. Bronze streaming table with the explicit schema; confirm rescue behaves as expected by
   deliberately landing a malformed file.
5. Silver for events (+ expectations), then the view rollup.
6. Gold: sessionization → bot classification → daily/content.
7. Chat and KV extracts.
8. AI/BI dashboard, then a screenshot back onto the site's project page.
