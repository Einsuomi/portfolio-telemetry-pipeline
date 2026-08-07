# Why gold is denormalized, not a star schema and not a vault

`design.md` argues every other choice in this pipeline against the alternative it beat —
NDJSON over Parquet, at-least-once extraction over exactly-once, expectations in silver
rather than bronze, streaming tables against materialized views. The one choice it never
argued is the shape of the serving layer, which left the most obvious question about this
repo unanswered: *the other data platform in this portfolio ends in a conformed star
schema — why doesn't this one?*

This document answers it. Nothing here changes the code; it records a decision that was
made implicitly and is worth making explicit, including the conditions under which it
should be reversed.

## 1. The decision

Gold is five denormalized materialized views — `page_views`, `visits`, `conversations`,
`daily`, `content` — each recomputed in full on every update. There are no dimension
tables, no surrogate keys, no hubs, links or satellites.

There *is* a grain hierarchy, and it is deliberate: `gold.page_views` is the atomic fact at
view grain and owns sessionization; `gold.visits` aggregates it to visit grain;
`gold.daily` and `gold.content` are summaries over both. `gold.conversations` sits at
session grain and references `gold.visits` through `linked_visit_id`. The structure a
dimensional model would give is largely present. What is absent is the normalization.

## 2. What the workload actually is

Every argument below follows from five facts, so they are stated first:

| | |
|---|---|
| Source systems | **One** — Supabase Postgres (`events`, `chat_sessions`, `chat_messages`), plus an Upstash counter keyspace that is a metric snapshot, not an entity source |
| Volume | ~40 production rows/day. All-time: 2,024 rows landed → 346 production → 246 `silver.events` after dedupe → 216 `gold.page_views` across 106 visits |
| Mutability | Append-only beacons. No mutable business entity, no update-in-place, no cross-system key conflict — there is no second system to conflict with |
| Consumers | One AI/BI dashboard and ad-hoc SQL, by one person |
| Refresh | `FULL REFRESH` over all history takes seconds |

The last row is what removes performance from the argument entirely. Every option here is
instant. So the decision is made on **maintenance cost and honesty of representation**, not
on query time — and saying that plainly is more useful than a benchmark that would show
three identical numbers.

## 3. Kimball star schema — evaluated, rejected

### The shape it would take

It is a short walk from here, which is why it deserves a real answer rather than a
dismissal. `fact_page_view` at view grain, `fact_chat_session` at session grain, and
`dim_date`, `dim_content`, `dim_channel`, `dim_geo`, `dim_device` conformed across both.
`gold.page_views` and `gold.conversations` are already those two facts with their
dimensions folded in.

### Why not

**The dimensions have no depth to normalize.** `device`, `country`, `channel`,
`content_type` and `content_slug` are single-column attributes with no attributes of their
own — there is nothing to put in the dimension table beside the value already sitting on
the fact row. They are not dimensions in the Kimball sense, which are slowly-changing
descriptive hierarchies worth isolating; they are labels. Extracting them buys a join and a
key per column and gives back nothing: no storage saved worth counting, no hierarchy to
drill, no descriptive field that the fact row does not already carry.

**The two things a star schema is actually for are both already satisfied.** It amortizes
scan cost on facts large enough for the scan to matter — 216 rows is not that. And it
conforms dimensions so that two facts can be filtered and joined consistently — but the
conformance that matters here is *`visit_id`*, and `gold.conversations` already carries it
as a foreign key into `gold.visits`. The shared key exists; it simply isn't wrapped in a
dimension table.

**Surrogate keys would fight full recompute.** Gold rebuilds entirely on every update. A
generated dimension key would renumber on each refresh and break any reference held across
tables — the same trap `design.md` §5 documents for `visit_id`, which is a deterministic
hash for exactly this reason. Dimension keys would have to be natural or hashed too, at
which point the dimension table is a distinct-value list with a hash column, and the
argument for its existence has thinned to convention.

### What would flip this

A third fact grain, or a dimension that acquires real descriptive attributes. If
`dim_content` grew to carry publish date, topic tags, word count and a canonical title —
attributes that belong to the content rather than to a view of it — then repeating them on
every row starts to lie, because two rows could disagree about the same slug. That is the
point at which a dimension table stops being ceremony and starts being the truth-holder.
`gold.content` is the table that would become a dimension, and it already exists.

## 4. Data Vault 2.0 — evaluated, rejected

### What it is for

Data Vault solves four problems, and it is worth naming them precisely because the pattern
is often adopted for the aesthetics of hub-link-satellite rather than for the problems:

1. **Integration across multiple source systems** whose business keys disagree.
2. **Auditability of assertion** — recording not what is true, but what each source claimed
   and when it claimed it.
3. **Parallel, independent loads**, since hash-derived keys let every table load without
   waiting on a lookup.
4. **Schema agility** under sources that change shape often, by adding a satellite rather
   than altering a table.

### The shape it would take

`hub_visitor` (`ip_hash`), `hub_visit`, `hub_page_view`, `hub_content`, `hub_chat_session`;
`link_visit_view`, `link_visit_session`, `link_view_content`; `sat_view_details`,
`sat_visit_classification`, `sat_session_details`, `sat_content_details` — around twelve
tables, plus PIT and bridge tables before anything is queryable, replacing five.

### Why not

**One source system.** Every problem in the list above except (2) first appears at source
number two. There is no key to reconcile, because there is no second system asserting its
own identity for the same visitor. `hub_visitor` would be a distinct list of hashes drawn
from the only place hashes come from.

**The audit guarantee is already held, and held better.** This pipeline's system of record
is the immutable NDJSON landing zone, partitioned `extract_ts=…`, holding every byte ever
received. That is a stronger audit trail than a raw vault: it is the source's own bytes,
before typing, before parsing, before any interpretation this repo imposed. A raw vault
would be a *second* copy of the same history, one step further from the source and lossier
for it. Paying twelve tables for a weaker version of a guarantee already in hand is the
clearest argument against.

**Insert-only satellites contradict the rule the whole design rests on.** `design.md` §5:

> **gold numbers are not immutable.** Loosening the burst threshold changes last month's
> visit count. That is the definition improving retroactively, not a data error, and it is
> what keeps the whole series comparable. Immutability lives in the landing zone; gold is
> the current best interpretation of it.

A satellite historizes: it preserves what was believed at load time, forever. Applied to
`sat_visit_classification`, that means storing every revision of a bot score that is
*designed* to be revised, and inviting the reader to treat superseded guesses as history.
The alternative — recompute the satellite in full — is a satellite in name only, at which
point it does nothing the materialized view does not.

The two patterns are answering different questions. Data Vault preserves *what was
asserted*. This pipeline preserves *what was received* and recomputes *what it means*. Both
are defensible; they are not compatible in the same layer.

**Cost against consumer.** Twelve tables and hash-key management over forty rows a day, for
one reader. Any of the four problems above would justify it. None of them is present.

### The part that was kept

Data Vault's most portable idea is here already, without the topology: **`visit_id` is
`sha2(session_key ‖ visit_start_ts)`** — a deterministic hash of the business key rather
than a generated surrogate. It is used for the same reason Data Vault uses hash keys: an
identity that is stable across independent, order-free recomputation. `gold.conversations`
can point at a visit that will be rebuilt from scratch tomorrow and still resolve.

That is the honest relationship between this design and Data Vault. The technique earned
its place on its merits; the table topology did not.

### What would flip this

A second telemetry source carrying its own visitor identity — a newsletter platform, a
second site, an analytics vendor — whose visitors must be resolved against these. At that
point `hub_visitor` stops being a distinct-value list and becomes the place two disagreeing
identity schemes are reconciled, which is the job it was invented for. That, not scale, is
the trigger. Volume alone would never justify it here; another source might, at any volume.

## 5. Provenance, stated

The Data Vault reasoning above comes from one project on a Data-Vault-centric warehouse
automation platform, at analyst level, over about five months in 2023 — enough to have
loaded hubs, links and satellites and watched the model behave, not enough to claim having
architected one. It is stated because the argument in §4 should be read at the weight it
was earned: a considered rejection informed by real exposure, not a design authored from
the pattern's own literature.

## 6. The short version

> Medallion for the layering, denormalized wide materialized views for serving, and full
> recompute instead of historization — because there is one source, no key to reconcile,
> and a classification that has to stay revisable. A star schema is what I would add at a
> dimension with real attributes; a Data Vault at a second source system. The hash business
> key I took from Data Vault anyway, because it is what makes full recompute safe.

## Related

- [`design.md`](design.md) §5 — incremental versus recompute, and why every gold object is
  a judgement about a row given its neighbours
- [`design.md`](design.md) §3 — the landing zone as system of record, which is what makes a
  raw vault redundant here
- [`design.md`](design.md) §8 — sizing, stated honestly
