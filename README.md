# portfolio-telemetry-pipeline

A medallion lakehouse over the real production telemetry of
[tongnie.dev](https://tongnie.dev) — Supabase (Postgres) → Unity Catalog Volume →
Auto Loader bronze → silver → gold, orchestrated as a Databricks Lakeflow job and
deployed as an asset bundle.

Status: **built and running.** The daily job lands, refines and publishes on a 02:00 UTC
schedule with a morning digest and failure alerting; bronze, silver and all five gold
tables are live and reconciled. Outstanding: the AI/BI dashboard (`design.md` §9 step 9).

## Why it exists

The site collects page-view, dwell and chat telemetry that can answer real questions —
is a recruiter reading or is that a crawler, which link produced the visit, what does
the assistant cost — but Supabase can only store the rows, not resolve them. This is
the pipeline that turns them into answers.

It is deliberately over-sized for the data (~40 production rows a day). The
justification is that a working medallion over production telemetry you own, and can
therefore discuss freely, is worth more than a right-sized script. It is **not**
load-bearing: nothing on the live site depends on it.

## The contract

The source schema is owned by the site repo, not this one:

- Contract: [`docs/telemetry-gold-schema.md`](https://github.com/Einsuomi/portfolio-website-2026/blob/main/docs/telemetry-gold-schema.md)
- Governing rule: *derive at source only what is destroyed at source, everything else
  downstream* — so bot heuristics, sessionization and channel resolution live here,
  where they can be replayed over all history.

§3 of that document is mirrored here as an explicit Auto Loader schema. The two copies
are tied together by a silver expectation on `_rescued_data`: if the site adds, renames
or retypes a column without a matching change here, the pipeline goes red the same day
instead of quietly producing a wrong dashboard.

## Rules for this repo (it is public)

1. **No credentials.** Supabase and Upstash keys live in Databricks secret scopes and
   are referenced by name. Nothing but names in the code.
2. **No data.** No query results, no sample rows, no dashboard exports. Notebooks are
   committed in Databricks source format (`.py`), which stores no cell outputs — that is
   the single easiest way to leak real telemetry into a public repo.
3. **No owner `ip_hash`.** The config table that tags the site owner's own traffic is
   seeded in the workspace, never committed. It is a salted hash of a real IP, and an
   IPv4 address has little enough entropy to be worth keeping out of a public diff.

## Layout

```
src/          extract tasks (Supabase PostgREST → Volume) + pipeline definitions
resources/    Lakeflow job + pipeline YAML
docs/         design, implementation log, modeling decision
databricks.yml
```

## Design documents

- [`docs/design.md`](docs/design.md) — the architecture and the reasoning behind each
  choice: why files instead of a direct read, at-least-once extract against idempotent
  silver, streaming tables against materialized views, drift detection, chat-content policy.
- [`docs/gold-modeling-decision.md`](docs/gold-modeling-decision.md) — why the serving
  layer is denormalized rather than a star schema or a Data Vault, and the conditions that
  would reverse each call.
- [`docs/implementation-plan.md`](docs/implementation-plan.md) — phase-by-phase build log
  and current position.
