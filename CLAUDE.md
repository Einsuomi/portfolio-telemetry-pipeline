# portfolio-telemetry-pipeline — project instructions

A Databricks medallion lakehouse over the production telemetry of
[tongnie.dev](https://tongnie.dev). Built as portfolio and interview material, not as
load-bearing infrastructure.

## Read first

- **Docs are challengeable, not law.** Everything below and everything in `docs/` is the
  best thinking at the time it was written — it may be wrong, outdated, or beaten by a
  better idea. Read it first so you understand *why* a decision was made, then push back
  if you have a real reason: a concrete flaw, a constraint that changed, a simpler design
  that meets the same goal. Say so out loud and let Tong decide — don't silently deviate,
  and don't follow a doc you believe is wrong just because it's written down. Once agreed,
  update the doc so the decision isn't re-litigated later.
- **`docs/design.md`** — the agreed architecture and the reasoning behind it, including
  the alternatives that were rejected and why. Read it before proposing anything; most
  "wouldn't it be simpler to…" questions are already answered there.
- **The source contract** lives in the *site* repo, not this one:
  [`docs/telemetry-gold-schema.md`](https://github.com/Einsuomi/portfolio-website-2026/blob/main/docs/telemetry-gold-schema.md).
  It owns the source columns and the gold table definitions. Locally that repo is at
  `/Users/tong/Desktop/Projects/portfolio-website-v2`.
- Design discussion from 2026-07-28 is also in the site project's memory at
  `~/.claude/projects/-Users-tong-Desktop-Projects-portfolio-website-v2/memory/v2-telemetry-pipeline-design.md`.
  `docs/design.md` supersedes it — if they disagree, the versioned doc wins.

## Two repos, one contract

The site repo and this one share an implicit interface: the column list of
`public.events` and the chat tables. §3 of the contract is the written form; the explicit
Auto Loader schema here is the executable form. They are tied together by the silver
expectation on `_rescued_data` — if the site changes a column without a matching change
here, the pipeline goes red the same day instead of quietly producing a wrong dashboard.

**Changing the source schema is therefore a two-repo change.** Never adapt this repo
silently to a drift you noticed; find out what changed on the site side first.

## Rules — this repo is public

1. **No credentials.** Supabase and Upstash keys live in Databricks secret scopes and are
   referenced by name. The pipeline never needs `IP_HASH_SALT` — hashes arrive
   pre-computed.
2. **No data.** No query results, no sample rows, no dashboard exports, no `_rescued_data`
   payloads pasted into a doc. Commit notebooks in Databricks **source format** (`.py`),
   which stores no cell outputs — the easiest way to leak real telemetry is a committed
   `.ipynb`.
3. **No owner `ip_hash`.** The config table tagging Tong's own traffic is seeded in the
   workspace, never committed.
4. **No chat message content** enters the lake or this repo. See `docs/design.md` §7.

## Git

Follows Tong's global rules: feature branch → PR, Tong merges, never push `main`, no
force-push or destructive actions, and **never stage or commit unless explicitly asked**
— Tong runs `git add` and `git commit` himself. Small, clear commits as checkpoints.

## Working style

- Docs are living, not law — see the first bullet under **Read first**.
- Ask rather than guess. Don't design around an assumption about what Databricks Free
  Edition allows; verify it in a notebook first (build order step 1).
- Don't add incremental cleverness. At ~40 rows a day, `FULL REFRESH` is the right answer
  to almost everything — see `docs/design.md` §8.
