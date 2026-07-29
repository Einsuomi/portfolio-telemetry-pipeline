"""Explicit bronze schemas, one constant per landed source.

Mirrors §3 of the source contract, which lives in the site repo — this is the executable
half of the two-repo agreement described in CLAUDE.md. Auto Loader reads with these
rather than inferring, because inference re-types a column whenever a day's rows happen
to be all null, and a schema that moves on its own cannot detect drift.

Two columns are ours rather than the contract's:

- ``extract_ts`` — the landing partition value: which extract *run* produced the file.
  Declared STRING because ``YYYYMMDDTHHMMSSZ`` is path-safe but not Spark-castable, so
  silver does the ``to_timestamp``. It has to be declared at all because a partition
  column absent from an explicit schema is ignored *silently* — verified 2026-07-29,
  design.md §6.
- ``_rescued_data`` — everything that did not fit the declaration. Silver fails hard when
  it is non-null, which makes this column the drift alarm the whole design rests on.

**Types are real types, not strings.** A STRING column swallows a type flip without a
sound: ``dwell_seconds: "abc"`` would parse happily, rescue nothing, and cast to NULL in
silver, so the site could break the contract and every dashboard would keep working with
quietly missing numbers. Declared INT, the same value lands in ``_rescued_data`` and
silver goes red the same day. ``extract_ts`` is the one deliberate exception above.
"""

# public.events — contract §3, in the order that section lists them.
EVENTS_SCHEMA = """
  id BIGINT,
  ts TIMESTAMP,
  event_type STRING,
  path STRING,
  referrer STRING,
  country STRING,
  device STRING,
  ip_hash STRING,
  view_id STRING,
  dwell_seconds INT,
  scroll_pct INT,
  section STRING,
  bot_name STRING,
  is_webdriver BOOLEAN,
  src STRING,
  env STRING,
  extract_ts STRING,
  _rescued_data STRING
"""

# public.chat_sessions — read out of migration 0002, not the contract: contract §3 does
# not document the chat tables at all (design.md §7, defect 1). No identity column, so
# session_id is the key and started_at is what the extract watermarks on.
CHAT_SESSIONS_SCHEMA = """
  session_id STRING,
  started_at TIMESTAMP,
  audience STRING,
  country STRING,
  device STRING,
  ip_hash STRING,
  model STRING,
  opened_from STRING,
  provider STRING,
  extract_ts STRING,
  _rescued_data STRING
"""

# public.chat_messages — migrations 0002/0003, same caveat as above.
#
# `content` is deliberately absent, and absent is not the same as excluded: the extract
# never requests it, so it is not in the landed bytes to be declared. Declaring it would
# be worse than pointless — it would state that this pipeline expects message text.
#
# Worth knowing what the absence implies. Unlike a partition column, an undeclared field
# in the file *body* is rescued rather than ignored, so if `content` ever did land it
# would arrive here inside `_rescued_data` — content in the lake by the back door. What
# prevents that is upstream: the OpenAPI column guard in src/extract_supabase.py fails
# closed on an unknown column rather than landing it. See design.md §7 and CLAUDE.md
# rule 4.
CHAT_MESSAGES_SCHEMA = """
  id BIGINT,
  session_id STRING,
  role STRING,
  created_at TIMESTAMP,
  input_tokens INT,
  output_tokens INT,
  extract_ts STRING,
  _rescued_data STRING
"""
