"""Silver chat sessions — one row per conversation, metadata only, never its text.

**The key columns are the interesting part of this file.** `chat_sessions` has a
client-generated text primary key and no identity column, so nothing here works the way
`events` does:

- `keys=["session_id"]` — the source's own primary key, and the only stable identifier a
  conversation has.
- `sequence_by=struct(started_at, extract_ts)`. The extract watermarks this source on
  `started_at` with an hour of lookback (design.md §4), so the *same* session row is
  re-landed on every run for an hour and `started_at` is identical in every copy. That is a
  tie on every duplicate the design guarantees will exist — the same situation as `events`,
  which ties on `id` for the same reason, and the tie-break is the same: the most recent run
  that observed the row wins.

`extract_ts` is safe in the sequence in a way an ingest timestamp would not be: it is the
*run* that produced the file, a stable property of the landed path, identical on every
replay, where `current_timestamp()` would depend on which file landed in which micro-batch.
That is the distinction design.md §4 draws when it rejects sequencing on ingest time, and it
is what makes this column acceptable rather than a violation of it.

What a tie actually costs is small and worth stating so the tie-break is not mistaken for
something load-bearing. The copies agree on every column the source owns — it is
INSERT-only, and the session row is written once with turn count and duration derived from
`chat_messages` at read time. They disagree only on the provenance columns bronze adds
(`extract_ts`, `_source_file`, `_source_file_ts`, `_ingest_ts`), so an arbitrary winner
means `_source_file` can name a different landing after a FULL REFRESH. No analytic number
moves either way; this makes the answer the design's rather than Spark's.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.silver import bronze_stream, erased_session_ids, without_erased

catalog = spark.conf.get("catalog")

TARGET = f"{catalog}.silver.chat_sessions"


@dp.temporary_view(name="silver_chat_sessions_prepared")
@dp.expect_or_fail("no_rescued_fields", "_rescued_data IS NULL")
# Neither of these is a rule, and both are warn-only on purpose.
#
# `has_ip_hash` is a *measurement*, not a constraint. `chat_sessions` has no `env` column,
# so unlike events there is no way to tell a local test conversation from a real one except
# by the Vercel edge headers being absent — and nothing has measured how much of that is in
# here. Landing everything and counting is the honest first move; if the number turns out
# to be mostly dev noise this becomes `expect_or_drop`, and a FULL REFRESH applies it to
# all history. Filtering first on an unmeasured guess could quietly empty the table.
#
# `known_provider` reads its vocabulary from migration 0002's own comment. Contract §3 does
# not document the chat tables at all (design.md §7, defect 1), so this is the closest
# thing to a written agreement that exists.
@dp.expect_all(
    {
        "has_ip_hash": "ip_hash IS NOT NULL",
        "known_provider": "provider IS NULL OR provider IN ('deepseek', 'anthropic')",
    }
)
def silver_chat_sessions_prepared():
    sessions = bronze_stream(spark, catalog, "chat_sessions")
    # Covers a request keyed by `ip_hash` as well as one keyed by `session_id` — the
    # resolution happens in bronze, see utilities/silver.py.
    return without_erased(sessions, erased_session_ids(spark, catalog), "session_id")


dp.create_streaming_table(
    name=TARGET,
    comment=(
        "One row per chat session, deduplicated on session_id. Metadata only — message "
        "text never enters the lake."
    ),
)

dp.create_auto_cdc_flow(
    target=TARGET,
    source="silver_chat_sessions_prepared",
    keys=["session_id"],
    sequence_by=F.struct("started_at", "extract_ts"),
    stored_as_scd_type=1,
)
