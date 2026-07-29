"""Silver chat messages — one row per turn, tokens and role only, never content.

Key columns follow `events`, not `chat_sessions`: `id` is
`bigint generated always as identity`, so `keys=["id"]` identifies a turn exactly, and
`extract_ts` follows it in the sequence for the same reason it does there — duplicates of
one row share the same `id`, so every one of them ties, and the tie-break decides which
landing's provenance columns survive. **`session_id` is deliberately not a key** — it
identifies the conversation, not the turn, and keying on it would keep one message per
session and throw the rest away.

Erasure is the one thing here that is not a copy of `events`. This table has no `ip_hash`,
so a request keyed by one has to be resolved through `bronze.chat_sessions` — see
`erased_session_ids` in utilities/silver.py. Resolving it through *silver* would be wrong:
by then the session row is already erased, and the messages would survive their session.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.silver import bronze_stream, erased_session_ids, without_erased

catalog = spark.conf.get("catalog")

TARGET = f"{catalog}.silver.chat_messages"


@dp.temporary_view(name="silver_chat_messages_prepared")
@dp.expect_or_fail("no_rescued_fields", "_rescued_data IS NULL")
# `content` must never appear, and this is the belt to the extract's braces: the projection
# in src/extract_supabase.py means the bytes on disk do not contain the column, and if it
# ever did land it would arrive in `_rescued_data` — content in the lake by the back door.
# The expectation above is what turns that into a red pipeline (CLAUDE.md rule 4).
#
# `role` is `'user' | 'assistant'` per migration 0002. Warn rather than fail: a new role
# (a `system` or `tool` turn) is an additive change on the site, not corruption here.
@dp.expect_all(
    {
        "known_role": "role IN ('user', 'assistant')",
        "token_counts_not_negative": (
            "(input_tokens IS NULL OR input_tokens >= 0) AND "
            "(output_tokens IS NULL OR output_tokens >= 0)"
        ),
    }
)
def silver_chat_messages_prepared():
    messages = bronze_stream(spark, catalog, "chat_messages")
    return without_erased(messages, erased_session_ids(spark, catalog), "session_id")


dp.create_streaming_table(
    name=TARGET,
    comment=(
        "One row per chat turn, deduplicated on id. Role, timestamps and token counts "
        "only — no message content."
    ),
)

dp.create_auto_cdc_flow(
    target=TARGET,
    source="silver_chat_messages_prepared",
    keys=["id"],
    sequence_by=F.struct("id", "extract_ts"),
    stored_as_scd_type=1,
)
