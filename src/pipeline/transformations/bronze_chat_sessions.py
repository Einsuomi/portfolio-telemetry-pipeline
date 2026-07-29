"""Bronze mirror of public.chat_sessions — metadata about a conversation, never its text.

One row per chat session. Turn counts and durations are derived from chat_messages at
read time rather than stored here, which is how the source models it too.

The extract watermarks this source on `started_at` with an hour of lookback rather than
on an id, because the primary key is a client-generated uuid with nothing monotonic about
it (design.md §4). That produces overlapping rows every run; silver dedupes on
`session_id`.
"""

from pyspark import pipelines as dp

from utilities.landing import landing_stream
from utilities.schemas import CHAT_SESSIONS_SCHEMA

catalog = spark.conf.get("catalog")


@dp.table(
    name=f"{catalog}.bronze.chat_sessions",
    comment="Append-only mirror of Supabase public.chat_sessions. Metadata only, no message text.",
)
def bronze_chat_sessions():
    return landing_stream(spark, catalog, "chat_sessions", CHAT_SESSIONS_SCHEMA)
