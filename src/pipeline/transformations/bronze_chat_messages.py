"""Bronze mirror of public.chat_messages — every column except `content`.

The one source whose landed files are a projection rather than the whole row. Message
text never enters the lake (CLAUDE.md rule 4, design.md §7); what is kept is enough to
count turns and tokens, and the transcript stays one PostgREST call away for the monthly
human loop.

That projection is enforced upstream in src/extract_supabase.py, not here — this file
could not land `content` even if it wanted to, because the bytes on disk do not contain
it. See utilities/schemas.py for why the column is absent from the schema rather than
declared and dropped.
"""

from pyspark import pipelines as dp

from utilities.landing import landing_stream
from utilities.schemas import CHAT_MESSAGES_SCHEMA

catalog = spark.conf.get("catalog")


@dp.table(
    name=f"{catalog}.bronze.chat_messages",
    comment="Append-only mirror of Supabase public.chat_messages, excluding the content column.",
)
def bronze_chat_messages():
    return landing_stream(spark, catalog, "chat_messages", CHAT_MESSAGES_SCHEMA)
