"""Bronze mirror of public.events — the landed bytes, and nothing else.

No filtering, no enrichment, no judgement. `env='prod'`, owner tagging, path parsing and
channel resolution all belong in silver, where they can be changed and replayed against
every file ever landed. Bronze exists so that replay has something to read: design.md §6,
"bronze lands faithfully, silver judges".

Append-only. Duplicates from the extract's deliberate 50-id overlap (§4) are expected
here and are removed by silver's AUTO CDC, not by anything in this file.
"""

from pyspark import pipelines as dp

from utilities.landing import landing_stream
from utilities.schemas import EVENTS_SCHEMA

catalog = spark.conf.get("catalog")


@dp.table(
    name=f"{catalog}.bronze.events",
    comment="Append-only mirror of Supabase public.events, one row per landed beacon.",
)
def bronze_events():
    return landing_stream(spark, catalog, "events", EVENTS_SCHEMA)
