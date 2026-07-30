"""Bronze mirror of the Upstash counter snapshots — one row per key, per observation.

Unlike the three Supabase mirrors this table is not append-only in the "new rows only"
sense. Every run re-observes every key that still exists, so the *same* key appears once
per extract run with whatever value it held at that moment. That is the point rather than
a defect: a counter's value is a moving quantity, and this table is its history.

Silver collapses those observations to one row per `(metric, day)` by keeping the newest,
so the growth here is bounded by runs x live keys and nothing downstream sees duplicates.
"""

from pyspark import pipelines as dp

from utilities.landing import landing_stream
from utilities.schemas import KV_COUNTERS_SCHEMA

catalog = spark.conf.get("catalog")


@dp.table(
    name=f"{catalog}.bronze.kv_counters",
    comment=(
        "Append-only mirror of the Upstash chat counter keys, one row per key per "
        "extract run. Aggregate counts only — no per-visitor keys are ever scanned."
    ),
)
def bronze_kv_counters():
    return landing_stream(spark, catalog, "kv", KV_COUNTERS_SCHEMA)
