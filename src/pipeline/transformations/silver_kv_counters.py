"""Silver KV counters — one row per (metric, day), holding the newest observation.

**The only source where `extract_ts` carries correctness rather than context**
(design.md §5). Everywhere else it records when bytes arrived and any two copies of a row
agree on every column that matters. Here the *same* key comes back with a *different*
value on every run — `chat:budget:2026-07-30` is 4 at lunchtime and 11 by midnight — and
the only thing ordering those observations is when we took them.

So the sequence is a plain `extract_ts`, not the `struct(...)` the other three use. Those
need a tie-break because a re-landed duplicate carries the same key *and* the same sequence
value; here one run produces exactly one row per key, so `extract_ts` totally orders the
observations on its own and there is no tie to break.

Two consequences of "today's key is still climbing":

- a row for today is provisional and is overwritten by every later run, which is precisely
  what SCD type 1 does;
- a row for a past day is already final — its key stopped moving at midnight and only waits
  out its TTL.

**Absence means zero, and gold must not read it as a gap.** A counter key is created
lazily by the first chat request of its day, so a day with no chat has no key at all
rather than a key holding 0. `gold.daily` therefore left-joins these rows onto a date
spine and coalesces (design.md §5).

No erasure anti-join, and that is not an omission. These are daily totals with no subject
in them — there is nothing here keyed to a person to erase, which is exactly why the
opt-out estimate can exist at all without a per-visitor record of anyone's privacy choice.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.silver import bronze_stream

catalog = spark.conf.get("catalog")

TARGET = f"{catalog}.silver.kv_counters"

# The two key shapes contract §3 documents. Anchored and with the day spelled out, so a key
# that merely starts the same way cannot be parsed into a plausible-looking wrong row.
BUDGET_KEY = r"^chat:budget:(\d{4}-\d{2}-\d{2})$"
UNLOGGED_KEY = r"^chat:unlogged:(\d{4}-\d{2}-\d{2}):(error|blocked)$"


@dp.temporary_view(name="silver_kv_counters_prepared")
@dp.expect_or_fail("no_rescued_fields", "_rescued_data IS NULL")
# The privacy rule gets a second, independent check. The extract scans an allowlist and
# refuses to write a `chat:rl:` key (extract_kv.py), so this can only fire if that guard was
# edited away — which is the case worth a red pipeline, because a per-visitor key in the
# landing zone is permanent. Cheap here, and unlike the extract's guard this one is applied
# to every file ever landed on every FULL REFRESH.
@dp.expect_or_fail("no_visitor_keys", "key NOT LIKE 'chat:rl:%'")
# A key whose prefix we scan but whose shape we cannot parse — say a new
# `chat:unlogged:<day>:timeout` reason. Dropping keeps silver clean while the event log
# records how many were dropped, which is the same bargain the production filter makes in
# silver.events: a filter that is invisible is a filter nobody notices going wrong.
#
# Note the bytes are not lost. Bronze still holds the key, so teaching this file the new
# shape and running FULL REFRESH recovers the history — the retroactive-schema property
# design.md §3 exists for.
@dp.expect_or_drop("known_metric", "metric IS NOT NULL")
# Warn, not fail. A non-numeric counter would be very strange, but the cast turns it into
# NULL rather than a wrong number, and NULL cannot masquerade as a real count on a
# dashboard — so the honest failure is already contained and a red pipeline would only
# invite muting (design.md §6).
@dp.expect_all({"numeric_value": "value IS NULL OR value RLIKE '^[0-9]+$'"})
def silver_kv_counters_prepared():
    counters = bronze_stream(spark, catalog, "kv_counters")

    budget_day = F.regexp_extract("key", BUDGET_KEY, 1)
    unlogged_day = F.regexp_extract("key", UNLOGGED_KEY, 1)
    # `error` or `blocked` — the reason the request was charged to the budget but never
    # produced a logged turn. regexp_extract returns "" rather than NULL on no match, which
    # is what the != "" tests below are reading.
    unlogged_reason = F.regexp_extract("key", UNLOGGED_KEY, 2)

    return (
        counters
        # Metric names are chosen to match gold.daily's column names exactly, so the pivot
        # there is a lookup rather than a translation table nobody remembers to update.
        .withColumn(
            "metric",
            F.when(budget_day != "", F.lit("chat_requests_kv")).when(
                unlogged_reason != "", F.concat(F.lit("chat_unlogged_"), unlogged_reason)
            ),
        )
        .withColumn(
            "day",
            F.to_date(F.when(budget_day != "", budget_day).when(unlogged_day != "", unlogged_day)),
        )
        # The site builds its key from `new Date().toISOString()`, so the day boundary is
        # UTC. The pipeline runs with spark.sql.session.timeZone = UTC for exactly this
        # reason — see resources/pipeline.yml — so this date and to_date(events.ts) mean
        # the same thing and gold.daily can join them.
        .withColumn("value", F.col("value").cast("bigint"))
    )


dp.create_streaming_table(
    name=TARGET,
    comment=(
        "One row per (metric, day) chat counter, holding the newest observation. "
        "Aggregate totals only — nothing here is keyed to a visitor."
    ),
)

dp.create_auto_cdc_flow(
    target=TARGET,
    source="silver_kv_counters_prepared",
    keys=["metric", "day"],
    sequence_by="extract_ts",
    stored_as_scd_type=1,
)
