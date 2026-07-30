"""Gold visits — one row per sessionized visit, with a bot judgement attached.

Sessionization already happened in `gold.page_views`; this file aggregates it and answers
the question the whole pipeline exists for: **was that a person?**

Contract §5 gives five ordered rules, first match wins. Two things had to change to make
them executable, and both are recorded in design.md §5 rather than being silent:

**1. The order is not flat — rules 1-3 are positive evidence, rules 4-5 read an absence.**
`declared`, `headless` and `burst` fire on something that is *present* (a crawler token, a
webdriver flag, a cluster of hits in seconds). `suspected` and `human_likely` both turn on
whether a dwell beacon exists. But `dwell_seconds`, `view_id`, `bot_name` and
`is_webdriver` were all added by site migration 0005, so **every beacon before it has no
dwell row by construction** — not because nobody read the page. Applied flat, rule 4 would
file the entire pre-0005 history as `suspected`, which is a positive claim the data cannot
support. So the era guard sits between the two groups: burst and the declared flags still
work on old rows, and the absence-based rules do not run where absence means nothing.

**2. The five rules have no fallback.** A visit with two views, a referrer and no dwell
matches none of them. `unknown` is the honest sixth class, and keeping it distinct from
`suspected` matters: one says "no signal either way", the other says "this looks like a
crawler".

`bot_score` is deliberately *not* a probability. There is no labelled data to fit one
against, and inventing weights would dress a guess as a measurement — design.md §8 on not
adding cleverness. It is the count of bot-ward signals that fired, 0-4, so it sorts a
dashboard without claiming more than it knows; `bot_reasons` carries the actual evidence.

**A class is a judgement as of now, and is allowed to change.** `suspected` means "never
seen again", which is only decidable in hindsight — a visit from this morning genuinely
cannot be assessed yet. Nothing special is done about that: gold recomputes in full, so a
visitor who returns tomorrow reclassifies both visits tomorrow. That self-correction is
what the materialized view buys.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.gold import BURST_MIN_DISTINCT_HASHES, BURST_WINDOW_SECONDS

catalog = spark.conf.get("catalog")


@dp.materialized_view(
    name=f"{catalog}.gold.visits",
    comment=(
        "One row per visit (same ip_hash, 30-minute inactivity gap), with an ordered bot "
        "classification. Re-runnable: the rules can be re-tuned and replayed over all "
        "history."
    ),
)
def gold_visits():
    views = spark.read.table(f"{catalog}.gold.page_views")

    ts_seconds = F.col("ts").cast("long")

    # Rule 3a — three or more distinct visitors hitting inside the burst window. Deliberately
    # unpartitioned: a burst is a *coordinated* event across different ip_hash values, so the
    # window has to see every view at once. Spark warns that this collects to one partition;
    # at a few hundred rows a day that is the correct trade and not worth a workaround.
    # countDistinct is not a window function, so collect_set + size is the way to spell it.
    nearby = Window.orderBy(ts_seconds).rangeBetween(
        -BURST_WINDOW_SECONDS, BURST_WINDOW_SECONDS
    )
    # Rule 3b — one visitor pulling several distinct paths inside the same second, which is
    # a crawler walking links rather than a person clicking them.
    same_second = Window.partitionBy("ip_hash", ts_seconds)

    flagged = views.withColumn(
        "in_burst",
        (F.size(F.collect_set("ip_hash").over(nearby)) >= BURST_MIN_DISTINCT_HASHES)
        | (F.size(F.collect_set("path").over(same_second)) > 1),
    )

    # Entry attributes come from the first view of the visit — how the visit *started* is
    # the meaningful answer for country, device, referrer, src and channel. Ordering by
    # struct(ts, id) rather than ts alone so two views sharing an instant resolve the same
    # way on every refresh; the same tie-break silver uses for AUTO CDC (design.md §4).
    entry = F.struct("ts", "id")

    visits = flagged.groupBy("visit_id").agg(
        F.min("ts").alias("start_ts"),
        F.max("ts").alias("end_ts"),
        F.count("*").alias("n_views"),
        F.min_by("path", entry).alias("entry_path"),
        F.max_by("path", entry).alias("exit_path"),
        # Nulls are skipped rather than treated as zero, so a visit with one dwell beacon
        # and three views without reports the dwell it actually observed.
        F.sum("dwell_seconds").alias("total_dwell_seconds"),
        F.min_by("country", entry).alias("country"),
        F.min_by("device", entry).alias("device"),
        F.min_by("referrer", entry).alias("referrer"),
        F.min_by("src", entry).alias("src"),
        F.min_by("channel", entry).alias("channel"),
        # Constant across a visit by construction — it is what the visit was grouped by —
        # but carried here because gold.conversations needs it to link a chat to a visit.
        F.max("ip_hash").alias("ip_hash"),
        F.max("is_owner").alias("is_owner"),
        # --- raw signals, aggregated once so the rules below read cleanly ---
        F.max(F.col("bot_name").isNotNull()).alias("sig_declared"),
        F.max(F.coalesce(F.col("is_webdriver"), F.lit(False))).alias("sig_headless"),
        F.max("in_burst").alias("sig_burst"),
        # Did any view in this visit carry a column that migration 0005 introduced? If not,
        # the absence of a dwell row says nothing at all. Built from isNotNull() so the
        # result is never itself null, which the rule ordering below depends on.
        F.max(
            F.col("is_webdriver").isNotNull()
            | F.col("view_id").isNotNull()
            | F.col("bot_name").isNotNull()
        ).alias("has_modern_signal"),
    )

    # "Never seen again" — this ip_hash produced exactly one visit in all of history.
    # Explicitly false for a null hash rather than relying on how the window groups nulls:
    # a visitor we could not identify cannot be claimed never to have returned.
    visits_by_hash = F.count("*").over(Window.partitionBy("ip_hash"))
    never_seen_again = F.col("ip_hash").isNotNull() & (visits_by_hash == 1)

    classified = visits.withColumn(
        "sig_suspected",
        F.col("has_modern_signal")
        & (F.col("n_views") == 1)
        & F.col("total_dwell_seconds").isNull()
        & F.col("referrer").isNull()
        & never_seen_again,
    ).withColumn("has_dwell", F.col("total_dwell_seconds").isNotNull())

    # Every bot-ward signal that fired, not only the one that won the class. A `declared`
    # crawler that also arrived in a burst says more than the class alone does.
    bot_reasons = F.array_compact(
        F.array(
            F.when(F.col("sig_declared"), F.lit("declared")),
            F.when(F.col("sig_headless"), F.lit("headless")),
            F.when(F.col("sig_burst"), F.lit("burst")),
            F.when(F.col("sig_suspected"), F.lit("suspected")),
        )
    )

    bot_class = (
        # Positive evidence first — valid in every era.
        F.when(F.col("sig_declared"), F.lit("declared"))
        .when(F.col("sig_headless"), F.lit("headless"))
        .when(F.col("sig_burst"), F.lit("burst"))
        # The era guard. Past this line every rule reads an absence, and before migration
        # 0005 an absence is just a column that did not exist yet.
        .when(~F.col("has_modern_signal"), F.lit("unclassifiable"))
        .when(F.col("sig_suspected"), F.lit("suspected"))
        # The strongest human signal there is: a dwell beacon means something blurred,
        # backgrounded or closed a tab, which crawlers do not do (contract §2).
        .when(F.col("has_dwell"), F.lit("human_likely"))
        # The sixth class the contract does not have. Not a bot, not evidently a human.
        .otherwise(F.lit("unknown"))
    )

    return (
        classified.withColumn("bot_reasons", bot_reasons)
        .withColumn("bot_class", bot_class)
        .withColumn("bot_score", F.size("bot_reasons"))
        .select(
            "visit_id",
            "start_ts",
            "end_ts",
            "n_views",
            "entry_path",
            "exit_path",
            "total_dwell_seconds",
            "country",
            "device",
            "referrer",
            "src",
            "channel",
            "ip_hash",
            "is_owner",
            "bot_class",
            "bot_score",
            "bot_reasons",
        )
    )
