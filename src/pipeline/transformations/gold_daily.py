"""Gold daily — one row per calendar day, whether or not anything happened on it.

**Built off a date spine, not off the events.** Grouping the source tables by day gives
rows only for days that had traffic, so a quiet day disappears instead of reading zero —
and a chart drawn from that silently closes the gap and shows a flat line where there was
nothing. The spine is generated from the full observed range and everything left-joins onto
it (design.md §5).

**Absence means zero for the KV counters, but only inside the window we can see.** A
counter key is created lazily by the first chat request of its day, so a day with no chat
has no key rather than a key holding 0. Past the 60-day TTL, though, absence means the key
*expired* — we do not know what it held, and we never will. Those two are written
differently: 0 where the day is inside the observed history, NULL before it. Reporting
"0 chat requests" for a day that predates our first snapshot would be a fabricated number.

All dates here are UTC dates, which is what makes the join legal at all: the site builds
its counter keys from `new Date().toISOString()`, and the pipeline pins
`spark.sql.session.timeZone` to UTC so `to_date(ts)` means the same thing. See
resources/pipeline.yml.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.gold import LLM_CRAWLERS, median_dwell

catalog = spark.conf.get("catalog")

# The three KV metrics, named exactly as silver.kv_counters emits them so the pivot below
# is a lookup rather than a translation. Listed explicitly rather than discovered, so a new
# counter family cannot silently add a column to a published table.
KV_METRICS = ["chat_requests_kv", "chat_unlogged_error", "chat_unlogged_blocked"]


@dp.materialized_view(
    name=f"{catalog}.gold.daily",
    comment=(
        "One row per day: traffic, crawler classes, reading time and chat volume "
        "including the opt-out estimate. Every day in range is present, even empty ones."
    ),
)
def gold_daily():
    page_views = spark.read.table(f"{catalog}.gold.page_views").withColumn(
        "date", F.to_date("ts")
    )
    visits = spark.read.table(f"{catalog}.gold.visits").withColumn(
        "date", F.to_date("start_ts")
    )
    counters = spark.read.table(f"{catalog}.silver.kv_counters")
    messages = spark.read.table(f"{catalog}.silver.chat_messages").withColumn(
        "date", F.to_date("created_at")
    )

    # --- the spine ---------------------------------------------------------------------
    # Every day between the first and last thing observed anywhere, chat included: a day
    # with a conversation and no page view is still a day that happened.
    observed = (
        page_views.select("date")
        .unionByName(counters.select(F.col("day").alias("date")))
        .unionByName(messages.select("date"))
    )
    # The upper bound is **today, not the last day anything happened**. A quiet stretch at
    # the end of the series would otherwise truncate it, which is the same failure the spine
    # exists to prevent — a chart that stops three days ago looks like the site stopped
    # existing, and "yesterday" would simply have no row for anything downstream to read.
    # `greatest` is safe here precisely because it skips nulls: an empty source leaves
    # `max(date)` NULL and the bound falls back to today.
    bounds = observed.agg(
        F.min("date").alias("first_day"),
        F.greatest(F.max("date"), F.current_date()).alias("last_day"),
    )
    spine = bounds.select(F.explode(F.sequence("first_day", "last_day")).alias("date"))

    # --- traffic -----------------------------------------------------------------------
    traffic = page_views.groupBy("date").agg(
        F.count("*").alias("views"),
        # Per *hit*, not per visit: one crawler pulling forty pages is forty hits, and that
        # is the number worth watching for crawl volume.
        F.sum(F.col("bot_name").isNotNull().cast("int")).alias("declared_crawler_hits"),
        F.sum(F.lower("bot_name").isin(LLM_CRAWLERS).cast("int")).alias("llm_crawler_hits"),
        # Owner views excluded from the median for the same reason they are excluded from
        # `human_visits`: Tong reading his own essay is a real dwell beacon, and on a day
        # with three visitors it would be the median.
        median_dwell(F.when(~F.col("is_owner"), F.col("dwell_seconds"))).alias(
            "median_dwell_seconds"
        ),
    )

    # The site owner's own traffic is excluded here and nowhere else in this table: `views`
    # stays a raw count of what was served, while "human" is the number that has to be
    # trustworthy for the site to be judged by it.
    human = (
        visits.where((F.col("bot_class") == "human_likely") & ~F.col("is_owner"))
        .groupBy("date")
        .agg(F.count("*").alias("human_visits"))
    )

    # --- content -----------------------------------------------------------------------
    # Alphabetical tie-break so a day with two equally-read pages resolves the same way on
    # every refresh instead of flickering between them.
    ranked = (
        page_views.where(F.col("content_slug").isNotNull())
        .groupBy("date", "content_slug")
        .agg(F.count("*").alias("n"))
        .withColumn(
            "rank",
            F.row_number().over(
                Window.partitionBy("date").orderBy(F.desc("n"), F.asc("content_slug"))
            ),
        )
    )
    top_content = ranked.where(F.col("rank") == 1).select(
        "date", F.col("content_slug").alias("top_content")
    )

    # --- chat --------------------------------------------------------------------------
    kv_wide = (
        counters.groupBy(F.col("day").alias("date"))
        .pivot("metric", KV_METRICS)
        .agg(F.first("value"))
    )
    # One row, cross-joined below: the first day any counter was ever observed. Before it,
    # a missing counter is unknown rather than zero.
    kv_from = counters.agg(F.min("day").alias("kv_from"))

    turns = (
        messages.where(F.col("role") == "user")
        .groupBy("date")
        .agg(F.count("*").alias("chat_turns_logged"))
    )

    # --- assemble ----------------------------------------------------------------------
    daily = (
        spine.join(traffic, "date", "left")
        .join(human, "date", "left")
        .join(top_content, "date", "left")
        .join(kv_wide, "date", "left")
        .join(turns, "date", "left")
        .crossJoin(kv_from)
    )

    # A day inside the observed range with no traffic really did have none. The median is
    # pointedly left NULL — "no reading time recorded" is not "read for zero seconds".
    for column in ["views", "human_visits", "declared_crawler_hits", "llm_crawler_hits"]:
        daily = daily.withColumn(column, F.coalesce(F.col(column), F.lit(0)))
    daily = daily.withColumn(
        "chat_turns_logged", F.coalesce(F.col("chat_turns_logged"), F.lit(0))
    )

    covered = F.col("date") >= F.col("kv_from")
    for metric in KV_METRICS:
        daily = daily.withColumn(
            metric, F.when(covered, F.coalesce(F.col(metric), F.lit(0))).otherwise(F.col(metric))
        )

    # The subtraction the KV counters exist for (design.md §1). `chat:budget` is
    # incremented before the opt-out branch, so it counts requests the logged tables cannot
    # see at all; taking away the turns that *were* logged, plus the failures and blocks
    # that were charged but never produced one, leaves opt-out volume — without a
    # per-visitor record of anyone's privacy choice, which contract §4 refuses to keep.
    #
    optout = (
        F.col("chat_requests_kv")
        - F.col("chat_turns_logged")
        - F.col("chat_unlogged_error")
        - F.col("chat_unlogged_blocked")
    )

    # **Published only when the arithmetic is trustworthy — NULL otherwise, never 0.**
    # One `when` covers both ways it can fail to be, and both failures share a shape: the
    # honest output is "no claim", and 0 is a claim.
    #
    # 1. A missing term. `chat_requests_kv` is NULL for any day whose counter expired before
    #    this pipeline first ran, and arithmetic propagates that. It must *stay* NULL: an
    #    earlier version clamped with `greatest(optout, 0)` to stop a negative number, not
    #    realising Spark's `greatest` **skips** NULLs rather than propagating them — so
    #    `greatest(NULL, 0)` is 0, and the first run duly published "0 opt-outs" on all 49
    #    unmeasured days.
    #
    # 2. A negative residual, which means the two systems disagree. `chat:budget` is
    #    incremented on *every* chat request, including the ones that go on to be logged, so
    #    `requests >= turns` is guaranteed by construction. A negative result therefore says
    #    the counter missed requests it should have caught — most likely KV unconfigured on
    #    the site, which `limits.ts` fails open on silently — and an estimate built on a
    #    counter that is provably undercounting is not an estimate. Clamping it to 0 would
    #    report "nobody opted out" precisely when the measurement is known to be broken.
    #
    # Day-boundary skew lands in case 2 as well, which is the right home for it: a request
    # counted just before midnight whose turn commits just after leaves the day short by
    # one, and a day that cannot be reconciled to within a whole request should not publish
    # a number to the nearest one. Nothing is lost either way — every term is a column in
    # this same row, so the raw residual is one subtraction away for anyone who wants it.
    trustworthy_optout = F.when(optout >= 0, optout)

    return daily.withColumn("optout_estimate", trustworthy_optout).select(
        "date",
        "views",
        "human_visits",
        "declared_crawler_hits",
        "llm_crawler_hits",
        "median_dwell_seconds",
        "chat_requests_kv",
        "chat_unlogged_error",
        "chat_unlogged_blocked",
        "chat_turns_logged",
        "optout_estimate",
        "top_content",
    )
