"""Gold content — one row per project or essay, with how it was found.

The question this answers that `gold.daily` cannot: *which piece of work actually gets
read, and which link brought people to it.* `channel_breakdown` is a map rather than one
`top_channel` column because the interesting shape is usually the split — a page reached
half from LinkedIn and half from search is a different fact from one reached only by
search, and collapsing it to a winner throws that away.

Only rows with a `content_slug` are here: the homepage and any unmatched path are
`content_type` `home` / `other` and have no slug to group by (the parsing rule lives in
silver.events). So this table is about the *portfolio pieces*, and `gold.daily.views` is
the number that covers everything served.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.gold import median_dwell

catalog = spark.conf.get("catalog")


@dp.materialized_view(
    name=f"{catalog}.gold.content",
    comment=(
        "One row per project or essay slug: views, human views, reading time and the "
        "channel split that produced them."
    ),
)
def gold_content():
    page_views = spark.read.table(f"{catalog}.gold.page_views").where(
        F.col("content_slug").isNotNull()
    )
    # `bot_class` only. `is_owner` is on both tables and carries the same value, so pulling
    # it across would make every later reference to it ambiguous for no gain.
    visits = spark.read.table(f"{catalog}.gold.visits").select("visit_id", "bot_class")

    # The human judgement lives on the visit, so a per-view "was this a human" has to be
    # borrowed from the visit the view belongs to. A left join rather than an inner one:
    # every view has a visit_id by construction (gold.page_views assigns one to every row,
    # including the anonymous singletons), and a left join keeps that an assumption the data
    # can break visibly rather than one that silently drops rows.
    with_class = page_views.join(visits, "visit_id", "left")

    is_human = (F.col("bot_class") == "human_likely") & ~F.col("is_owner")

    totals = with_class.groupBy("content_slug").agg(
        F.count("*").alias("views"),
        F.sum(is_human.cast("int")).alias("human_views"),
        # Median over human views only. Crawler visits contribute no dwell beacon at all so
        # they drop out anyway, but the owner's own reading does not — and on a page with a
        # handful of readers one long owner session would *be* the median.
        median_dwell(F.when(is_human, F.col("dwell_seconds"))).alias("median_dwell_seconds"),
    )

    # Two steps, because a map is built from one row per entry: count per (slug, channel)
    # first, then fold each slug's channels into a single column. `channel` is NULL on a
    # view whose channel could not be resolved, and a map key cannot be NULL — so the
    # grouping key is a separate column rather than a same-named alias, which would be
    # ambiguous against the `channel` already on the row.
    breakdown = (
        with_class.withColumn("channel_key", F.coalesce("channel", F.lit("unknown")))
        .groupBy("content_slug", "channel_key")
        .agg(F.count("*").alias("n"))
        .groupBy("content_slug")
        .agg(
            F.map_from_entries(
                F.collect_list(F.struct(F.col("channel_key"), F.col("n")))
            ).alias("channel_breakdown")
        )
    )

    return totals.join(breakdown, "content_slug", "left").select(
        "content_slug",
        "views",
        "human_views",
        "median_dwell_seconds",
        "channel_breakdown",
    )
