"""Silver page views — one row per page load, with its dwell beacons rolled up onto it.

A **materialized view**, not a streaming table, and that is a correctness choice rather
than a performance one. A `page_dwell` beacon fires on tab-hide, so it arrives in a later
micro-batch than the `page_view` it belongs to — often a later run entirely. Joining them
in a stream means holding state and guessing how long to hold it; recomputing the join is
trivial at this volume and always right. The rule: incremental is correct when a row's
answer never changes after it is written, recompute is required when a later row changes an
earlier row's answer (design.md §5).

**`MAX`, not `SUM`.** The client accumulator re-sends a *cumulative* total on every flush,
so several beacons per view are normal and summing them would report roughly triple the
real dwell.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")

# Homepage sections in the order the page scrolls through them, copied from ORDER in
# TrackBeacon.astro. Needed because "furthest section reached" is an ordinal question and
# the column is text: alphabetically, `experience` would beat `writing`.
SECTION_ORDER = ["experience", "work", "writing", "talk"]


@dp.materialized_view(
    name=f"{catalog}.silver.page_views",
    comment=(
        "One row per page load, with dwell_seconds, scroll_pct and the furthest section "
        "rolled up from that view's page_dwell beacons."
    ),
)
def silver_page_views():
    events = spark.read.table(f"{catalog}.silver.events")

    # The page_view row carries every attribute of the visit; these three columns are
    # always null on it, because the load-time beacon has nothing to report yet.
    views = events.where("event_type = 'page_view'").drop(
        "dwell_seconds", "scroll_pct", "section"
    )

    rollup = (
        events.where("event_type = 'page_dwell' AND view_id IS NOT NULL")
        # array_position gives the 1-based rank, or 0 for a section this list has never
        # heard of — which sorts below every known one rather than winning by accident.
        .withColumn(
            "section_rank",
            F.coalesce(
                F.array_position(
                    F.array(*[F.lit(s) for s in SECTION_ORDER]), F.col("section")
                ),
                F.lit(0),
            ),
        )
        .groupBy("view_id")
        .agg(
            F.max("dwell_seconds").alias("dwell_seconds"),
            F.max("scroll_pct").alias("scroll_pct"),
            F.max_by("section", "section_rank").alias("section"),
            F.count("*").alias("dwell_beacons"),
        )
    )

    # Left join, so a view with no dwell beacon survives with nulls. That is the single
    # strongest bot signal in the whole pipeline — "no dwell row" is what gold's
    # `suspected` class is built on — so these rows must not be dropped. The 192 genuine
    # production events from before migration 0005 have a null `view_id` and land here the
    # same way: unjoinable, but real.
    return views.join(rollup, "view_id", "left")
