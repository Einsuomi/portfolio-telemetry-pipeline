"""Gold page views — every page load, tagged with the visit it belongs to.

This file owns **sessionization**, and it owns it alone. Assigning a view to a visit is a
per-view question, so it belongs on the per-view table; `gold.visits` then has nothing to
do but aggregate what is decided here. Doing it in both places is how the same visitor ends
up split differently on two tables.

A materialized view, like everything in gold. Sessionization is the clearest case for it in
the whole pipeline: a view arriving today can *retroactively* extend a visit that was
already written — the 30-minute clock restarts — so an incremental table would have to
rewrite rows it had already emitted. The rule from design.md §5: incremental is correct
when a row's answer never changes after it is written, recompute is required when a later
row changes an earlier row's answer.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.gold import VISIT_GAP_SECONDS

catalog = spark.conf.get("catalog")


@dp.materialized_view(
    name=f"{catalog}.gold.page_views",
    comment=(
        "One row per page load with its visit_id, dwell resolved. The grain the visit "
        "and content rollups are both built from."
    ),
)
def gold_page_views():
    views = spark.read.table(f"{catalog}.silver.page_views")

    # The identity a visit is grouped by. Normally the ip_hash; `anon:<id>` when there
    # isn't one, which makes such a view its own single-view visit.
    #
    # This is not defensive padding. `ip_hash` is null whenever the site could not hash the
    # client IP — no `x-forwarded-for` header, or `IP_HASH_SALT` unset in the deployed
    # environment (api/track.ts) — and the second case produces a *real production visit
    # with no identity*. Partitioning on a bare null would then put every such stranger in
    # one partition and let the 30-minute rule chain them into a single enormous fake
    # visit, which is a far worse answer than over-counting visits. Saying "we cannot group
    # these" is the honest one.
    session_key = F.coalesce(F.col("ip_hash"), F.concat(F.lit("anon:"), F.col("id").cast("string")))

    ordered = Window.partitionBy("session_key").orderBy("ts")
    running = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    within_visit = Window.partitionBy("session_key", "visit_seq")

    sessionized = (
        views.withColumn("session_key", session_key)
        # Three separate steps, not one expression. `lag` and the `sum` below are both
        # window functions, and Spark rejects one nested inside the other — the boundary
        # flag has to be a materialized column before it can be accumulated.
        .withColumn("previous_ts", F.lag("ts").over(ordered))
        # First view of a visitor, or more than the gap since their last one.
        .withColumn(
            "starts_visit",
            (
                F.col("previous_ts").isNull()
                | (F.col("ts").cast("long") - F.col("previous_ts").cast("long") > VISIT_GAP_SECONDS)
            ).cast("int"),
        )
        # A running count of boundaries crossed: 1 for the visitor's first visit, 2 after
        # the first long gap, and so on. Only unique within a visitor, which is why it is
        # not the id itself.
        .withColumn("visit_seq", F.sum("starts_visit").over(running))
        .withColumn("visit_start_ts", F.min("ts").over(within_visit))
        # A **deterministic** id, not monotonically_increasing_id(). Gold recomputes in
        # full on every update, and gold.conversations stores linked_visit_id — a
        # generated id would renumber every visit on every refresh and silently break that
        # reference. Hashing the two facts that define the visit means the same input
        # always produces the same id. 16 hex characters is 64 bits, which at a few hundred
        # visits leaves collision odds indistinguishable from zero.
        .withColumn(
            "visit_id",
            F.substring(F.sha2(F.concat_ws("|", "session_key", "visit_start_ts"), 256), 1, 16),
        )
    )

    # Explicit projection rather than a drop list: this is the contract's `gold_page_views`
    # column set (§5), and stating it here means a new column in silver does not silently
    # widen a published table.
    return sessionized.select(
        # `id` is not in the contract and is kept anyway, because it is the only column
        # that is unique and non-null on every row. `view_id` is null for every beacon
        # before migration 0005, so it cannot be the key of this table.
        "id",
        "view_id",
        "ts",
        "visit_id",
        "path",
        "content_slug",
        "content_type",
        "country",
        "device",
        "referrer",
        "src",
        "channel",
        "bot_name",
        "is_webdriver",
        "dwell_seconds",
        "scroll_pct",
        "section",
        "ip_hash",
        # Also outside the contract's list, and needed: every "human" number downstream
        # excludes the site owner, and re-joining owner_traffic in three gold files instead
        # of carrying one boolean would be three chances to forget.
        "is_owner",
        "env",
    )
