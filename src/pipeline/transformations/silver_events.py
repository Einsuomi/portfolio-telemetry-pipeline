"""Silver events — typed, production-only, owner-tagged, path-parsed, channel-resolved.

This is where the pipeline starts making judgements. Bronze landed every beacon exactly as
the site sent it; here rows are dropped, enriched and deduplicated, and every rule below
is re-runnable over all history by FULL REFRESH rather than stamped into the row at write
time (design.md §5, contract §2).

**Deduplication is AUTO CDC, keyed on `id`.** The extract is deliberately at-least-once —
it re-fetches a 50-`id` overlap every run so an out-of-order commit cannot slip behind the
watermark, and it re-lands rows if it dies between writing and committing the watermark.
That duplication is absorbed here rather than prevented there: `id` is
`bigint generated always as identity` and never updated, so it identifies a source row
identically on every replay, and nothing about the dedupe depends on which file landed in
which micro-batch — which is why it is not sequenced on an ingest timestamp (design.md §4).

`extract_ts` follows `id` in the sequence to break a tie that is otherwise guaranteed.
Every re-landed copy of a row carries the *same* `id`, so key and sequence value both
match and AUTO CDC picks a winner arbitrarily. The copies agree on every column the
contract owns — the source is INSERT-only — but they disagree on the four provenance
columns bronze adds, so an arbitrary winner means `_source_file` can name a different file
after a FULL REFRESH. Ordering by the run that observed the row makes it the most recent
landing, every time.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.silver import bronze_stream, erased_ip_hashes, without_erased

catalog = spark.conf.get("catalog")

TARGET = f"{catalog}.silver.events"

# The production filter, and it is deliberately not `env = 'prod'`.
#
# `env` postdates the first 1843 rows, so it is NULL on all of them and `NULL = 'prod'` is
# NULL — the obvious filter silently drops every one, including 192 genuine production
# events. `coalesce(env, 'prod')` is the opposite mistake: it readmits 1651 rows of
# `astro dev` traffic from localhost.
#
# The second clause reads like a heuristic and is not one. Measured 2026-07-29:
# `ip_hash IS NOT NULL` is *exactly* equivalent to `country IS NOT NULL` across all 1843
# pre-`env` rows. Both come from Vercel edge headers, so the set is the traffic that reached
# **Vercel's edge**; `astro dev` on localhost has neither, while `device` (from the ordinary
# user-agent header) survives on both.
#
# "Reached the edge" is not the same as "reached production", and the gap is visible in the
# data: 17 pre-`env` page views carry a `vercel.com` referrer and one a preview-deployment
# host, i.e. they are Tong's own preview traffic, which gets edge headers exactly like
# production does. Nothing in the row records which host it was sent *to*, so for the
# pre-`env` era that distinction is unrecoverable — the honest reading is "the filter admits
# preview traffic". From `id 1854` on, `env` answers it properly and this clause is dead
# weight kept only for the history behind it.
PRODUCTION_TRAFFIC = "env = 'prod' OR (env IS NULL AND ip_hash IS NOT NULL)"

# Host out of the referrer by regex rather than `parse_url`. `referrer` is
# `document.referrer` forwarded by a client the site only length-checks, so it is
# arbitrary text; a regex returns nothing on junk instead of depending on how the SQL
# function behaves under ANSI mode. Skips any `user:pass@` prefix and any `:port` suffix.
REFERRER_HOST = r"^https?://(?:[^@/]*@)?([^:/?#]+)"

# Contract §5 rule 2, the known-host map. Ordered, first match wins.
#
# Only *search* Google is `search`: `docs.google.com`, `drive.google.com` and
# `mail.google.com` are document viewers and mail, and a CV click arrives carrying
# whichever Google host rendered the PDF. Anchoring on `google.<tld>` keeps them out, so
# they fall through to `referral:<host>` where they belong.
REFERRER_CHANNELS = [
    (r"^(www\.)?linkedin\.com$", "linkedin"),
    (r"^lnkd\.in$", "linkedin"),
    (r"^(www\.)?github\.com$", "github"),
    (r"^(www\.)?google\.[a-z.]{2,}$", "search"),
]

# Contract §5 rule 1 passes `src` straight through as the channel, but the site's tags and
# the referrer map below do not share a vocabulary: the contact-info link is `?src=li`
# (contract §4) while a LinkedIn *referrer* resolves to `linkedin`, so the same channel
# arrives under two names depending on which path it came by — measured 2026-07-29, both
# values are in the data. Normalizing keeps a `GROUP BY channel` honest, and nothing is lost:
# the raw tag stays on the row in the `src` column, so the placement is still recoverable.
SRC_ALIASES = {"li": "linkedin"}

# The site's own host. Not in contract §5, which has no rule for it: `document.referrer`
# on an internal navigation is this site, so following the four rules literally files
# every click from the homepage to an essay under `referral:tongnie.dev`. That is not a
# channel — it is the visitor already being here — so it gets its own value rather than
# polluting the referral bucket.
SITE_HOST = r"^(www\.)?tongnie\.dev$"

# Site routes, from src/pages/ in the site repo: `/`, `/projects/<slug>`,
# `/writing/<slug>`, plus the `/writing` index and `/privacy`, which are neither project
# nor essay. Trailing slashes are optional because `path` is `location.pathname` verbatim.
PROJECT_PATH = r"^/projects/([^/]+)/?$"
ESSAY_PATH = r"^/writing/([^/]+)/?$"


def _referrer_host():
    """Lowercased referrer host, or NULL when there isn't a usable one."""
    host = F.regexp_extract(F.col("referrer"), REFERRER_HOST, 1)
    # regexp_extract returns "" rather than NULL on no match; `when` with no `otherwise`
    # turns that back into NULL.
    return F.when(host != "", F.lower(host))


def _normalized_src():
    """`src`, with any tag that names a channel the referrer map also names folded into it."""
    src = F.col("src")
    for tag, channel in SRC_ALIASES.items():
        src = F.when(F.col("src") == tag, F.lit(channel)).otherwise(src)
    return src


def _channel(host):
    """Contract §5 channel resolution: ordered rules, first match wins.

    `src` winning over `referrer` is load-bearing rather than a tie-break. A click out of
    the CV PDF carries the referrer of whichever viewer rendered it, so referrer-first
    ordering would file CV traffic as Google's.
    """
    rules = F.when(F.col("src").isNotNull(), _normalized_src()).when(
        host.rlike(SITE_HOST), F.lit("internal")
    )
    for pattern, channel in REFERRER_CHANNELS:
        rules = rules.when(host.rlike(pattern), F.lit(channel))
    return rules.when(host.isNotNull(), F.concat(F.lit("referral:"), host)).otherwise(
        F.lit("direct")
    )


@dp.temporary_view(name="silver_events_prepared")
# The drift alarm the whole design rests on. One rule covers a new column, a rename and a
# type flip, because bronze declares real types — design.md §6.
@dp.expect_or_fail("no_rescued_fields", "_rescued_data IS NULL")
# The production filter, written as an expectation rather than a `.where()` so that "how
# many rows were dropped as non-production" is a number in the event log instead of an
# invisible predicate.
@dp.expect_or_drop("production_traffic", PRODUCTION_TRAFFIC)
# Semantic drift no schema mode can see. Warn, not fail: a value the site starts sending
# does not corrupt the shape of this table, and a permanently red pipeline gets muted —
# which is worse than no check at all (design.md §6).
#
# `known_env` is checked here, *before* the drop above removes non-production rows, which
# is the only place it means anything: if the site ever renamed `prod`, the filter would
# empty silver silently and an expectation evaluated after it could never notice.
@dp.expect_all(
    {
        "known_event_type": "event_type IN ('page_view', 'page_dwell')",
        "known_env": "env IS NULL OR env IN ('prod', 'dev')",
        "scroll_pct_in_range": "scroll_pct IS NULL OR scroll_pct BETWEEN 0 AND 100",
    }
)
def silver_events_prepared():
    events = bronze_stream(spark, catalog, "events")

    # A table rather than a constant, so a new network or a rotated ISP address re-tags
    # all history on the next FULL REFRESH instead of leaving a permanent gap. Rows are
    # seeded in the workspace and never committed — CLAUDE.md rule 3.
    owners = spark.read.table(f"{catalog}.metadata.owner_traffic").select(
        "ip_hash", F.lit(True).alias("is_owner")
    )

    project_slug = F.regexp_extract(F.col("path"), PROJECT_PATH, 1)
    essay_slug = F.regexp_extract(F.col("path"), ESSAY_PATH, 1)
    host = _referrer_host()

    return (
        without_erased(events, erased_ip_hashes(spark, catalog), "ip_hash")
        # Stream-static left outer join. A NULL ip_hash matches nothing, so it lands as a
        # non-owner rather than as an owner.
        .join(owners, "ip_hash", "left")
        .withColumn("is_owner", F.coalesce(F.col("is_owner"), F.lit(False)))
        .withColumn(
            "content_type",
            F.when(F.col("path") == "/", F.lit("home"))
            .when(project_slug != "", F.lit("project"))
            .when(essay_slug != "", F.lit("essay"))
            .otherwise(F.lit("other")),
        )
        .withColumn(
            "content_slug",
            F.when(project_slug != "", project_slug).when(essay_slug != "", essay_slug),
        )
        # Channel is resolved on `page_view` rows only. A dwell beacon sends nothing but
        # path, view_id, dwell, scroll_pct and section (TrackBeacon.astro), so `referrer`
        # and `src` are absent on those rows — and absent is not the same as "there was no
        # referrer". Resolving anyway would stamp every dwell row `direct`, a positive claim
        # that the visit came from nowhere, on roughly half the table. NULL says the row
        # makes no claim; the visit's real channel is on its `page_view` row, which is the
        # row silver.page_views rolls dwell onto.
        .withColumn(
            "channel", F.when(F.col("event_type") == "page_view", _channel(host))
        )
    )


dp.create_streaming_table(
    name=TARGET,
    comment=(
        "Production beacons, typed and enriched, deduplicated on id. One row per beacon; "
        "the dwell rollup is silver.page_views."
    ),
)

dp.create_auto_cdc_flow(
    target=TARGET,
    source="silver_events_prepared",
    keys=["id"],
    # struct, not plain "id": every duplicate ties on `id` by construction. See the module
    # docstring — the tie is harmless for the contract's columns and arbitrary for bronze's
    # provenance ones, and this makes the latter deterministic.
    sequence_by=F.struct("id", "extract_ts"),
    # Type 1, not 2: a beacon is an immutable fact, so there is no history to keep. The
    # only "update" that ever arrives is a byte-identical re-landing of the same row.
    stored_as_scd_type=1,
)
