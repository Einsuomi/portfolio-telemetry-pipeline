"""Shared gold vocabulary: the two thresholds and the crawler list.

Everything here is shared for the reason `landing.py` and `silver.py` are: a constant
copied into two files and then edited in one would still run, still look healthy, and
quietly disagree with itself. A visit boundary that means 30 minutes in `gold.page_views`
and 20 in `gold.conversations` produces a chat linked to the wrong visit and no error
anywhere.

These are also the numbers most likely to be re-tuned, and re-tuning is *supposed* to be
cheap: every gold object is a materialized view over all history, so changing a threshold
here and refreshing rewrites the whole series rather than leaving a seam. Gold numbers are
not immutable — that is the design, not a defect (design.md §5).
"""

from pyspark.sql import functions as F

# A visit ends after 30 minutes of inactivity — contract §5, `gold_visits`.
VISIT_GAP_SECONDS = 30 * 60

# Contract §5 bot rule 3 says "within seconds of one another" without saying how many. The
# traffic review that produced the rule recorded two real bursts — 6 IPs across FR/DE/PL in
# 13 seconds, and 5 CN mobile IPs in 22 seconds — so 30 seconds is the smallest round
# window that contains both observed events rather than a number picked for feeling right.
BURST_WINDOW_SECONDS = 30
BURST_MIN_DISTINCT_HASHES = 3

# Counted as their own class rather than filtered out. For a portfolio site, being ingested
# into the retrieval layer that people ask questions through is a result, not noise —
# contract §5. Matched lowercase against `bot_name`, which the site derives from the UA at
# the edge because the raw UA is destroyed there (contract §2).
LLM_CRAWLERS = ["gptbot", "claudebot", "perplexitybot", "ccbot", "oai-searchbot"]


def median_dwell(dwell):
    """Median visible dwell, in one place so `daily` and `content` cannot disagree.

    Takes a Column rather than a name because both callers narrow it first — passing
    `when(<condition>, dwell_seconds)` is how a population is excluded, since the NULL that
    produces is skipped by the aggregate.

    `percentile_approx` rather than an exact percentile: at a few hundred rows the default
    accuracy of 10000 makes it exact anyway, and it is the form available everywhere.

    Rows with no dwell are excluded rather than counted as zero, and that is the meaningful
    choice here. A view with no dwell beacon usually means *nobody was reading* — a
    crawler, or a tab closed instantly — so folding those in as zeros would drag the median
    of the people who did read toward zero and make the number describe crawler volume
    instead of reading time.
    """
    return F.percentile_approx(dwell, 0.5)
