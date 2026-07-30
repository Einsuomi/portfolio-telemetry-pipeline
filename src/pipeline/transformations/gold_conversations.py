"""Gold conversations — one row per chat session, turns and tokens rolled up.

**Three columns contract §5 asks for are deliberately not here.**

`first_user_question` and `transcript_md` are message content, and content never enters the
lake — CLAUDE.md rule 4, design.md §7. This is not a limitation being worked around: the
join is intact, so pulling one transcript is a single PostgREST call against Supabase. What
is refused is the *copy*, because a copy spreads by hand into corpus entries and eval cases
where nothing links back to the session, and that copy is the one that cannot be chased
when someone asks to be deleted. The contract is the older document and §7 is the later
decision; the site repo's copy still needs correcting (implementation-plan.md, manual step
2).

`cost_usd` is absent for a duller reason: nothing in the lake knows what a token costs.
Doing it properly means a `metadata.model_pricing` table keyed by (provider, model,
effective_from) so a price change re-applies to history instead of silently restating it —
the same "a table, not a constant" pattern `owner_traffic` uses. Deferred until the number
is interesting; `tokens_in` and `tokens_out` are here, so it is a multiplication away.

`turns` counts **user** messages, matching what the site's own limiter means by a turn
(`LIMITS.MAX_TURNS`, "user turns per session" in limits.ts). Counting assistant replies too
would double it and disagree with the ceiling that actually governs a conversation.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.gold import VISIT_GAP_SECONDS

catalog = spark.conf.get("catalog")


@dp.materialized_view(
    name=f"{catalog}.gold.conversations",
    comment=(
        "One row per chat session: turns, tokens and the visit it belongs to. Metadata "
        "only — no message content, by design."
    ),
)
def gold_conversations():
    sessions = spark.read.table(f"{catalog}.silver.chat_sessions")
    messages = spark.read.table(f"{catalog}.silver.chat_messages")
    visits = spark.read.table(f"{catalog}.gold.visits")

    rollup = messages.groupBy("session_id").agg(
        F.sum(F.when(F.col("role") == "user", 1).otherwise(0)).alias("turns"),
        F.sum("input_tokens").alias("tokens_in"),
        F.sum("output_tokens").alias("tokens_out"),
    )

    # A chat belongs to the visit it happened during: same visitor, and started inside the
    # visit's window — extended by the same 30-minute inactivity gap that defines a visit,
    # because a chat opened five minutes after the last page view is plainly still part of
    # that visit rather than a new one.
    #
    # **At most one visit can match**, which is why this left join cannot fan out. Two
    # consecutive visits of one visitor are separated by more than the gap by construction,
    # so extending the earlier one by exactly the gap still leaves it ending before the
    # later one starts.
    linked = (
        sessions.alias("s")
        .join(
            visits.alias("v"),
            (F.col("s.ip_hash") == F.col("v.ip_hash"))
            & F.col("s.started_at").between(
                F.col("v.start_ts"),
                F.col("v.end_ts") + F.expr(f"INTERVAL {VISIT_GAP_SECONDS} SECONDS"),
            ),
            "left",
        )
        .select("s.*", F.col("v.visit_id").alias("linked_visit_id"))
    )

    return (
        linked.join(rollup, "session_id", "left")
        # A session row exists from the moment the conversation opens, so one with no
        # messages is a real state — someone opened the chat and typed nothing. Zero says
        # that; null would read as "we don't know".
        .withColumn("turns", F.coalesce("turns", F.lit(0)))
        .select(
            "session_id",
            F.col("started_at").alias("started_ts"),
            "turns",
            "tokens_in",
            "tokens_out",
            "audience",
            "opened_from",
            "model",
            "provider",
            "country",
            "device",
            "linked_visit_id",
        )
    )
