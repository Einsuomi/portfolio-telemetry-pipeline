# Databricks notebook source
# Extract task: Supabase (PostgREST) -> immutable NDJSON in the landing volume.
#
# Three sources, one task (docs/design.md §2). Each keeps its own watermark row, its own
# landing directory and its own failure boundary: one source going red never costs
# another its landing, because a half-finished run is a well-defined state here rather
# than a mess to unpick.
#
# At-least-once by design (§4): a watermark moves only after that source's landing write
# returns, so a crash in between re-lands overlapping rows rather than skipping them.
# Silver's AUTO CDC absorbs the duplicates.
#
# chat_messages never requests `content` (CLAUDE.md rule 4, design.md §7). PostgREST has
# no "everything except X" syntax, so the projection is built from a known column list and
# guarded against drift — see check_chat_messages_columns.

# COMMAND ----------

import json
import time
from datetime import datetime, timedelta, timezone

import requests

dbutils.widgets.text("catalog", "portfolio_website")
dbutils.widgets.text("page_size", "1000")

catalog = dbutils.widgets.get("catalog")
page_size = int(dbutils.widgets.get("page_size"))

SCOPE = "portfolio-telemetry"

supabase_url = dbutils.secrets.get(SCOPE, "supabase_url")
supabase_key = dbutils.secrets.get(SCOPE, "supabase_secret_key")
HEADERS = {"apikey": supabase_key, "Authorization": f"Bearer {supabase_key}"}

# COMMAND ----------

# Re-read a little of what was already landed, so an out-of-order commit cannot slip
# behind the cursor — design.md §4. A watermark value is stamped when a transaction
# *starts*, but the row only becomes visible when it *commits*, and those can happen in
# opposite orders.
#
# The unit follows the watermark column: ids for an identity bigint, time for a
# timestamp. Both are generous on purpose — the only cost of margin is duplicate rows,
# and every source here is INSERT-only, so duplicates come back byte-identical for AUTO
# CDC to drop.
OVERLAP_IDS = 50
LOOKBACK = timedelta(hours=1)

# Every column of chat_messages as of migration 0003. `content` is listed here rather than
# simply omitted, so the guard below can tell "a column we know and refuse" apart from "a
# column we have never seen" — very different situations.
CHAT_MESSAGES_COLUMNS = {
    "id",
    "session_id",
    "role",
    "content",
    "created_at",
    "input_tokens",
    "output_tokens",
}
CHAT_MESSAGES_EXCLUDED = {"content"}

SOURCES = {
    "events": {
        # bigint identity primary key, INSERT-only by RLS. select=* means the site's
        # column list arrives in the data itself, so any drift surfaces downstream in
        # _rescued_data instead of having to be predicted here.
        "strategy": "id",
        "watermark_column": "id",
        "select": "*",
        "order": "id.asc",
    },
    "chat_sessions": {
        # No identity column — session_id is a client-generated uuid, so there is nothing
        # monotonic to page on. Watermarks on started_at with an hour of overlap instead.
        # No content column exists on this table, so select=* is safe and drift stays
        # loud, exactly like events.
        "strategy": "timestamp",
        "watermark_column": "started_at",
        "select": "*",
        "order": "started_at.asc",
    },
    "chat_messages": {
        # The one source that cannot use select=*, because of the content column. The
        # projection is computed rather than hardcoded so it stays a statement of the
        # *rule* — every column except content — and check_chat_messages_columns keeps it
        # honest.
        "strategy": "id",
        "watermark_column": "id",
        "select": ",".join(sorted(CHAT_MESSAGES_COLUMNS - CHAT_MESSAGES_EXCLUDED)),
        "order": "id.asc",
    },
}

# COMMAND ----------


def read_watermark(source: str) -> str | None:
    """Last position landed for this source. None means nothing has ever been landed,
    which is the initial state — the table is deliberately never seeded."""
    rows = spark.sql(
        f"SELECT watermark_value FROM {catalog}.metadata.extract_watermark WHERE source = :source",
        args={"source": source},
    ).collect()
    return rows[0][0] if rows else None


def write_watermark(source: str, column: str, value: str) -> None:
    """Commit the position actually landed. Called only after the file write returns."""
    spark.sql(
        f"""
        MERGE INTO {catalog}.metadata.extract_watermark t
        USING (SELECT :source AS source, :column AS watermark_column,
                      :value AS watermark_value, current_timestamp() AS updated_at) s
           ON t.source = s.source
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """,
        args={"source": source, "column": column, "value": value},
    )


# COMMAND ----------


def get_with_retry(path: str, params: dict, attempts: int = 3):
    """A free Supabase project pauses on inactivity, so the first request after a quiet
    stretch can time out or 5xx while the project wakes up. That is an expected condition
    here, not an exotic one, so it is worth a few attempts before failing the job.

    4xx is returned as-is and left to fail loudly upstream — a 400 on a `select` naming a
    column that no longer exists means the source schema moved, which is exactly the
    signal this pipeline exists to surface."""
    for attempt in range(1, attempts + 1):
        try:
            r = requests.get(
                f"{supabase_url}/rest/v1/{path}", params=params, headers=HEADERS, timeout=60
            )
            if r.status_code < 500:
                return r
            reason = f"HTTP {r.status_code}"
        except requests.RequestException as e:
            reason = type(e).__name__

        if attempt == attempts:
            raise RuntimeError(f"gave up after {attempts} attempts ({reason})")
        wait = 2**attempt
        print(f"  attempt {attempt} failed ({reason}); retrying in {wait}s")
        time.sleep(wait)


# COMMAND ----------


def check_chat_messages_columns() -> None:
    """Fail closed if chat_messages has a column we have never seen.

    Every other source is pulled with select=*, so a new column lands in the raw bytes
    whether or not anyone knew about it, shows up in _rescued_data, and a FULL REFRESH
    reconstructs history once the schema is updated. Loud and recoverable.

    A projection gives that up. An added column is never requested, never lands, never
    reaches _rescued_data, and silver stays green — silent, and not fixable by a FULL
    REFRESH, because the bytes were never captured. So this source gets an explicit check
    instead: PostgREST describes every table's columns at /rest/v1/, which costs one
    request and never touches a single message.

    Fail rather than auto-include the new column. It could be content under another name —
    a system prompt, a raw response, a feedback box — and the landing zone is exactly
    where that mistake would persist. A human decides what is safe to land.
    """
    r = get_with_retry("", {})
    r.raise_for_status()
    spec = r.json()

    # PostgREST has served Swagger 2.0 (`definitions`) historically and OpenAPI 3
    # (`components.schemas`) more recently. Accept either rather than pin a version.
    schema = spec.get("definitions", {}).get("chat_messages") or spec.get(
        "components", {}
    ).get("schemas", {}).get("chat_messages")

    if not schema or "properties" not in schema:
        raise RuntimeError(
            "could not read a column list from the PostgREST OpenAPI description, so the "
            "projection cannot be verified. Stopping rather than landing an unchecked "
            "column set. Inspect the response shape in a notebook — design.md §7."
        )

    live = set(schema["properties"])
    added = sorted(live - CHAT_MESSAGES_COLUMNS)
    removed = sorted(CHAT_MESSAGES_COLUMNS - live)
    if added or removed:
        raise RuntimeError(
            f"column drift — added: {added}, removed: {removed}. Update "
            "CHAT_MESSAGES_COLUMNS, and CHAT_MESSAGES_EXCLUDED too if a new column "
            "carries message text, before this source lands again. See design.md §7."
        )

    print(f"  column check ok ({len(live)} columns, {len(CHAT_MESSAGES_EXCLUDED)} excluded)")


# COMMAND ----------


def fetch_by_id(source: str, config: dict, watermark: str | None) -> list[dict]:
    """Keyset pagination on an identity column. The overlap is applied once, here; paging
    then moves strictly forward from the last id of each page, since re-applying it per
    page would never terminate."""
    rows: list[dict] = []
    cursor = None if watermark is None else str(max(0, int(watermark) - OVERLAP_IDS))

    while True:
        params = {"select": config["select"], "order": config["order"], "limit": str(page_size)}
        if cursor is not None:
            params["id"] = f"gt.{cursor}"

        r = get_with_retry(source, params)
        r.raise_for_status()
        page = r.json()

        # Stop on an empty page, never on a short one. PostgREST silently caps a response
        # at the server's db-max-rows; if that cap is below page_size then every page
        # looks short, and a short-page break would end the loop after one lap while still
        # advancing the watermark. Not data loss — the next run resumes — but a backfill
        # would trickle one page a day. See design.md §4.
        if not page:
            break

        rows.extend(page)
        cursor = page[-1]["id"]
        print(f"  page: {len(page)} rows, cursor now {cursor}")
        time.sleep(0.1)  # be polite to a free-tier Supabase project

    return rows


def fetch_by_timestamp(source: str, config: dict, watermark: str | None) -> list[dict]:
    """Offset pagination inside a fixed time window.

    Keyset paging needs a unique, monotonic cursor and a timestamp is neither — two rows
    sharing a value at a page boundary would silently drop one. Fixing the lower bound up
    front and walking offsets avoids that entirely, and it is safe here because the table
    is INSERT-only: rows can only ever be appended past the end of what is being read."""
    column = config["watermark_column"]
    rows: list[dict] = []
    offset = 0

    params = {"select": config["select"], "order": config["order"], "limit": str(page_size)}
    if watermark is not None:
        since = (datetime.fromisoformat(watermark) - LOOKBACK).isoformat()
        params[column] = f"gte.{since}"
        print(f"  window starts {since} ({LOOKBACK} behind the watermark)")

    while True:
        r = get_with_retry(source, {**params, "offset": str(offset)})
        r.raise_for_status()
        page = r.json()
        if not page:
            break

        rows.extend(page)
        offset += len(page)
        print(f"  page: {len(page)} rows, offset now {offset}")
        time.sleep(0.1)

    return rows


# COMMAND ----------


def is_new(row: dict, config: dict, watermark: str | None) -> bool:
    """Did this row arrive after the last committed position? Everything fetched gets
    landed regardless — the file should hold what Supabase actually returned — but "how
    many rows came back" and "was there anything new" are different questions once an
    overlap is in play, and the phase-2 gate wants the second one."""
    if watermark is None:
        return True
    value = row[config["watermark_column"]]
    if config["strategy"] == "id":
        return int(value) > int(watermark)
    return datetime.fromisoformat(value) > datetime.fromisoformat(watermark)


def land(source: str, rows: list[dict], extract_ts: str) -> str:
    """Write to staging, then move the finished file into place.

    Never write directly into a path Auto Loader reads: a write that dies half way leaves
    a truncated last line, and a truncated line is a *corrupt* record — which
    rescuedDataColumn explicitly does not cover. It would fail bronze outright rather than
    land in _rescued_data, and the only fix would be hand-deleting from a zone that is
    immutable by policy and prevent_destroy by configuration. See design.md §3."""
    staging_dir = f"/Volumes/{catalog}/landing/raw/_staging"
    staging_path = f"{staging_dir}/{source}_{extract_ts}.ndjson"
    landed_dir = f"/Volumes/{catalog}/landing/raw/{source}/extract_ts={extract_ts}"
    landed_path = f"{landed_dir}/{source}.ndjson"

    dbutils.fs.mkdirs(staging_dir)
    with open(staging_path, "w") as f:
        for row in rows:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")

    dbutils.fs.mkdirs(landed_dir)
    dbutils.fs.mv(staging_path, landed_path)
    return landed_path


def run_source(source: str, config: dict, extract_ts: str) -> dict:
    """Everything for one source, watermark to watermark. Raises on any failure; the
    caller decides whether that should stop the other sources (it does not)."""
    if source == "chat_messages":
        check_chat_messages_columns()

    watermark = read_watermark(source)
    print(f"  watermark: {watermark or '(none — full load)'}")

    fetch = fetch_by_id if config["strategy"] == "id" else fetch_by_timestamp
    rows = fetch(source, config, watermark)
    new = [r for r in rows if is_new(r, config, watermark)]
    print(f"  fetched {len(rows)} rows — {len(new)} new")

    if not rows:
        return {"landed": 0, "new": 0, "path": None, "watermark": watermark}

    path = land(source, rows, extract_ts)
    print(f"  landed -> {path}")

    # Only now, after the bytes are durable, does the position move. And it moves to the
    # max of what was actually landed — never to a max reported by the source, which could
    # skip rows that arrived between the last page and this write.
    column = config["watermark_column"]
    position = max(str(r[column]) for r in rows) if config["strategy"] != "id" else str(
        max(int(r[column]) for r in rows)
    )
    write_watermark(source, column, position)
    print(f"  watermark advanced to {position}")

    return {"landed": len(rows), "new": len(new), "path": path, "watermark": position}


# COMMAND ----------

# One extract_ts for the whole run: all three sources landed by one run belong to one
# run, and the partition value is what identifies it. Colon-free so it is safe in a path,
# and it still sorts chronologically. See design.md §2.
extract_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
print(f"extract_ts = {extract_ts}")

results: dict[str, dict] = {}
failures: dict[str, str] = {}

for source, config in SOURCES.items():
    print(f"\n== {source} ==")
    try:
        results[source] = run_source(source, config, extract_ts)
    except Exception as e:
        # Isolated on purpose. Each source has its own watermark, so a failure here leaves
        # that source exactly where it was and costs the others nothing. chat_messages
        # failing its column check must not stop events from landing.
        failures[source] = f"{type(e).__name__}: {e}"
        print(f"  !! failed: {failures[source]}")

# COMMAND ----------

total_landed = sum(r["landed"] for r in results.values())
total_new = sum(r["new"] for r in results.values())

# A condition task reads task values, not the notebook exit value. Gate the pipeline on
# `new_rows`, not `landed_rows`: once a watermark exists the overlap makes `landed_rows`
# non-zero on every run, so gating on it would never skip anything. Skipping is safe — an
# un-ingested file is not a lost file, Auto Loader picks it up on the next update.
#
# Set before any raise below, so a partly-failed run still reports what it managed.
dbutils.jobs.taskValues.set(key="landed_rows", value=total_landed)
dbutils.jobs.taskValues.set(key="new_rows", value=total_new)

summary = {
    "extract_ts": extract_ts,
    "landed_rows": total_landed,
    "new_rows": total_new,
    "sources": results,
    "failed": failures,
}
print(json.dumps(summary, indent=2))

if failures:
    raise RuntimeError(
        f"{len(failures)} of {len(SOURCES)} sources failed: {sorted(failures)}. "
        f"The rest landed and their watermarks advanced; rerun to retry the failures."
    )

dbutils.notebook.exit(json.dumps(summary))
