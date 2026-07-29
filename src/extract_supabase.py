# Databricks notebook source
# Extract task: Supabase (PostgREST) -> immutable NDJSON in the landing volume.
#
# Build order step 3 (docs/design.md §9) — events only, the smallest end-to-end slice.
# chat_sessions and chat_messages follow once their column contract is settled; message
# content never enters the lake regardless (CLAUDE.md rule 4, design.md §7).
#
# At-least-once by design (§4): the watermark is committed only after the landing write
# succeeds, so a crash in between re-lands overlapping rows rather than skipping them.
# Silver's AUTO CDC absorbs the duplicates.

# COMMAND ----------

import json
import time
from datetime import datetime, timezone

import requests

dbutils.widgets.text("catalog", "portfolio_website")
dbutils.widgets.text("page_size", "1000")

catalog = dbutils.widgets.get("catalog")
page_size = int(dbutils.widgets.get("page_size"))

SCOPE = "portfolio-telemetry"
SOURCE = "events"
WATERMARK_COLUMN = "id"

supabase_url = dbutils.secrets.get(SCOPE, "supabase_url")
supabase_key = dbutils.secrets.get(SCOPE, "supabase_secret_key")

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


def fetch_events(after_id: str | None) -> list[dict]:
    """Keyset pagination on the identity column. PostgREST caps a response at its
    max-rows setting, so paging is required regardless of how much history is pulled —
    a five-year backfill is the same code path, just more laps."""
    rows: list[dict] = []
    cursor = after_id
    while True:
        params = {"select": "*", "order": "id.asc", "limit": str(page_size)}
        if cursor is not None:
            params["id"] = f"gt.{cursor}"

        r = requests.get(
            f"{supabase_url}/rest/v1/{SOURCE}",
            params=params,
            headers={"apikey": supabase_key, "Authorization": f"Bearer {supabase_key}"},
            timeout=60,
        )
        r.raise_for_status()
        page = r.json()
        if not page:
            break

        rows.extend(page)
        cursor = page[-1]["id"]
        print(f"  page: {len(page)} rows, cursor now {cursor}")
        if len(page) < page_size:
            break
        time.sleep(0.1)  # be polite to a free-tier Supabase project

    return rows


# COMMAND ----------

watermark = read_watermark(SOURCE)
print(f"watermark for {SOURCE}: {watermark or '(none — full load)'}")

rows = fetch_events(watermark)
print(f"fetched {len(rows)} rows")

# COMMAND ----------

if not rows:
    print("nothing new to land; watermark left untouched")
    dbutils.notebook.exit(json.dumps({"source": SOURCE, "rows": 0, "path": None}))

# dt is the extract run date, not an event timestamp — it partitions the landing zone by
# when bytes arrived, which is what makes a replay reproducible.
dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
directory = f"/Volumes/{catalog}/landing/raw/{SOURCE}/dt={dt}"
path = f"{directory}/{SOURCE}_{stamp}.ndjson"

dbutils.fs.mkdirs(directory)
with open(path, "w") as f:
    for row in rows:
        f.write(json.dumps(row, separators=(",", ":")) + "\n")

print(f"landed {len(rows)} rows -> {path}")

# COMMAND ----------

# Only now, after the bytes are durable, does the position move. And it moves to the max
# of what was actually landed — never to a max reported by the source, which could skip
# rows that arrived between the last page and this write.
max_id = str(max(row["id"] for row in rows))
write_watermark(SOURCE, WATERMARK_COLUMN, max_id)
print(f"watermark advanced to {max_id}")

dbutils.notebook.exit(json.dumps({"source": SOURCE, "rows": len(rows), "path": path, "watermark": max_id}))
