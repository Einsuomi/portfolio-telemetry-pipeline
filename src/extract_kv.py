# Databricks notebook source
# Extract task: Upstash KV counters -> immutable NDJSON in the landing volume.
#
# The one source with no watermark, and that is a property of the data rather than a
# shortcut (design.md §1). A Postgres row is written once and never changes, so "what is
# new" is a position. A counter key is INCRemented all day long: the *same* key comes back
# with a different value on every run, so there is no position to remember and every run
# takes a full snapshot. The 60-day TTL on the keys is what makes that safe without a cron
# — any run inside the window sees every key that still exists.
#
# That TTL is also why this task matters more than its size suggests. Supabase rows might
# one day be purged; these keys genuinely self-destruct on a timer, so the files landed
# here are the only durable history of them that will ever exist.
#
# Scan an ALLOWLIST of prefixes, never `chat:*`. The same keyspace holds
# `chat:rl:<ip_hash>`, a 60-second per-visitor rate-limit key (limits.ts `checkRate`). It
# is keyed by visitor, absent from the contract, and a wildcard scan would land it in an
# immutable volume for no analytical reason. See design.md §1 and CLAUDE.md rule 4.

# COMMAND ----------

import json
from datetime import datetime, timezone

import requests

dbutils.widgets.text("catalog", "portfolio_website")
catalog = dbutils.widgets.get("catalog")

SCOPE = "portfolio-telemetry"

upstash_url = dbutils.secrets.get(SCOPE, "upstash_rest_url").rstrip("/")
upstash_token = dbutils.secrets.get(SCOPE, "upstash_rest_token")
HEADERS = {"Authorization": f"Bearer {upstash_token}"}

# COMMAND ----------

# The two prefixes contract §3 documents, and nothing else. Written as a list of patterns
# rather than one broader pattern so that adding a counter family is a deliberate edit.
KEY_PATTERNS = ["chat:budget:*", "chat:unlogged:*"]

# Belt to the allowlist's braces. If a pattern above is ever mistyped into something wider,
# the mistake lands per-visitor keys in a zone that is immutable by policy — so the keys
# are checked again after the scan and before anything is written. Same shape as the
# chat_messages column guard in extract_supabase.py: the rule that must not break gets a
# mechanical check, not a comment.
FORBIDDEN_PREFIXES = ["chat:rl:"]

# COMMAND ----------


def command(payload: list) -> object:
    """One Redis command over the Upstash REST API.

    Sent as a JSON array in the request body rather than as `/scan/0?match=...`, because
    the keys and patterns here contain `:` and `*` and the body form needs no escaping at
    all. Errors are raised rather than retried: unlike a free Supabase project, Upstash
    does not pause on inactivity, so a failure here is a real failure.
    """
    r = requests.post(upstash_url, json=payload, headers=HEADERS, timeout=60)
    r.raise_for_status()
    body = r.json()
    if "error" in body:
        raise RuntimeError(f"Upstash error on {payload[0]}: {body['error']}")
    return body["result"]


def scan_keys(pattern: str) -> list[str]:
    """Every key matching one pattern, following the SCAN cursor to the end.

    **Loop until the cursor comes back "0", never until a batch is empty.** Redis applies
    MATCH *after* fetching a batch, so a scan over a keyspace where most keys are
    `chat:rl:*` returns empty batches with a live cursor — breaking on the first one would
    silently land a fraction of the counters and look successful. Same class of bug as the
    short-page break design.md §4 rejects for PostgREST.
    """
    keys: list[str] = []
    cursor = "0"
    while True:
        cursor, batch = command(["SCAN", cursor, "MATCH", pattern, "COUNT", 1000])
        keys.extend(batch)
        if cursor == "0":
            return keys


def fetch_values(keys: list[str]) -> list[dict]:
    """Read every key in one pipelined round trip.

    Bounded by the TTL: three counter families x 60 days is under 200 keys, so this is one
    request and never needs chunking.
    """
    if not keys:
        return []
    results = command_pipeline([["GET", k] for k in keys])
    rows = []
    for key, value in zip(keys, results):
        # A key can reach its 60-day TTL between the SCAN and the GET. Rare, but landing
        # `"value": null` would put a row in bronze that never existed in Redis.
        if value is None:
            print(f"  {key} expired between scan and read — skipped")
            continue
        rows.append({"key": key, "value": value})
    return rows


def command_pipeline(payloads: list[list]) -> list:
    """Several commands, one request. Upstash returns one {"result": ...} per command."""
    r = requests.post(f"{upstash_url}/pipeline", json=payloads, headers=HEADERS, timeout=60)
    r.raise_for_status()
    body = r.json()
    errors = [b["error"] for b in body if "error" in b]
    if errors:
        raise RuntimeError(f"Upstash pipeline errors: {errors[:3]}")
    return [b["result"] for b in body]


# COMMAND ----------


def check_no_visitor_keys(rows: list[dict]) -> None:
    """Fail before writing if anything visitor-keyed made it through the allowlist.

    Failing costs one skipped run. Landing costs a per-visitor key in a zone that is
    immutable by policy and prevent_destroy by configuration — there is no fix for that
    except living with it.
    """
    bad = [r["key"] for r in rows if any(r["key"].startswith(p) for p in FORBIDDEN_PREFIXES)]
    if bad:
        raise RuntimeError(
            f"{len(bad)} key(s) matched a forbidden prefix {FORBIDDEN_PREFIXES} and were "
            "NOT landed. Check KEY_PATTERNS — a pattern has been widened past the two "
            "counter families contract §3 documents. See design.md §1."
        )


def land(rows: list[dict], extract_ts: str) -> str:
    """Write to staging, then move the finished file into place.

    Deliberately a copy of the same function in extract_supabase.py rather than a shared
    import: the two extracts are separate job tasks with no module in common, and a broken
    landing fails loudly and immediately rather than producing a healthy-looking wrong
    result — which is the test design.md applies when deciding what to share.

    Never write directly into a path Auto Loader reads. A write that dies half way leaves
    a truncated last line, and a truncated line is a *corrupt* record — which
    rescuedDataColumn explicitly does not cover, so it fails bronze outright instead of
    landing in _rescued_data. See design.md §3.
    """
    staging_dir = f"/Volumes/{catalog}/landing/raw/_staging"
    staging_path = f"{staging_dir}/kv_{extract_ts}.ndjson"
    landed_dir = f"/Volumes/{catalog}/landing/raw/kv/extract_ts={extract_ts}"
    landed_path = f"{landed_dir}/kv.ndjson"

    dbutils.fs.mkdirs(staging_dir)
    with open(staging_path, "w") as f:
        for row in rows:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")

    dbutils.fs.mkdirs(landed_dir)
    dbutils.fs.mv(staging_path, landed_path)
    return landed_path


# COMMAND ----------

# One extract_ts per run, same form as the Supabase extract: colon-free so it is safe in a
# path, and still sorting chronologically. This is the only column that orders one
# observation of a counter against another, which is why silver sequences on it — for the
# KV source alone, extract_ts carries correctness rather than context (design.md §5).
extract_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
print(f"extract_ts = {extract_ts}")

keys: list[str] = []
for pattern in KEY_PATTERNS:
    found = scan_keys(pattern)
    print(f"  {pattern}: {len(found)} keys")
    keys.extend(found)

# SCAN gives no uniqueness guarantee across cursor iterations, and the two patterns do not
# overlap today but nothing enforces that. Sorted so the landed file is byte-stable for a
# given set of keys, which makes two runs easy to diff by eye.
keys = sorted(set(keys))

rows = fetch_values(keys)
check_no_visitor_keys(rows)

# COMMAND ----------

# The values are landed exactly as Redis returned them — strings, because the protocol has
# precisely one type. Parsing `chat:unlogged:2026-07-30:error` into (metric, day) and
# casting the count to a number is silver's job, not this task's: bronze lands faithfully,
# silver judges (design.md §6). It also means a new counter family lands today and becomes
# analysable later by editing silver and running FULL REFRESH, instead of being lost.
if rows:
    path = land(rows, extract_ts)
    print(f"landed {len(rows)} counters -> {path}")
else:
    # No keys at all is a real state, not an error: every counter is created lazily by the
    # first chat request of its day, so a 60-day quiet stretch leaves the keyspace empty.
    # Writing an empty file would land a partition with no rows in it for no reason.
    path = None
    print("no counter keys found — nothing landed")

# COMMAND ----------

# `landed_rows` for symmetry with the Supabase task. There is deliberately no `new_rows`:
# every run re-observes every key, so "how many are new" is not a question this source can
# answer, and the pipeline gate reads new_rows from extract_supabase only.
dbutils.jobs.taskValues.set(key="kv_landed_rows", value=len(rows))

summary = {"extract_ts": extract_ts, "landed_rows": len(rows), "path": path}
print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary))
