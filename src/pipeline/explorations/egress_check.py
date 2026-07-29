# Databricks notebook source
# Build order step 1 (docs/design.md §9): prove that serverless compute can reach
# Supabase and Upstash over the public internet. Free Edition is serverless-only, and
# the docs hint that unverified accounts may have restricted outbound access, so this
# either proves or kills the extract design before anything is built on top of it.
#
# Prints status codes and row counts only. No telemetry values are ever printed here —
# see rule 2 in CLAUDE.md.

# COMMAND ----------

import requests

SCOPE = "portfolio-telemetry"

supabase_url = dbutils.secrets.get(SCOPE, "supabase_url")
supabase_key = dbutils.secrets.get(SCOPE, "supabase_secret_key")
upstash_url = dbutils.secrets.get(SCOPE, "upstash_rest_url")
upstash_token = dbutils.secrets.get(SCOPE, "upstash_rest_token")

# COMMAND ----------

import json

result = {}

# Supabase: read a single id from public.events via PostgREST. The service key is
# required — the anon key has no read path on this table.
r = requests.get(
    f"{supabase_url}/rest/v1/events",
    params={"select": "id", "limit": "1"},
    headers={"apikey": supabase_key, "Authorization": f"Bearer {supabase_key}"},
    timeout=30,
)
result["supabase_status"] = r.status_code
result["supabase_rows"] = len(r.json()) if r.ok else None
if not r.ok:
    result["supabase_error"] = r.text[:200]

# Upstash: a PING is enough to prove the REST endpoint is reachable and the read-only
# token is accepted. No key values are read.
r = requests.get(
    f"{upstash_url}/ping",
    headers={"Authorization": f"Bearer {upstash_token}"},
    timeout=30,
)
result["upstash_status"] = r.status_code
result["upstash_result"] = r.json().get("result") if r.ok else r.text[:200]

# The landing volume should already exist and be writable from serverless.
path = "/Volumes/portfolio_website/landing/raw/_egress_check"
try:
    dbutils.fs.mkdirs(path)
    dbutils.fs.rm(path, recurse=True)
    result["volume_writable"] = True
except Exception as e:  # surfaces as a failed check rather than a failed run
    result["volume_writable"] = False
    result["volume_error"] = str(e)[:200]

dbutils.notebook.exit(json.dumps(result))
