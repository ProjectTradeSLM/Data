"""scraper/pipeline.py — main scraper loop.

Blueprint §4.1: background ingestion on a slow cadence (30–60s or event-driven),
deduplicated by content hash, respecting rate limits and backoff rules.
Writes:
  - Redis context cache (ctx:* keys with TTL + scraper:heartbeat)
  - JSONL raw log (data/raw/<source>.jsonl) for replay / audit
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

from .config import (
    APIFY_API_TOKEN,
    CADENCE_SEC,
    FEED_KEY_TEMPLATE,
    HEARTBEAT_KEY,
    HEARTBEAT_TTL_SEC,
    MAX_AGE_SEC,
    MACRO_KEY_TEMPLATE,
    REDIS_URL,
)
from .dedupe import Dedupe
from .redis_cache import RedisCache
from .sanitize import strip_markup

RAW_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "raw")
os.makedirs(RAW_DIR, exist_ok=True)

# --- Sources to poll (extend as needed) ---
# Each entry: (source_name, asset_tag, apify_actor_id_or_none)
SOURCES = [
    # Example: a macro/news actor — fill actor IDs when Apify key is ready:
    # ("macro:usd:cpi", "usd", None),
    # ("feed:eurusd", "eurusd", None),
]


def content_hash(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def write_jsonl(source: str, record: dict) -> None:
    path = os.path.join(RAW_DIR, f"{source}.jsonl")
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def ingest_once(cache: RedisCache, dedupe: Dedupe) -> int:
    """One poll cycle. Returns number of new items cached."""
    new_count = 0
    fetched_at = time.time()

    for source, asset, actor_id in SOURCES:
        items: list[dict] = []
        if actor_id and APIFY_API_TOKEN:
            from .apify_client import ApifyClient

            client = ApifyClient()
            # Placeholder wiring — actor input schema varies by actor.
            run = client.run_actor(actor_id, {"source": source})
            if run:
                run_id = run.get("data", {}).get("id")
                if run_id:
                    status = client.run_status(actor_id, run_id)
                    if status:
                        items = client.dataset_items(actor_id, run_id)

        for item in items:
            text = strip_markup(item.get("content_text") or item.get("text") or "")
            if not text:
                continue
            ch = content_hash(text)
            if dedupe.exists(ch):
                continue
            dedupe.mark(ch)

            # JSONL audit log
            write_jsonl(
                source,
                {
                    "source": source,
                    "url": item.get("url", ""),
                    "fetched_at": int(fetched_at),
                    "content_hash": ch,
                    "content_text": text,
                    "metadata": item.get("metadata", {"category": "macro", "tags": [asset]}),
                },
            )

            # Redis context cache (namespaced TTL keys)
            ttl = max(MAX_AGE_SEC, 60)
            cache.write_macro(asset, text, ttl, fetched_at)
            cache.write_feed(asset, text, ttl, fetched_at)
            new_count += 1

    # Heartbeat — proves the loop is alive (blueprint §4.3)
    cache.heartbeat(HEARTBEAT_TTL_SEC)
    return new_count


def run_forever(cache: RedisCache, dedupe: Dedupe) -> None:
    print(f"[pipeline] loop cadence={CADENCE_SEC}s max_age={MAX_AGE_SEC}s", flush=True)
    while True:
        try:
            n = ingest_once(cache, dedupe)
            if n:
                print(f"[pipeline] cached {n} new item(s)", flush=True)
        except Exception as exc:  # noqa: BLE001 — loop must not die
            print(f"[pipeline] cycle error: {exc!r}", flush=True)
        time.sleep(CADENCE_SEC)


def main() -> None:
    cache = RedisCache(REDIS_URL)
    if not cache.ping():
        print("[pipeline] WARNING: Redis not reachable at %s — cache writes will fail" % REDIS_URL, flush=True)
    dedupe = Dedupe()
    run_forever(cache, dedupe)


if __name__ == "__main__":
    main()
