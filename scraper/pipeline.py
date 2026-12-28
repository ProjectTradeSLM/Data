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
# Each entry is a dict passed to ingest_one:
#   source  - key name (also the JSONL file name)
#   asset   - macro/asset tag for Redis ctx:* keys
#   youtube_url - YouTube channel URL or video URL for the Apify actor
#   actor_id   - Apify actor id
SOURCES = [
    # Specific known live/semi-live videos from web search (Dec 2026) — each has a transcript and can be polled repeatedly.
    # The Apify youtube-transcript-scraper returns full non_timestamped text; SUCCESS: $0.001 per video.
    {
        "source": "youtube-tradewithpat-blpck",
        "asset": "trade-with-pat",
        "youtube_url": "https://www.youtube.com/watch?v=BlPCKsQ0Lb0",
        "actor_id": "zPumutvB61fpEsglh",
    },
    {
        "source": "youtube-tradewithpat-fdv",
        "asset": "trade-with-pat",
        "youtube_url": "https://www.youtube.com/watch?v=-FdVDyf9dj4",
        "actor_id": "zPumutvB61fpEsglh",
    },
    {
        "source": "youtube-patrickwieland-vlyko",
        "asset": "patrick-wieland",
        "youtube_url": "https://www.youtube.com/watch?v=VL_yKoSv9pw",
        "actor_id": "zPumutvB61fpEsglh",
    },
    {
        "source": "youtube-tradeify-7baa",
        "asset": "tradeify-tv",
        "youtube_url": "https://www.youtube.com/watch?v=7BAA0QQjsbc",
        "actor_id": "zPumutvB61fpEsglh",
    },
    {
        "source": "youtube-lorenzo-uvnj",
        "asset": "lorenzo-corrado",
        "youtube_url": "https://www.youtube.com/watch?v=UvnjY3ONPWw",
        "actor_id": "zPumutvB61fpEsglh",
    },
    {
        "source": "youtube-irone-5h5n",
        "asset": "irone-ilagan",
        "youtube_url": "https://www.youtube.com/watch?v=5H5Nx2vvjxM",
        "actor_id": "zPumutvB61fpEsglh",
    },
    # NOTE: Channel URLs (@handle) are NOT included because the actor returns error entries
    # ("Channel does not have a videos tab"). They are kept commented here for future reference:
    # {"source": "youtube-simply-forex", ...}, etc.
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

    for entry in SOURCES:
        source = entry["source"]
        asset = entry["asset"]
        youtube_url = entry.get("youtube_url")
        actor_id = entry.get("actor_id")
        items: list[dict] = []
        if actor_id and APIFY_API_TOKEN and youtube_url:
            from .apify_client import ApifyClient

            client = ApifyClient()
            run = client.run_actor(actor_id, {"youtube_url": youtube_url})
            if run:
                run_id = run.get("data", {}).get("id")
                if run_id:
                    # Poll run status until it finishes (max ~120s)
                    deadline = time.time() + 120
                    status = None
                    while time.time() < deadline:
                        status = client.run_status(actor_id, run_id)
                        if not status:
                            break
                        s = (status.get("data", {}).get("status") or "").upper()
                        if s in ("SUCCEEDED", "FAILED", "ABORTED", "TIMED-OUT"):
                            break
                        time.sleep(5)
                    if status and (status.get("data", {}).get("status") or "").upper() == "SUCCEEDED":
                        items = client.dataset_items(actor_id, run_id)

        for item in items:
            # Apify YouTube actors may return error entries (e.g. channel without videos tab).
            # Skip anything that didn't succeed.
            if not item.get("success"):
                continue
            # Transcript lives in non_timestamped[0] (plain text) or timestamped list of {text,...}.
            raw_text = item.get("non_timestamped")
            if not raw_text:
                ts = item.get("timestamped") or []
                raw_text = " ".join(seg.get("text", "") for seg in ts)
            if isinstance(raw_text, list):
                text = raw_text[0] if raw_text else ""
            elif isinstance(raw_text, str):
                text = raw_text
            else:
                text = str(raw_text or "")
            text = strip_markup(text)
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
                    "url": item.get("url", youtube_url),
                    "video_id": item.get("video_id", ""),
                    "channel_name": item.get("channel_name", ""),
                    "channel_url": item.get("channel_url", ""),
                    "title": item.get("title", ""),
                    "fetched_at": int(fetched_at),
                    "content_hash": ch,
                    "content_text": text,
                    "metadata": {
                        "category": "youtube-transcript",
                        "asset": asset,
                        "tags": [asset, item.get("source_type", "")],
                        "duration_seconds": item.get("video_duration_seconds"),
                        "was_live": item.get("was_live"),
                    },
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
