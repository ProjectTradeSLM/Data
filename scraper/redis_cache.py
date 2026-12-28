"""scraper/redis_cache.py — Redis context-cache writer.

Writes namespaced TTL keys (blueprint §4.2):
  ctx:macro:<asset>:latest   (macro snapshots)
  ctx:feed:<asset>:flag      (feed flags / headlines)
  ctx:scraper:heartbeat      (liveness — short TTL)

Stale-read veto: if now - fetched_at > max_age, callers treat as veto.
"""

from __future__ import annotations

import time
from typing import Any

import redis


class RedisCache:
    def __init__(self, redis_url: str, namespace: str = "ctx"):
        self.client = redis.Redis.from_url(redis_url, decode_responses=True)
        self.namespace = namespace

    def write_macro(self, asset: str, value: str, ttl: int, fetched_at: float) -> None:
        key = f"{self.namespace}:macro:{asset}:latest"
        payload = f"{fetched_at}|{value}"
        self.client.setex(key, ttl, payload)

    def write_feed(self, asset: str, value: str, ttl: int, fetched_at: float) -> None:
        key = f"{self.namespace}:feed:{asset}:flag"
        payload = f"{fetched_at}|{value}"
        self.client.setex(key, ttl, payload)

    def heartbeat(self, ttl: int) -> None:
        key = f"{self.namespace}:scraper:heartbeat"
        self.client.setex(key, ttl, str(time.time()))

    def fetch_raw(self, key: str) -> str | None:
        return self.client.get(key)

    def is_stale(self, key: str, max_age_sec: int) -> tuple[bool, float | None]:
        """Return (is_stale, fetched_at) for a key's payload."""
        raw = self.fetch_raw(key)
        if not raw:
            return True, None
        try:
            fetched_at_str, _ = raw.split("|", 1)
            fetched_at = float(fetched_at_str)
        except (ValueError, AttributeError):
            return True, None
        return (time.time() - fetched_at) > max_age_sec, fetched_at

    def ping(self) -> bool:
        try:
            return self.client.ping()
        except Exception:
            return False
