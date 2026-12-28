"""scraper/config.py — runtime configuration for the scraper loop.

All timing and key-namespace values mirror the blueprint's Redis context-cache
section (Layer 3). Override via environment variables.
"""

from __future__ import annotations

import os
from pathlib import Path


def _load_env(dotenv: Path | str | None = None) -> None:
    """Tiny dotenv loader: read KEY=value lines into os.environ if not already set."""
    if dotenv is None:
        dotenv = Path(__file__).resolve().parents[1] / ".env"
    dotenv = Path(dotenv)
    if not dotenv.exists():
        return
    for raw in dotenv.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


_load_env()

# --- Timing ---
CADENCE_SEC = int(os.getenv("SCRAPER_CADENCE_SEC", "45"))   # poll cadence (30–60s recommended)
MAX_AGE_SEC = int(os.getenv("SCRAPER_MAX_AGE_SEC", "300"))  # staleness veto threshold (seconds)

# --- Redis ---
REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
KEY_NAMESPACE = os.getenv("SCRAPER_KEY_NAMESPACE", "ctx")
HEARTBEAT_KEY = f"{KEY_NAMESPACE}:scraper:heartbeat"
HEARTBEAT_TTL_SEC = int(os.getenv("SCRAPER_HEARTBEAT_TTL_SEC", "120"))

# --- Key templates ---
MACRO_KEY_TEMPLATE = f"{KEY_NAMESPACE}:macro:{{asset}}:latest"   # e.g. ctx:macro:usd:latest
FEED_KEY_TEMPLATE = f"{KEY_NAMESPACE}:feed:{{asset}}:flag"        # e.g. ctx:feed:eurusd:flag

# --- Memory guards (blueprint §4.3) ---
MAXMEMORY_POLICY = os.getenv("REDIS_MAXMEMORY_POLICY", "volatile-ttl")

# --- Apify ---
APIFY_API_TOKEN = os.getenv("APIFY_API_TOKEN", "")
APIFY_BASE_URL = "https://api.apify.com/v2"