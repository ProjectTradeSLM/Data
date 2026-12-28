"""scraper/apify_client.py — thin HTTP client for the Apify API.

Reads the token from ``APIFY_API_TOKEN`` (env or .env). Uses plain ``urllib``
so there is no Python SDK dependency. When the token is empty the client
returns empty results instead of failing — the loop keeps running, deduped
and heartbeating, so the sidecar never sees a silent crash.

Endpoints used (blueprint §4.1):
  POST   /acts/{actorId}/runs          — run a scraping actor
  GET    /acts/{actorId}/runs/{runId}  — poll run status
  GET    /acts/{actorId}/runs/{runId}/dataset/items — fetch collected items
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any

from .config import APIFY_API_TOKEN, APIFY_BASE_URL


class ApifyClient:
    def __init__(self, token: str | None = None):
        self.token = token or APIFY_API_TOKEN

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def run_actor(self, actor_id: str, input_json: dict[str, Any]) -> dict[str, Any] | None:
        if not self.token:
            return None
        url = f"{APIFY_BASE_URL}/acts/{actor_id}/runs"
        data = json.dumps(input_json).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=self._headers(), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode())
        except urllib.error.HTTPError as e:
            print(f"[apify] HTTP {e.code} running {actor_id}: {e.read()[:200]!r}")
        except Exception as e:  # noqa: BLE001
            print(f"[apify] error running {actor_id}: {e!r}")
        return None

    def run_status(self, actor_id: str, run_id: str) -> dict[str, Any] | None:
        if not self.token:
            return None
        url = f"{APIFY_BASE_URL}/acts/{actor_id}/runs/{run_id}"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode())
        except Exception as e:  # noqa: BLE001
            print(f"[apify] error polling {run_id}: {e!r}")
        return None

    def dataset_items(self, actor_id: str, run_id: str) -> list[dict[str, Any]]:
        if not self.token:
            return []
        url = f"{APIFY_BASE_URL}/acts/{actor_id}/runs/{run_id}/dataset/items"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.loads(resp.read().decode())
        except Exception as e:  # noqa: BLE001
            print(f"[apify] error fetching dataset {run_id}: {e!r}")
        return []
