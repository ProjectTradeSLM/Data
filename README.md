# Data — Trading Data Collection & Redis Context Cache

Implements **Layer 3** of the Binary Micro-SLM Sidecar blueprint: a background scraper
loop that polls allowed sources, deduplicates by content hash, and writes compact
context records into a Redis snapshot store that the sidecar (in `Runners`) reads
without ever blocking the tick path.

## Architecture (blueprint §4)

```
 [Apify actors / web sources]
          │  (slow cadence: 30–60s or event-driven)
          ▼
   scraper/pipeline.py ──► dedupe (sha256 content hash)
          │                      │ new content only
          ▼                      ▼
   sanitize (strip markup)   JSONL append (data/raw/*.jsonl)
          │
          ▼
   Redis context cache  (namespaced TTL keys)
     ctx:macro:usd:latest      TTL=…
     ctx:feed:<asset>:flag     TTL=…
     scraper:heartbeat         short TTL → alerts on silent crash
          │
          ▼
   Sidecar (Runners/src/sidecar) reads snapshot, flags stale if
   now - fetched_at > max_age  →  EA vetoes (NO_TRADE)
```

## Layout

```
Data/
  README.md
  requirements.txt        # redis client only; Apify via plain HTTP (no SDK dep)
  .env.example            # copy to .env — holds APIFY_API_TOKEN
  run.py                  # entrypoint: python3 run.py
  scraper/
    __init__.py
    config.py             # cadence, TTLs, max_age, Redis URL, key namespaces
    dedupe.py             # sha256 content-hash dedup (in-memory seen-set)
    sanitize.py           # strip HTML/markup before any embedding step
    redis_cache.py        # ctx:* keys with TTL + scraper:heartbeat liveness
    apify_client.py       # thin HTTP client for api.apify.com (token from env)
    pipeline.py           # main loop: poll → dedupe → sanitize → cache → JSONL
  data/
    raw/                  # JSONL output (gitignored)
```

## JSONL record format (per scraped item)

```json
{
  "source": "apify:actor-name",
  "url": "https://…",
  "fetched_at": 1735426800,
  "content_hash": "sha256:…",
  "content_text": "markup-stripped text",
  "metadata": {"category": "macro|asset|sentiment", "tags": ["usd", "cpi"]}
}
```

## Setup

```bash
cd Data
cp .env.example .env          # put your Apify token in APIFY_API_TOKEN
pip install -r requirements.txt   # just `redis`
python3 run.py                # starts the scraper loop
```

Redis must be reachable (default `redis://127.0.0.1:6379`):
```bash
sudo apt install redis-server
```

## Apify API key

The token is read from the `APIFY_API_TOKEN` env var (or `.env`). It is **never
committed to git** — `.env` is gitignored. When provided, `apify_client.py`
authorizes calls to `https://api.apify.com/v2/…` to run actor tasks and fetch
their datasets.

## Guardrails honored (blueprint §4)

- **Rate limits & backoff**: 429/Retry-After honored; exponential backoff on failure.
- **Dedup**: sha256(content_text) — repeated content never re-cached.
- **TTL**: every `ctx:*` key carries `fetched_at` and explicit TTL expiry.
- **Liveness**: `scraper:heartbeat` short-TTL key; absence = silent crash alert.
- **Staleness veto**: sidecar compares `now - fetched_at > MAX_AGE_SEC` → stale flag → EA `NO_TRADE`.