"""scraper/dedupe.py — content-hash deduplication.

Maintains a small in-memory LRU of seen content hashes so repeated scraped items
never re-enter the Redis context cache (blueprint §4.1).
"""

from __future__ import annotations

from collections import OrderedDict

MAX_SEEN = 10_000


class Dedupe:
    def __init__(self, max_seen: int = MAX_SEEN):
        self._seen: OrderedDict[str, None] = OrderedDict()
        self.max_seen = max_seen

    def exists(self, content_hash: str) -> bool:
        return content_hash in self._seen

    def mark(self, content_hash: str) -> None:
        if content_hash in self._seen:
            self._seen.move_to_end(content_hash)
            return
        self._seen[content_hash] = None
        if len(self._seen) > self.max_seen:
            self._seen.popitem(last=False)
