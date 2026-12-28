"""scraper/sanitize.py — strip markup from cached text before encoding.

Blueprint §4.4: text must be stripped before any embedding/encoding step so the
sidecar never ingests HTML/JSON scaffolding as "content".
"""

from __future__ import annotations

import re
import html

_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")


def strip_markup(text: str) -> str:
    """Remove HTML tags, decode entities, collapse whitespace."""
    if not text:
        return ""
    text = _TAG_RE.sub(" ", text)
    text = html.unescape(text)
    text = _WS_RE.sub(" ", text)
    return text.strip()
