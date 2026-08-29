"""Content-based attribution via the local 30B LLM — read the text, not the filename.

Filenames are unreliable (``30104425.pdf``, ``23902-en-01.pdf``) and many texts
are in Greek or Latin. The LLM reads the document's front matter (title page,
opening) — which it handles in Greek/Latin/English — and returns a STRUCTURED,
GROUNDED verdict: is this a genuine patristic PRIMARY source, and if so, its
author (Father), work title, language, tradition, century. If it can't tell, it
says so and the caller quarantines it. We never guess.

Author is reconciled to the EXISTING corpus slug when the Father is already
present (so we extend, not duplicate/clobber, the Philokalia corpus).
"""
from __future__ import annotations

import json
import os
import re

import httpx

CHAT_URL = os.environ.get("PATRISTIC_CHAT_URL", "http://127.0.0.1:8000/v1/chat/completions")
CHAT_MODEL = os.environ.get("PATRISTIC_CHAT_MODEL", "qwen3-30b")

_SYSTEM = (
    "You are a patristics cataloguer. You will be given the OPENING TEXT of a PDF "
    "(it may be in Greek, Latin, or English). Identify the work with scholarly care. "
    "Return ONLY a compact JSON object, no prose, with keys:\n"
    '  is_primary_source (bool): true only if this is a PRIMARY patristic/early-Christian '
    "text (a Church Father's own writing or a translation of it). False for modern "
    "scholarship/articles, book previews, catalogs, front-matter-only, or non-Christian text.\n"
    '  author (string): the Church Father / ancient author\'s name in standard English '
    'form (e.g. "John Chrysostom", "Maximus the Confessor"); "" if not identifiable.\n'
    '  title (string): the work\'s actual title (translate a Greek/Latin title to English, '
    "keeping the original in parentheses if visible); \"\" if unknown.\n"
    '  language (string): primary language of the body text — "Greek", "Latin", "English", '
    'or other.\n'
    '  tradition (string): one of "eastern_orthodox", "roman_catholic", "syriac", or "" if unsure.\n'
    '  century (string): composition century like "4c", "7c", "" if unsure.\n'
    '  confidence (number 0-1): your confidence in author+title.\n'
    "Be honest: if the opening is ambiguous or clearly not a primary source, set "
    "is_primary_source=false and leave fields empty. Do NOT invent an author."
)

_JSON = re.compile(r"\{.*\}", re.S)


def attribute_llm(opening_text: str, *, filename_hint: str = "") -> dict | None:
    """Return the parsed verdict dict, or None if the LLM is unreachable."""
    prompt = opening_text[:6000]
    if filename_hint:
        prompt = f"[filename hint (may be meaningless): {filename_hint}]\n\n{prompt}"
    try:
        with httpx.Client(timeout=90) as c:
            r = c.post(CHAT_URL, json={
                "model": CHAT_MODEL,
                "messages": [{"role": "system", "content": _SYSTEM},
                             {"role": "user", "content": prompt}],
                "temperature": 0.1, "max_tokens": 400,
            })
            r.raise_for_status()
            content = r.json()["choices"][0]["message"]["content"]
    except Exception:
        return None
    m = _JSON.search(content or "")
    if not m:
        return None
    try:
        d = json.loads(m.group(0))
    except Exception:
        return None
    return d
