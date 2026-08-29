"""Clean extracted PDF text BEFORE chunking/embedding — so the stored chunks and
their vectors are clean, not just the on-screen render.

The worst offender in scanned/typeset patristic PDFs is the RUNNING HEADER/FOOTER
(e.g. "[V1] 256 St Diadochos of Photiki On Spiritual Knowledge…") that pdf text
extraction weaves straight into the middle of a sentence. Detection is general,
not overfitted: a short line whose digit-normalised form RECURS across the
document is boilerplate (the same header on every page); prose lines don't repeat
verbatim, so real text is preserved. Bare page/volume markers go too.
"""
from __future__ import annotations

import re
from collections import Counter

_NORM = lambda s: re.sub(r"\d+", "#", re.sub(r"\s+", " ", s.strip().lower()))
_PAGE_MARKER = re.compile(r"\[?v?\d+\]?[\s.,·:;•\-—]*$", re.I)
_PURE_MARK = re.compile(r"^[#\s.,·:;•\-—]+$")
# Bracketed volume markers ("[V1]", "[V2] 296") the frequency stripper misses when
# they sit INLINE inside a prose line (front-matter/index listings, mid-sentence
# page breaks). A bracketed single-letter+digits tag is never real patristic text,
# so strip it wherever it appears — with any bare page number that trails it.
_INLINE_MARK = re.compile(r"\[[Vv]\d+\]\s*\d*")


def strip_inline_markers(text: str) -> str:
    return _INLINE_MARK.sub("", text)


def strip_running_headers(text: str, *, min_repeat: int = 4, max_len: int = 95) -> str:
    """Blank out recurring headers/footers and bare page markers, line by line."""
    lines = text.split("\n")
    freq = Counter(_NORM(l) for l in lines if l.strip())

    def is_boiler(s: str) -> bool:
        ns = _NORM(s)
        if not ns:
            return False
        if _PAGE_MARKER.fullmatch(ns) or _PURE_MARK.match(ns):
            return True
        return len(ns) <= max_len and freq[ns] >= min_repeat

    return "\n".join("" if is_boiler(l) else l for l in lines)


def clean_text(text: str) -> str:
    """Full pre-chunk clean: strip running headers, then heal hard extraction
    line-breaks (including the gaps a removed header leaves) into flowing text so
    a header pulled from mid-sentence rejoins '…consciously senses…'. Numbered
    patristic sections keep a break so chunking respects them."""
    if not text:
        return text
    text = strip_inline_markers(text)
    text = strip_running_headers(text)
    text = re.sub(r"\s*\n\s*", " ", text)          # heal all wraps + header gaps
    text = re.sub(r"[ \t]{2,}", " ", text)
    # keep numbered sections (" 12. Capital…") as paragraph breaks for chunking
    text = re.sub(r"\s+(?=\d{1,3}\.\s+[\"'“‘A-ZΑ-Ω])", "\n\n", text)
    return text.strip()


_CTRL = {c for c in range(32)} - {9, 10, 13}   # control chars except tab/nl/cr


def _is_gib_region(s: str) -> bool:
    if not s:
        return False
    # control chars + Unicode Private-Use-Area glyphs = broken CID font ('shapes')
    bad = sum(1 for ch in s if ord(ch) in _CTRL or 0xE000 <= ord(ch) <= 0xF8FF)
    if bad / len(s) > 0.02:                         # >2% raw-glyph/control → broken font
        return True
    good = sum(1 for ch in s if ch.isalpha() or ch.isspace() or ch in ".,;:!?'\"()-—·")
    return good / len(s) < 0.55


def is_gibberish(text: str, *, sample: int = 8000) -> bool:
    """True when a PDF's text layer is broken-font garbage — raw glyph codes /
    control chars / PUA codepoints (e.g. '\\x03WRX\\x1ea…', 'TXLQDELWXU\\x0f') that
    extraction emits for CID fonts without a ToUnicode map. Such a PDF has REAL
    content but an unusable text layer → it must go to OCR, never the embedder.

    Samples the START, MIDDLE and END, not just the head: broken-font books often
    have a clean typeset title page while the BODY is garbage, so a head-only check
    (the old bug) let them pass into the graph. Gibberish in ANY region fails it."""
    if not text:
        return True
    if len(text) <= sample:
        return _is_gib_region(text)
    mid = len(text) // 2
    regions = [text[:sample], text[mid - sample // 2: mid + sample // 2], text[-sample:]]
    return any(_is_gib_region(r) for r in regions)


def header_noise_score(chunks: list[str], *, min_repeat: int = 4, max_len: int = 95) -> float:
    """QC signal: fraction of chunks that still contain a recurring short line
    (residual running-header noise). 0.0 = clean. Used by the ingest quality gate."""
    if not chunks:
        return 0.0
    lines = [l for c in chunks for l in c.split("\n")]
    freq = Counter(_NORM(l) for l in lines if l.strip())
    boiler = {k for k, c in freq.items() if c >= min_repeat and len(k) <= max_len and k}
    if not boiler:
        return 0.0
    hit = sum(1 for c in chunks if any(_NORM(l) in boiler for l in c.split("\n") if l.strip()))
    return round(hit / len(chunks), 3)
