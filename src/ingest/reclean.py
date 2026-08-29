"""Backfill re-clean of ALREADY-STORED chunks whose text was ingested before the
running-header stripper existed (or improved). Operates IN PLACE on the graph:
recompute each work's document-level boilerplate set (running heads/footers recur
across pages), blank those lines out of every stored chunk, heal the newline gaps
into flowing prose, and queue the changed chunks for re-embedding.

Non-destructive & idempotent: only chunks whose text actually changes are written;
re-running on already-clean text is a no-op. The chunk's OLD embedding is kept
(so the work stays reader-visible) but ``embed_status`` flips to 'pending' so the
running drive() daemon re-embeds it on its normal cycle — the vector then matches
the clean text. No re-attribution, no re-chunking, chunk ids unchanged.
"""
from __future__ import annotations

import re
from collections import Counter

from . import store
from .textclean import _NORM, _PAGE_MARKER, _PURE_MARK, strip_inline_markers

_SECT = re.compile(r"\s+(?=\d{1,3}\.\s+[\"'“‘A-ZΑ-Ω])")


def _doc_boiler(texts: list[str], *, min_repeat: int = 4, max_len: int = 95) -> set[str]:
    """Normalised lines that recur across the WHOLE work → running headers/footers."""
    freq = Counter(_NORM(l) for t in texts for l in t.split("\n") if l.strip())
    return {k for k, c in freq.items() if c >= min_repeat and 0 < len(k) <= max_len}


def _reclean_one(txt: str, boiler: set[str]) -> str:
    """Blank boilerplate + bare page markers, then heal wraps — same transform as
    textclean.clean_text but driven by a pre-computed doc-level boiler set (a
    single chunk alone can't see a header repeat, so frequency must come from the
    whole document)."""
    txt = strip_inline_markers(txt)
    out = []
    for l in txt.split("\n"):
        ns = _NORM(l)
        if not ns:
            out.append("")
            continue
        if _PAGE_MARKER.fullmatch(ns) or _PURE_MARK.match(ns) or ns in boiler:
            out.append("")
        else:
            out.append(l)
    s = "\n".join(out)
    s = re.sub(r"\s*\n\s*", " ", s)             # heal wraps + the gaps headers left
    s = re.sub(r"[ \t]{2,}", " ", s)
    s = _SECT.sub("\n\n", s)                     # keep numbered sections as breaks
    return s.strip()


def reclean_work(slug: str, *, dry_run: bool = False) -> dict:
    g = store.graph()
    rows = g.query("MATCH (k:PatristicChunk {work_slug:$s}) "
                   "RETURN k.id, k.text ORDER BY k.ordinal", {"s": slug}).result_set
    texts = [t for _, t in rows if t]
    if not texts:
        return {"slug": slug, "chunks": 0, "changed": 0}
    boiler = _doc_boiler(texts)
    changed = []
    for cid, txt in rows:
        if not txt:
            continue
        new = _reclean_one(txt, boiler)
        # write even when new == "" : a chunk that cleans to empty was PURE running
        # header (no body) — blanking it removes the residual [V#]/header noise; the
        # empty text is gibberish-gated out of the embedder, invisible to the reader.
        if new != txt:
            changed.append((cid, new))
    if not dry_run and changed:
        for cid, new in changed:
            g.query("MATCH (k:PatristicChunk {id:$i}) "
                    "SET k.text=$t, k.embed_status='pending'", {"i": cid, "t": new})
    return {"slug": slug, "chunks": len(rows), "changed": len(changed),
            "boiler_lines": len(boiler)}


def _affected_works(g) -> list[str]:
    """Ready works whose stored chunks still carry a recurring short line (residual
    running-header noise) — i.e. ingested before the stripper."""
    slugs = [r[0] for r in g.query("MATCH (w:Work) WHERE w.ready=true RETURN w.slug").result_set]
    hits = []
    for slug in slugs:
        texts = [r[0] for r in g.query(
            "MATCH (k:PatristicChunk {work_slug:$s}) RETURN k.text", {"s": slug}).result_set if r[0]]
        if not texts:
            continue
        boiler = _doc_boiler(texts)
        if any(any(_NORM(l) in boiler for l in t.split("\n") if l.strip()) for t in texts) \
           or any("[v" in t.lower() and re.search(r"\[[Vv]\d\]", t) for t in texts):
            hits.append(slug)
    return hits


def reclean_all(*, dry_run: bool = False) -> dict:
    g = store.graph()
    slugs = _affected_works(g)
    tot_chunks = tot_changed = 0
    per = []
    for slug in slugs:
        r = reclean_work(slug, dry_run=dry_run)
        tot_chunks += r["chunks"]; tot_changed += r["changed"]
        if r["changed"]:
            per.append((r["changed"], slug))
    per.sort(reverse=True)
    return {"works": len(slugs), "chunks": tot_chunks, "chunks_recleaned": tot_changed,
            "dry_run": dry_run, "top": per[:15]}
