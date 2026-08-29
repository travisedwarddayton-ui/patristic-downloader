"""Paragraph-aware chunking for embedding.

~1400-char windows with ~150-char overlap, split on paragraph then sentence
boundaries so a chunk is a coherent unit of thought (the retrieval + concept
grammar both work best on whole-thought spans). ``ref`` is a human citation
("<Work> §N") so the Coach can cite it.
"""
from __future__ import annotations

import re

TARGET = 1400
OVERLAP = 150
MIN_CHUNK = 200

_PARA = re.compile(r"\n\s*\n")
_SENT = re.compile(r"(?<=[.!?])\s+")


_HARD_CAP = TARGET * 3    # a single unit must never exceed this (defends the embedder)


def _hard_slice(s: str) -> list[str]:
    """Last-resort split for text with no paragraph/sentence boundaries (e.g. a
    run with no punctuation) so no chunk can overflow the embedder's token limit."""
    return [s[i:i + TARGET] for i in range(0, len(s), TARGET)]


def chunk_text(text: str, work_title: str) -> list[dict]:
    paras = [p.strip() for p in _PARA.split(text) if p.strip()]
    units: list[str] = []
    for p in paras:
        if len(p) <= TARGET:
            units.append(p)
        else:
            buf = ""
            for s in _SENT.split(p):
                if len(s) > _HARD_CAP:            # unsplittable run → hard slice
                    if buf:
                        units.append(buf.strip()); buf = ""
                    units.extend(_hard_slice(s)); continue
                if len(buf) + len(s) + 1 > TARGET and buf:
                    units.append(buf.strip()); buf = s
                else:
                    buf = f"{buf} {s}".strip()
            if buf:
                units.append(buf.strip())

    # pack small units up to TARGET, carry OVERLAP tail between chunks
    chunks: list[dict] = []
    buf = ""
    for u in units:
        if len(buf) + len(u) + 1 > TARGET and len(buf) >= MIN_CHUNK:
            chunks.append(buf.strip())
            tail = buf[-OVERLAP:]
            buf = f"{tail} {u}".strip()
        else:
            buf = f"{buf} {u}".strip()
    if buf.strip():
        chunks.append(buf.strip())

    out = []
    for i, c in enumerate(chunks):
        if len(c) < MIN_CHUNK and out:            # fold a runt into the previous
            out[-1]["text"] = (out[-1]["text"] + " " + c).strip()
            continue
        out.append({"ordinal": i, "ref": f"{work_title} §{i + 1}", "text": c})
    # renumber ordinals after any folds
    for i, c in enumerate(out):
        c["ordinal"] = i
        c["ref"] = f"{work_title} §{i + 1}"
    return out
