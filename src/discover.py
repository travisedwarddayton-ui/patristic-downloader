"""Discovery: fire the seed queries at DuckDuckGo, harvest PDF URLs, store them.

DuckDuckGo is the only fragile part of the pipeline (it rate-limits scrapers),
so queries run with jittered backoff and the results stream into the manifest as
they arrive -- discovery is itself resumable and can run alongside downloading.
"""
from __future__ import annotations
import time
import random
from urllib.parse import urlparse

from ddgs import DDGS

from .manifest import Manifest
from .seeds import build_queries


def _host(url: str) -> str:
    try:
        return (urlparse(url).hostname or "").lower()
    except Exception:
        return ""


def _looks_pdf(url: str) -> bool:
    u = url.lower().split("?")[0]
    if u.endswith(".pdf"):
        return True
    # archive.org download links and documentacatholicaomnia paths are PDFs too
    if "/download/" in u and "archive.org" in u:
        return True
    if "documentacatholicaomnia.eu" in u and ("_pdf" in u or u.endswith("/")):
        return True
    return False


def discover(mf: Manifest, *, max_results: int = 25, sleep: float = 4.0,
             log=print) -> int:
    queries = build_queries()
    random.shuffle(queries)  # spread load across authors/hosts
    log(f"[discover] {len(queries)} seed queries (base sleep {sleep}s)")
    added_total = 0
    for i, q in enumerate(queries, 1):
        rows: list[tuple[str, str]] = []
        for attempt in range(5):
            try:
                res = DDGS().text(q, max_results=max_results)
                rows = [(r.get("href", ""), r.get("href", "")) for r in res]
                break
            except Exception as e:
                # DDG blocks bursts by IP; back off hard (up to ~60s) and retry
                wait = min(60.0, sleep * (2 ** attempt)) + random.random() * 3
                log(f"[discover] '{q[:38]}' retry {attempt} in {wait:.0f}s ({type(e).__name__})")
                time.sleep(wait)
        pdfs = [(u, _host(u), q) for u, _ in rows if u and _looks_pdf(u)]
        if pdfs:
            n = mf.add_urls(pdfs)
            added_total += n
            if i % 20 == 0 or n:
                log(f"[discover] {i}/{len(queries)} q='{q[:38]}' +{n} new (total pending≈{added_total})")
        time.sleep(sleep + random.random() * sleep)
    log(f"[discover] done: {added_total} new PDF urls queued")
    return added_total


if __name__ == "__main__":
    import sys
    db = sys.argv[1] if len(sys.argv) > 1 else "data/manifest/manifest.db"
    discover(Manifest(db))
