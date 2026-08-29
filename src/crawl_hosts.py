"""Widen the source mix by harvesting sibling PDFs from hosts already discovered.

DDG surfaces one PDF per academic host; that PDF almost always lives in a folder
(or is linked from a page) holding many more. This crawler visits the parent
directory / landing page of every discovered PDF, extracts every .pdf link, and
enqueues them. Result: dozens of new URLs per host, spread across many
INDEPENDENT throttles -- which is exactly what lifts sustained saturation past
what any single host (e.g. archive.org) will give one client.
"""
from __future__ import annotations
import asyncio
import re
from urllib.parse import urljoin, urlparse

import aiohttp

from .manifest import Manifest

UA = "patristic-downloader/0.1 (+corpus research)"
PDF_HREF = re.compile(r'''href=["']([^"']+?\.pdf(?:\?[^"']*)?)["']''', re.I)


def _seed_pages(mf: Manifest, per_host_cap: int = 40) -> list[str]:
    """Parent directories + landing pages to crawl, deduped, capped per host so
    we don't hammer one host. Skips archive.org (already throttled/covered)."""
    with mf._conn() as c:
        rows = c.execute("SELECT DISTINCT url, host FROM urls").fetchall()
    pages: set[str] = set()
    per_host: dict[str, int] = {}
    for url, host in rows:
        if not host or "archive.org" in host:
            continue
        if per_host.get(host, 0) >= per_host_cap:
            continue
        p = urlparse(url)
        parent = f"{p.scheme}://{p.netloc}{p.path.rsplit('/', 1)[0]}/"
        if parent not in pages:
            pages.add(parent)
            per_host[host] = per_host.get(host, 0) + 1
    return sorted(pages)


async def _crawl_one(session, page, mf, sem, log):
    async with sem:
        try:
            async with session.get(page, allow_redirects=True) as r:
                if r.status != 200 or "html" not in r.headers.get("Content-Type", "").lower():
                    return 0
                html = await r.text(errors="ignore")
        except Exception:
            return 0
    host = urlparse(page).hostname or ""
    found = []
    for m in PDF_HREF.findall(html):
        absu = urljoin(page, m)
        if absu.lower().split("?")[0].endswith(".pdf"):
            found.append((absu, (urlparse(absu).hostname or "").lower(), "crawl_hosts"))
    if found:
        n = mf.add_urls(found)
        if n:
            log(f"[crawl] {host} +{n} pdfs")
        return n
    return 0


async def crawl(mf: Manifest, *, concurrency: int = 40, log=print) -> int:
    pages = _seed_pages(mf)
    log(f"[crawl] harvesting {len(pages)} directory/landing pages across hosts")
    sem = asyncio.Semaphore(concurrency)
    conn = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    to = aiohttp.ClientTimeout(total=45)
    async with aiohttp.ClientSession(connector=conn, timeout=to,
                                     headers={"User-Agent": UA}) as s:
        results = await asyncio.gather(*[_crawl_one(s, p, mf, sem, log) for p in pages],
                                       return_exceptions=True)
    total = sum(r for r in results if isinstance(r, int))
    log(f"[crawl] done: {total} new PDF urls from {len(pages)} pages")
    return total


if __name__ == "__main__":
    import sys
    db = sys.argv[1] if len(sys.argv) > 1 else "data/manifest/manifest.db"
    asyncio.run(crawl(Manifest(db)))
