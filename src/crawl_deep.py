"""Recursive, same-host BFS crawler -- drains the big troves.

crawl_hosts only looked at each PDF's immediate parent dir. This follows HTML
links within a host (bounded by page budget + depth) and harvests every .pdf it
finds. Pointed at documentacatholicaomnia.eu (Migne PL/PG, Sources Chretiennes,
etc.) it enumerates tens of thousands of PDFs on that single independent pipe;
pointed at ccel / roger-pearse / newhumanity it drains those too.

Each host is crawled independently and concurrently, so this both DISCOVERS
masses of URLs and spreads them across independent throttles -> sustained
saturation.
"""
from __future__ import annotations
import asyncio
import re
from urllib.parse import urljoin, urlparse

import aiohttp

from .manifest import Manifest

UA = "patristic-downloader/0.1 (+corpus research)"
HREF = re.compile(r'''(?:href|src)=["']([^"'#]+)["']''', re.I)

# High-yield hosts to enumerate exhaustively (seeded even if not yet in manifest).
SEED_HOSTS = [
    "http://www.documentacatholicaomnia.eu/",
    "https://www.newhumanityinstitute.org/",
    "https://www.ccel.org/",
    "https://www.roger-pearse.com/weblog/",
    "https://www.tertullian.org/",
    "https://earlychurch.org.uk/",
    "https://www.earlychristianwritings.com/",
    "https://www.prenicea.net/",
]


def _is_pdf(u: str) -> bool:
    return u.lower().split("?")[0].endswith(".pdf")


def _same_host(a: str, b: str) -> bool:
    return (urlparse(a).hostname or "") == (urlparse(b).hostname or "")


async def _crawl_host(session, root, mf, sem, max_pages, max_depth, log):
    seen: set[str] = set()
    frontier: list[tuple[str, int]] = [(root, 0)]
    pdfs_added = 0
    pages = 0
    host = urlparse(root).hostname or root
    while frontier and pages < max_pages:
        url, depth = frontier.pop()
        if url in seen or depth > max_depth:
            continue
        seen.add(url)
        async with sem:
            try:
                async with session.get(url, allow_redirects=True) as r:
                    ct = r.headers.get("Content-Type", "").lower()
                    if r.status != 200 or "html" not in ct:
                        continue
                    html = await r.text(errors="ignore")
            except Exception:
                continue
        pages += 1
        batch = []
        links = HREF.findall(html)
        for link in links:
            absu = urljoin(url, link)
            if not absu.startswith("http"):
                continue
            if _is_pdf(absu):
                batch.append((absu, (urlparse(absu).hostname or "").lower(), "crawl_deep"))
            elif _same_host(root, absu) and absu not in seen and absu.lower().split("?")[0].endswith((".html", ".htm", "/")):
                if len(frontier) < max_pages * 3:
                    frontier.append((absu, depth + 1))
        if batch:
            pdfs_added += mf.add_urls(batch)
        if pages % 100 == 0:
            log(f"[deep] {host}: {pages} pages, +{pdfs_added} pdfs, frontier={len(frontier)}")
    log(f"[deep] {host}: DONE {pages} pages, +{pdfs_added} pdfs")
    return pdfs_added


async def crawl_deep(mf: Manifest, *, per_host_concurrency=16, host_parallel=8,
                     max_pages=4000, max_depth=8, extra_roots=None, log=print) -> int:
    roots = list(dict.fromkeys(SEED_HOSTS + (extra_roots or [])))
    log(f"[deep] recursive crawl of {len(roots)} hosts "
        f"(<= {max_pages} pages/host, depth {max_depth})")
    conn = aiohttp.TCPConnector(limit=per_host_concurrency * host_parallel, ttl_dns_cache=300)
    to = aiohttp.ClientTimeout(total=60)
    host_gate = asyncio.Semaphore(host_parallel)

    # ONE shared session for all hosts. (Per-host sessions sharing a single
    # connector break: the first to exit closes the connector for the rest.)
    async with aiohttp.ClientSession(connector=conn, timeout=to,
                                     headers={"User-Agent": UA}) as s:
        async def run_root(root):
            async with host_gate:
                sem = asyncio.Semaphore(per_host_concurrency)
                return await _crawl_host(s, root, mf, sem, max_pages, max_depth, log)

        results = await asyncio.gather(*[run_root(r) for r in roots], return_exceptions=True)
    total = sum(r for r in results if isinstance(r, int))
    log(f"[deep] TOTAL +{total} pdf urls across {len(roots)} hosts")
    return total


if __name__ == "__main__":
    import sys
    db = sys.argv[1] if len(sys.argv) > 1 else "data/manifest/manifest.db"
    asyncio.run(crawl_deep(Manifest(db)))
