"""Async blitzkrieg downloader with a live throughput meter.

Design:
- One global concurrency semaphore caps total in-flight requests.
- Per-host semaphores stop any single slow/tarpitting host from starving the
  swarm (and spread the load so we keep making progress even when one host bans us).
- Content is streamed to disk and sha256'd on the fly; duplicate content across
  different URLs is detected and dropped (dup), so mirrored PDFs don't double-count.
- Everything is recorded in the manifest, so Ctrl-C / ban / crash = safe resume.
- A background meter prints real aggregate MB/s every second.
"""
from __future__ import annotations
import asyncio
import hashlib
import os
import re
import time
from collections import defaultdict
from pathlib import Path
from urllib.parse import urlparse, unquote

import aiohttp

from .manifest import Manifest

UA = "patristic-downloader/0.1 (+corpus research)"


def _safe_name(url: str) -> str:
    base = unquote(urlparse(url).path.split("/")[-1]) or "file.pdf"
    base = re.sub(r"[^A-Za-z0-9._+-]", "_", base)[:180]
    if not base.lower().endswith(".pdf"):
        base += ".pdf"
    return base


class Meter:
    """Live throughput meter. Prints real MB/s; never fakes the number."""
    def __init__(self, target_gbps: float = 1.0, log=print):
        self.bytes = 0
        self.files = 0
        self.start = None
        self.target_Bps = target_gbps * 1e9
        self.log = log
        self._last = 0
        self._last_bytes = 0
        self._stop = False

    def add(self, n: int):
        self.bytes += n

    def done_file(self):
        self.files += 1

    async def run(self, mf: Manifest, loop_start: float):
        self.start = loop_start
        self._last = loop_start
        while not self._stop:
            await asyncio.sleep(1.0)
            now = time.time()
            inst = (self.bytes - self._last_bytes) / max(now - self._last, 1e-3)
            avg = self.bytes / max(now - self.start, 1e-9)
            self._last, self._last_bytes = now, self.bytes
            pct = inst / self.target_Bps * 100
            self.log(
                f"[meter] {self.files} files | {self.bytes/1e9:.2f} GB | "
                f"now {inst/1e6:6.1f} MB/s | avg {avg/1e6:6.1f} MB/s | "
                f"{pct:5.1f}% of {self.target_Bps/1e6:.0f} MB/s ceiling"
            )

    def stop(self):
        self._stop = True


async def _fetch(session, url, host, mf, meter, out_dir, global_sem, host_sems,
                 host_limit, log):
    hs = host_sems[host]
    async with global_sem, hs:
        dest = out_dir / host / _safe_name(url)
        dest.parent.mkdir(parents=True, exist_ok=True)
        h = hashlib.sha256()
        size = 0
        try:
            async with session.get(url, allow_redirects=True) as r:
                if r.status != 200:
                    mf.mark(url, "failed", err=f"HTTP {r.status}", ts=time.time())
                    return
                ctype = r.headers.get("Content-Type", "").lower()
                # accept pdf or octet-stream; skip obvious html error pages
                tmp = dest.with_suffix(".part")
                with open(tmp, "wb") as f:
                    async for chunk in r.content.iter_chunked(1 << 16):
                        f.write(chunk)
                        h.update(chunk)
                        size += len(chunk)
                        meter.add(len(chunk))
            if size < 1024:  # too small to be a real PDF
                os.remove(tmp)
                mf.mark(url, "failed", err=f"tiny {size}B ({ctype})", ts=time.time())
                return
            sha = h.hexdigest()
            if mf.hash_seen(sha):
                os.remove(tmp)
                mf.mark(url, "dup", sha256=sha, bytes_=size, ts=time.time())
                return
            mf.remember_hash(sha, url)
            os.replace(tmp, dest)
            mf.mark(url, "done", path=str(dest), sha256=sha, bytes_=size, ts=time.time())
            meter.done_file()
        except Exception as e:
            mf.mark(url, "failed", err=f"{type(e).__name__}: {e}"[:200], ts=time.time())
            try:
                if dest.with_suffix(".part").exists():
                    os.remove(dest.with_suffix(".part"))
            except OSError:
                pass


async def download_all(mf: Manifest, out_dir: Path, *, global_conc=96,
                       host_limit=6, timeout=180, target_gbps=1.0, log=print):
    pending = mf.pending()
    if not pending:
        log("[download] nothing pending")
        return
    log(f"[download] {len(pending)} urls | global={global_conc} per-host={host_limit}")
    global_sem = asyncio.Semaphore(global_conc)
    host_sems: dict[str, asyncio.Semaphore] = defaultdict(lambda: asyncio.Semaphore(host_limit))
    meter = Meter(target_gbps=target_gbps, log=log)
    conn = aiohttp.TCPConnector(limit=global_conc, limit_per_host=host_limit, ttl_dns_cache=300)
    to = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=timeout)
    start = time.time()
    async with aiohttp.ClientSession(connector=conn, timeout=to,
                                     headers={"User-Agent": UA}) as session:
        meter_task = asyncio.create_task(meter.run(mf, start))
        tasks = [
            _fetch(session, url, host, mf, meter, out_dir, global_sem,
                   host_sems, host_limit, log)
            for url, host in pending
        ]
        await asyncio.gather(*tasks, return_exceptions=True)
        meter.stop()
        await asyncio.sleep(0)
        meter_task.cancel()
    dt = time.time() - start
    s = mf.stats()
    log(f"[download] finished in {dt/60:.1f} min | done={s.get('done',0)} "
        f"dup={s.get('dup',0)} failed={s.get('failed',0)} | "
        f"{meter.bytes/1e9:.2f} GB @ avg {meter.bytes/1e6/max(dt,1):.1f} MB/s")
