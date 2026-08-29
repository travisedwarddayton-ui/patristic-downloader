"""Persistent saturating downloader: ONE long-lived process, warm connection
pool, continuous refill. Fixes the sawtooth of repeated cold-start batches so
throughput stays high and the meter reads a sustained number.

- A refiller task claims pending URLs from the manifest and feeds an asyncio
  queue, keeping `queue_hwm` items buffered at all times.
- `workers` coroutines pull from the queue and download through a single shared
  aiohttp session (connections stay warm across files).
- The meter prints real MB/s and % of the gigabit ceiling once per second.

Run until Ctrl-C / SIGTERM; fully resumable via the manifest.
"""
from __future__ import annotations
import asyncio
import shutil
import time
from pathlib import Path

import aiohttp

from .manifest import Manifest
from .download import _fetch, Meter, UA

# Hard fail-safe: never let the drive exceed this fraction full. The user
# authorized up to 90%; we stop CLAIMING new work at that line so downloads in
# flight finish but nothing new starts, protecting the box.
DISK_MAX_USED = 0.90


def _disk_used_frac(path: Path) -> float:
    try:
        u = shutil.disk_usage(path)
        return u.used / u.total
    except Exception:
        return 0.0


async def _refiller(mf: Manifest, q: asyncio.Queue, queue_hwm: int, out_dir: Path,
                    stop: asyncio.Event, log, rid: int = 0):
    """Keep the in-memory queue near-full so the worker pool never starves
    (starvation = the throughput 'pulsation'). Refills whenever the queue drops
    below a low-water mark, in tight loop with a tiny sleep."""
    paused = False
    low_water = queue_hwm // 2
    while not stop.is_set():
        used = _disk_used_frac(out_dir)
        if used >= DISK_MAX_USED:
            if not paused:
                log(f"[refiller] DISK {used*100:.1f}% >= {DISK_MAX_USED*100:.0f}% "
                    f"-- pausing new claims (fail-safe)")
                paused = True
            await asyncio.sleep(10)
            continue
        if paused:
            log(f"[refiller] disk back to {used*100:.1f}% -- resuming")
            paused = False
        if q.qsize() <= low_water:
            rows = mf.claim(queue_hwm - q.qsize())
            for url, host in rows:
                await q.put((url, host))
            if not rows:
                await asyncio.sleep(0.5)   # nothing pending yet; feeders catching up
            else:
                await asyncio.sleep(0.02)  # topped up; check again promptly
        else:
            await asyncio.sleep(0.05)


async def _worker(session, q, mf, meter, out_dir, gsem, hsems, host_limit, stop, log):
    from collections import defaultdict  # local to keep signature simple
    while not stop.is_set():
        try:
            url, host = await asyncio.wait_for(q.get(), timeout=2.0)
        except asyncio.TimeoutError:
            continue
        try:
            await _fetch(session, url, host, mf, meter, out_dir, gsem, hsems,
                         host_limit, log)
        finally:
            q.task_done()


async def saturate(mf: Manifest, out_dir: Path, *, workers=256, host_limit=64,
                   queue_hwm=6000, timeout=180, target_gbps=0.125, log=print):
    from collections import defaultdict
    reset = mf.reset_active()
    if reset:
        log(f"[saturate] reset {reset} stale active->pending")
    log(f"[saturate] workers={workers} per-host={host_limit} hwm={queue_hwm} "
        f"ceiling={target_gbps*1000:.0f} MB/s")
    gsem = asyncio.Semaphore(workers)
    hsems: dict[str, asyncio.Semaphore] = defaultdict(lambda: asyncio.Semaphore(host_limit))
    meter = Meter(target_gbps=target_gbps, log=log)
    q: asyncio.Queue = asyncio.Queue(maxsize=queue_hwm)
    stop = asyncio.Event()
    conn = aiohttp.TCPConnector(limit=workers, limit_per_host=host_limit,
                                ttl_dns_cache=300, force_close=False)
    to = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=timeout)
    start = time.time()
    async with aiohttp.ClientSession(connector=conn, timeout=to,
                                     headers={"User-Agent": UA}) as session:
        meter_task = asyncio.create_task(meter.run(mf, start))
        refill_task = asyncio.create_task(_refiller(mf, q, queue_hwm, out_dir, stop, log))
        wtasks = [asyncio.create_task(
            _worker(session, q, mf, meter, out_dir, gsem, hsems, host_limit, stop, log))
            for _ in range(workers)]
        try:
            # run until externally cancelled (SIGTERM/Ctrl-C)
            while True:
                await asyncio.sleep(5)
        except (asyncio.CancelledError, KeyboardInterrupt):
            pass
        finally:
            stop.set()
            meter.stop()
            for t in wtasks:
                t.cancel()
            refill_task.cancel()
            meter_task.cancel()
    log(f"[saturate] stopped after {(time.time()-start)/60:.1f} min | "
        f"{meter.files} files | {meter.bytes/1e9:.2f} GB")
