#!/usr/bin/env python3
"""patristic-downloader — DuckDuckGo-discovered, blitzkrieg-parallel PDF fetcher.

Usage:
  python run.py discover                 # harvest PDF urls from DuckDuckGo
  python run.py download                 # download everything pending
  python run.py all                      # discover then download
  python run.py stats                    # manifest status counts

Knobs (env):
  GLOBAL_CONC (default 96)   total in-flight downloads
  HOST_LIMIT  (default 6)    max concurrent per host
  TARGET_GBPS (default 1.0)  meter reference line
"""
from __future__ import annotations
import asyncio
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from src.manifest import Manifest          # noqa: E402
from src.discover import discover          # noqa: E402
from src.download import download_all      # noqa: E402
from src.saturate import saturate          # noqa: E402

ROOT = Path(__file__).parent
DB = ROOT / "data" / "manifest" / "manifest.db"
PDFS = ROOT / "data" / "pdfs"
LOG = ROOT / "logs" / "run.log"


def log(msg: str):
    line = f"{time.strftime('%H:%M:%S')} {msg}"
    print(line, flush=True)
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(LOG, "a") as f:
        f.write(line + "\n")


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "all"
    mf = Manifest(DB)
    gconc = int(os.environ.get("GLOBAL_CONC", 96))
    hlimit = int(os.environ.get("HOST_LIMIT", 6))
    target = float(os.environ.get("TARGET_GBPS", 1.0))

    if cmd in ("discover", "all"):
        discover(mf, log=log)
    if cmd in ("download", "all"):
        asyncio.run(download_all(mf, PDFS, global_conc=gconc, host_limit=hlimit,
                                 target_gbps=target, log=log))
    if cmd == "saturate":
        workers = int(os.environ.get("WORKERS", 256))
        asyncio.run(saturate(mf, PDFS, workers=workers, host_limit=hlimit,
                             target_gbps=target, log=log))
    if cmd == "stats":
        s = mf.stats()
        log(f"[stats] {s}")
        log(f"[stats] {s.get('bytes',0)/1e9:.2f} GB on disk across {s.get('done',0)} files")


if __name__ == "__main__":
    main()
