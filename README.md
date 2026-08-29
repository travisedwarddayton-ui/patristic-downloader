# patristic-downloader

DuckDuckGo-discovered, blitzkrieg-parallel PDF fetcher for patristic texts.
Feeds the `corpus-ontology` / Apostles patristic corpus (goal: ~10K PDFs).

## Architecture
```
seeds.py     2,721 queries  =  ~70 Fathers x ~35 works x templates + PD series
   |          "<author> <work> filetype:pdf"
   v
discover.py  DuckDuckGo (ddgs) -> harvest .pdf / archive.org-download URLs
   |          dedup into SQLite manifest (idempotent, resumable)
   v
download.py  asyncio + aiohttp; global + per-host semaphores; stream to disk;
   |          sha256 content-dedup; live MB/s meter; safe on ban/crash
   v
data/pdfs/<host>/<file>.pdf   +   data/manifest/manifest.db
```

## The real bottleneck
Not download bandwidth and **not** a 1 GB/s pipe (that's 8 Gbit/s — above a
gigabit uplink's 125 MB/s ceiling). The binding limit is **DuckDuckGo
rate-limiting discovery**: it blocks IP bursts, so `discover.py` paces at ~4s +
exponential backoff. Measured single-connection download from archive.org was
~6-9 MB/s; aggregate across many hosts is the real throughput lever.

## Run
```bash
source .venv/bin/activate
python run.py discover     # harvest URLs into the manifest
python run.py download     # drain pending (resumable; safe to re-run)
python run.py all          # both
python run.py stats        # status counts + GB on disk

# knobs
GLOBAL_CONC=128 HOST_LIMIT=8 TARGET_GBPS=1.0 python run.py download
```
Discovery and downloading run concurrently: start `discover`, then loop
`download` every ~30s to drain as URLs arrive. Everything is manifest-backed, so
Ctrl-C / ban / crash loses nothing — just re-run.

## Monitor throughput
`logs/download.log` prints a live meter every second:
`[meter] N files | X GB | now MB/s | avg MB/s | % of target`.
```

## Status/limits
- archive.org has many **borrow-only** items (HTTP 401) — logged as `failed`, skipped.
- No DRM circumvention: freely-hosted `filetype:pdf` results only.
- `dup` status = same content (sha256) already fetched via another mirror.
