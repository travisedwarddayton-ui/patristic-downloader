"""Bulk feeder: archive.org search API -> thousands of open PDF URLs in seconds.

DuckDuckGo trickles ~7 URLs per rate-limited query, which starves the downloader
(throughput drops to 0 between bursts). This feeder pages archive.org's
advancedsearch API -- each call returns hundreds of identifiers -- and enqueues
the derived-PDF URL for each, keeping the download queue permanently full.

This is ONE source among many (DDG still runs); it is not archive-solo.
archive.org borrow-only items simply 404/401 at download time and are logged as
failed, so guessing the `<id>.pdf` name is cheap and safe.
"""
from __future__ import annotations
import json
import time
import urllib.parse
import urllib.request

from .manifest import Manifest

UA = {"User-Agent": "patristic-downloader/0.1 (+corpus research)"}

# Broad net over ALL Christian writing, restricted to openly-downloadable PDFs.
_OPEN = 'mediatype:texts AND -collection:inlibrary AND format:"Text PDF"'
QUERIES = [
    f'subject:("church fathers") AND {_OPEN}',
    f'subject:(patristics OR patrology) AND {_OPEN}',
    f'subject:("ante-nicene" OR "nicene fathers") AND {_OPEN}',
    f'subject:("early christian" OR "early church") AND {_OPEN}',
    f'subject:(theology AND christian) AND {_OPEN}',
    f'subject:(christianity OR "christian literature") AND {_OPEN}',
    f'subject:(sermons OR homilies OR liturgy OR liturgical) AND {_OPEN}',
    f'subject:(monasticism OR "desert fathers" OR asceticism) AND {_OPEN}',
    f'subject:(scholasticism OR "medieval theology" OR mysticism) AND {_OPEN}',
    f'subject:(orthodox OR byzantine OR "eastern church") AND christian AND {_OPEN}',
    f'subject:(catholic OR "catholic church") AND (fathers OR theology OR doctrine) AND {_OPEN}',
    f'subject:(reformation OR puritan OR "church history") AND {_OPEN}',
    f'subject:(bible OR scripture OR commentary) AND (patristic OR "church fathers" OR ancient) AND {_OPEN}',
    f'creator:(Augustine OR Chrysostom OR Origen OR Tertullian OR Athanasius OR Basil OR Jerome OR Ambrose OR Aquinas OR Bonaventure) AND {_OPEN}',
    f'creator:(Luther OR Calvin OR Wesley OR Newman OR Chesterton OR "Gregory") AND {_OPEN}',
    f'("church fathers" OR patristic OR "early christian" OR "christian theology") AND {_OPEN}',
    f'collection:(cdl OR toronto OR europeanlibraries OR JohnAdams OR pratchett) AND (fathers OR patristic OR christian OR theology) AND {_OPEN}',
    f'(Migne OR "Patrologia" OR "Sources Chretiennes" OR "Ante-Nicene" OR "Post-Nicene") AND {_OPEN}',
]


def _get(url: str):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60)


def feed(mf: Manifest, *, rows: int = 500, max_pages: int = 8, log=print) -> int:
    added = 0
    for q in QUERIES:
        for page in range(1, max_pages + 1):
            url = ("https://archive.org/advancedsearch.php?q=" + urllib.parse.quote(q) +
                   f"&fl[]=identifier&rows={rows}&page={page}&output=json")
            try:
                resp = json.load(_get(url))["response"]
            except Exception as e:
                log(f"[bulk_ia] query err p{page}: {type(e).__name__}")
                time.sleep(2)
                continue
            docs = resp.get("docs", [])
            if not docs:
                break
            batch = []
            for d in docs:
                ident = d["identifier"]
                # derived-PDF naming: <id>.pdf covers most scanned text items
                u = f"https://archive.org/download/{ident}/{ident}.pdf"
                batch.append((u, "archive.org", "bulk_ia"))
            n = mf.add_urls(batch)
            added += n
            log(f"[bulk_ia] q='{q[:34]}' p{page} numFound={resp.get('numFound')} +{n} (total +{added})")
            time.sleep(1.0)
    log(f"[bulk_ia] done: {added} new archive.org PDF urls queued")
    return added


if __name__ == "__main__":
    import sys
    db = sys.argv[1] if len(sys.argv) > 1 else "data/manifest/manifest.db"
    feed(Manifest(db))
