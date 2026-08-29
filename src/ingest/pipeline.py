"""Two-stage, resumable PDF → patristic_data ingestion.

Stage A (TEXT, no GPU): for each new PDF — extract, noise-gate, attribute to a
Father+Work, chunk, and write the text into patristic_data with
embed_status='pending'. Idempotent via a sha256 manifest; chunks MERGE by id.

Stage B (EMBED, GPU swap): swap the 4090 to the 8B embedder, embed every
pending chunk @4096d, write the vectors, then swap the 30B chat back. Batched
so the expensive swap happens once, not per-PDF.

Nothing is invented: unattributable or scanned PDFs are quarantined, not
guessed. Source provenance is pulled from the downloader manifest.
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
import threading as _threading
import time
from pathlib import Path

import re

from . import store
from .attribute import FATHERS, _NOISE_NAME, slugify
from .chunk import chunk_text
from .extract import extract_pdf
from .llm_attribute import attribute_llm
from .textclean import clean_text, header_noise_score

# canonical registry name (normalised) -> (slug, tradition, era)
_REG = {re.sub(r"[^a-z0-9]+", " ", name.lower()).strip(): (s, t, e)
        for name, (s, t, e, _al) in FATHERS.items()}
_ALIAS_REG = {re.sub(r"[^a-z0-9]+", " ", a).strip(): (s, t, e)
              for _n, (s, t, e, al) in FATHERS.items() for a in al}


def _canonical_father(author: str, tradition_hint: str, century_hint: str,
                      existing: dict[str, str]) -> tuple[str, str, str, str]:
    """Reconcile an LLM author name to (slug, name, tradition, era), reusing an
    EXISTING corpus slug when the Father is already present (never duplicate)."""
    norm = re.sub(r"[^a-z0-9]+", " ", (author or "").lower()).strip()
    if norm in existing:                      # already in the corpus → reuse slug
        return existing[norm], author, tradition_hint or "", century_hint or ""
    if norm in _REG:
        s, t, e = _REG[norm]; return s, author, t, e
    if norm in _ALIAS_REG:
        s, t, e = _ALIAS_REG[norm]; return s, author, t, e
    # genuinely new Father — mint a slug from the LLM-identified name
    return slugify(author), author, tradition_hint or "", century_hint or ""

ROOT = Path("/mnt/projects/dev/patristic-downloader")
PDF_DIR = ROOT / "data" / "pdfs"
OCR_TEXT_DIR = ROOT / "data" / "ocr_text"   # GPU-OCR sidecar text, keyed by sha256
INGEST_DB = ROOT / "data" / "ingest" / "ingest.db"
DL_MANIFEST = ROOT / "data" / "manifest" / "manifest.db"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS pdfs (
  sha256 TEXT PRIMARY KEY, path TEXT, status TEXT, father_slug TEXT, work_slug TEXT,
  quality TEXT, n_chunks INTEGER DEFAULT 0, conf REAL DEFAULT 0, err TEXT, ts REAL
);
CREATE INDEX IF NOT EXISTS idx_pdf_status ON pdfs(status);
CREATE TABLE IF NOT EXISTS filemeta (
  path TEXT PRIMARY KEY, size INTEGER, mtime REAL, sha256 TEXT
);
"""

_meta_lock = _threading.Lock()


def _sha_cached(c, path: str) -> str:
    """SHA256 keyed by (path,size,mtime) so a 112GB corpus is hashed ONCE, not
    every scan round. Re-hashes only when a file's size or mtime changes."""
    try:
        stt = os.stat(path)
    except OSError:
        return _sha256(path)
    with _meta_lock:
        row = c.execute("SELECT size, mtime, sha256 FROM filemeta WHERE path=?",
                        (path,)).fetchone()
    if row and row[0] == stt.st_size and abs(row[1] - stt.st_mtime) < 1e-6 and row[2]:
        return row[2]
    sha = _sha256(path)
    with _meta_lock:
        c.execute("INSERT INTO filemeta(path,size,mtime,sha256) VALUES(?,?,?,?) "
                  "ON CONFLICT(path) DO UPDATE SET size=excluded.size, "
                  "mtime=excluded.mtime, sha256=excluded.sha256",
                  (path, stt.st_size, stt.st_mtime, sha))
        c.commit()
    return sha


def _db():
    INGEST_DB.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(str(INGEST_DB), timeout=60)
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(_SCHEMA)
    return c


def _sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def _source_url(path: str) -> str:
    """Best-effort provenance from the downloader manifest (by file path)."""
    if not DL_MANIFEST.exists():
        return ""
    try:
        c = sqlite3.connect(str(DL_MANIFEST), timeout=10)
        base = os.path.basename(path)
        row = c.execute("SELECT url FROM urls WHERE path LIKE ? LIMIT 1",
                        (f"%{base}",)).fetchone()
        c.close()
        return row[0] if row else ""
    except Exception:
        return ""


def _title_fallback(fname: str) -> str:
    base = re.sub(r"\.pdf$", "", fname, flags=re.I)
    base = re.sub(r"^[a-z0-9.]+-", "", base)
    base = re.sub(r"[_\-]+", " ", base)
    return re.sub(r"\s+", " ", base).strip()[:120] or "Untitled"


def _seen(c, sha: str) -> str | None:
    r = c.execute("SELECT status FROM pdfs WHERE sha256=?", (sha,)).fetchone()
    return r[0] if r else None


def _mark(c, sha, path, status, **kw):
    c.execute(
        "INSERT INTO pdfs(sha256,path,status,father_slug,work_slug,quality,n_chunks,conf,err,ts) "
        "VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(sha256) DO UPDATE SET "
        "status=excluded.status, father_slug=excluded.father_slug, work_slug=excluded.work_slug, "
        "quality=excluded.quality, n_chunks=excluded.n_chunks, conf=excluded.conf, "
        "err=excluded.err, ts=excluded.ts",
        (sha, path, status, kw.get("father_slug", ""), kw.get("work_slug", ""),
         kw.get("quality", ""), kw.get("n_chunks", 0), kw.get("conf", 0.0),
         kw.get("err", ""), time.time()))
    c.commit()


def _analyze(path: str, sha: str, existing: dict[str, str]) -> dict:
    """Pure analysis (thread-safe, NO DB): extract text + LLM-attribute + chunk.
    Returns a self-describing dict the committer writes. OCR-stage sidecar text
    (data/ocr_text/<sha>.txt) is used when present so scanned PDFs flow through
    the same attribution path once OCR'd."""
    try:
        fname = os.path.basename(path)
        if _NOISE_NAME.search(fname):
            return {"path": path, "sha": sha, "status": "quarantined", "quality": "noise"}

        sidecar = OCR_TEXT_DIR / f"{sha}.txt"
        if sidecar.exists():
            text = sidecar.read_text(encoding="utf-8", errors="ignore")
            quality = "ocr"
        else:
            ex = extract_pdf(path, allow_ocr=False)
            if ex.quality == "error":
                return {"path": path, "sha": sha, "status": "error", "err": ex.error}
            if ex.quality == "needs_ocr":
                return {"path": path, "sha": sha, "status": "needs_ocr"}
            text, quality = ex.text, ex.quality

        # QUALITY: broken-font PDFs extract as control-char garbage — real content,
        # unusable text layer. Send them to OCR, never to attribution/embedding.
        from .textclean import is_gibberish
        if quality != "ocr" and is_gibberish(text):
            return {"path": path, "sha": sha, "status": "needs_ocr", "quality": "broken_font"}

        # strip recurring page headers/footers + heal wraps BEFORE we attribute,
        # chunk, or embed — so the stored text and its vectors are clean.
        text = clean_text(text)

        v = attribute_llm(text[:6000], filename_hint=fname)
        if v is None:
            return {"path": path, "sha": sha, "status": "attrib_pending", "quality": quality}
        if not v.get("is_primary_source") or not v.get("author") or float(v.get("confidence", 0)) < 0.55:
            return {"path": path, "sha": sha, "status": "quarantined", "quality": quality,
                    "conf": float(v.get("confidence", 0))}

        fslug, fname_c, ftrad, fera = _canonical_father(
            v["author"], v.get("tradition", ""), v.get("century", ""), existing)
        title = (v.get("title") or _title_fallback(fname)).strip()
        language = v.get("language") or "English"
        work_slug = f"{fslug}--{slugify(title)}"
        chunks = chunk_text(text, title)
        if not chunks:
            return {"path": path, "sha": sha, "status": "quarantined", "quality": quality}
        noise = header_noise_score([c["text"] for c in chunks])   # QC: residual header noise
        if noise:
            print(f"[qc] residual header noise {noise} in {os.path.basename(path)[:50]}",
                  flush=True)
        return {"path": path, "sha": sha, "status": "done_text", "quality": quality,
                "noise": noise,
                "father": {"slug": fslug, "name": fname_c, "tradition": ftrad, "era": fera},
                "work": {"slug": work_slug, "title": title, "father_slug": fslug,
                         "language": language, "source_url": _source_url(path),
                         "source": "patristic-downloader"},
                "chunks": chunks, "language": language, "conf": float(v.get("confidence", 0))}
    except Exception as e:
        return {"path": path, "sha": sha, "status": "error", "err": str(e)[:200]}


def _commit(c, a: dict) -> dict:
    """Serialised DB write for one analysis result (call under a lock)."""
    st, sha, path = a["status"], a["sha"], a["path"]
    if st == "done_text":
        store.upsert_father(a["father"])
        store.upsert_work(a["work"])
        n = store.upsert_chunk_text(a["work"]["slug"], a["father"]["slug"],
                                    a["father"]["tradition"], a["chunks"], language=a["language"])
        _mark(c, sha, path, "done_text", father_slug=a["father"]["slug"],
              work_slug=a["work"]["slug"], quality=a.get("quality", ""), n_chunks=n,
              conf=a.get("conf", 0))
        return {"status": "done_text", "chunks": n}
    _mark(c, sha, path, st, quality=a.get("quality", ""), conf=a.get("conf", 0), err=a.get("err", ""))
    return {"status": st, "chunks": 0}


def ingest_one(path: str, c=None) -> dict:
    own = c is None
    c = c or _db()
    try:
        sha = _sha_cached(c, path)
        prev = _seen(c, sha)
        if prev in ("done_text", "quarantined", "needs_ocr"):
            return {"path": path, "status": prev, "skipped": True}
        a = _analyze(path, sha, store.existing_fathers())
        r = _commit(c, a)
        return {"path": path, **a, **r}
    finally:
        if own:
            c.close()


def _known(c) -> set[str]:
    return {r[0] for r in c.execute(
        "SELECT sha256 FROM pdfs WHERE status IN "
        "('done_text','quarantined','needs_ocr','error')").fetchall()}


def stage_a(workers: int = 10, limit: int | None = None) -> dict:
    """Text-ingest new PDFs, PARALLELISED. Extraction + LLM attribution (the slow
    parts) run across a thread pool (vLLM continuous-batches the concurrent
    requests on the resident 30B); FalkorDB + manifest commits are serialised
    under one connection. Idempotent via sha256 manifest.

    ``limit`` caps how many PDFs are attributed in this call so the orchestrator
    can cycle to embed/OCR instead of waiting for a whole warp-speed backlog.
    ``remaining_todo`` in the summary tells the driver whether text work is left."""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    store.init_schema()
    c = _db()
    known = _known(c)
    summary = {"total": 0, "done_text": 0, "quarantined": 0, "needs_ocr": 0,
               "error": 0, "attrib_pending": 0, "skipped": 0, "chunks": 0,
               "remaining_todo": 0}
    pdfs = [str(p) for p in PDF_DIR.glob("**/*.pdf")]
    summary["total"] = len(pdfs)
    todo = []
    for p in pdfs:
        try:
            sha = _sha_cached(c, p)          # cached: hashes each file once ever
            if sha in known:
                summary["skipped"] += 1
            else:
                todo.append((p, sha))
        except Exception:
            summary["error"] += 1
    if limit is not None and len(todo) > limit:
        summary["remaining_todo"] = len(todo) - limit
        todo = todo[:limit]
    if not todo:
        c.close(); return summary
    existing = store.existing_fathers()
    lock = _threading.Lock()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(_analyze, p, sha, existing): p for p, sha in todo}
        for fut in as_completed(futs):
            a = fut.result()
            with lock:
                r = _commit(c, a)
            st = r["status"]
            summary[st] = summary.get(st, 0) + 1
            summary["chunks"] += r.get("chunks", 0)
    c.close()
    return summary


def _needs_ocr(c, limit: int) -> list[tuple[str, str]]:
    rows = c.execute("SELECT sha256, path FROM pdfs WHERE status='needs_ocr' "
                     "ORDER BY ts LIMIT ?", (limit,)).fetchall()
    return [(r[0], r[1]) for r in rows]


def needs_ocr_count() -> int:
    c = _db()
    n = c.execute("SELECT count(*) FROM pdfs WHERE status='needs_ocr'").fetchone()[0]
    c.close()
    return int(n)


def stage_ocr(limit: int = 6, workers: int = 8, restore_chat: bool = True) -> dict:
    """GPU-OCR a batch of scanned PDFs with Qwen2.5-VL (swaps the 4090 to 'vlm').
    Each transcript is written to a per-sha sidecar and the manifest flips to
    'ocr_ready' so stage_a re-attributes it from the OCR text on the next pass.
    The card is restored to the chat model afterwards (attribution needs it)."""
    from . import ocr_gpu
    vlm_mode = os.environ.get("PATRISTIC_VLM_MODE", "vlmocr")   # hardened OCR profile
    c = _db()
    batch = _needs_ocr(c, limit)
    if not batch:
        c.close()
        return {"ocr": 0, "note": "no needs_ocr backlog"}
    if not ocr_gpu.vlm_ready() and not store.swap(vlm_mode):
        c.close()
        return {"ocr": 0, "error": "vlm swap failed"}
    OCR_TEXT_DIR.mkdir(parents=True, exist_ok=True)
    done = failed = 0
    summary = {"pages": 0, "capped": 0}
    try:
        for sha, path in batch:
            if not os.path.exists(path):
                _mark(c, sha, path, "error", err="file gone before OCR")
                failed += 1
                continue
            text, meta = ocr_gpu.ocr_pdf_gpu(path, workers=workers)
            summary["pages"] += meta.get("pages", 0)
            summary["capped"] += 1 if meta.get("capped") else 0
            if len(text) < 200:               # OCR yielded ~nothing → truly unusable
                _mark(c, sha, path, "error", quality="ocr_empty",
                      err=meta.get("render_error", "ocr produced no text"))
                failed += 1
                continue
            (OCR_TEXT_DIR / f"{sha}.txt").write_text(text, encoding="utf-8")
            # non-terminal status → stage_a re-picks it up (sidecar now present)
            _mark(c, sha, path, "ocr_ready", quality="ocr", n_chunks=meta.get("pages", 0))
            done += 1
    finally:
        if restore_chat:
            store.swap("coder")
        c.close()
    return {"ocr": done, "failed": failed, **summary}


def stage_b(batch: int = 64, restore_chat: bool = True) -> dict:
    """Embed all pending chunks @4096d, swapping the GPU to the embedder."""
    pend = store.pending_embed_count()
    if pend == 0:
        return {"pending": 0, "embedded": 0, "note": "nothing to embed"}
    if not store.ensure_embed_mode():
        return {"pending": pend, "embedded": 0,
                "error": "embedder not ready (GPU swap to 'embed' failed)"}
    from .textclean import is_gibberish
    embedded = errored = 0
    ready = 0
    try:
        while True:
            rows = store.fetch_pending(batch)
            if not rows:
                break
            # drop broken-font garbage that slipped in before the gate existed
            good = [(i, t) for i, t in rows if not is_gibberish(t or "")]
            bad = [i for i, t in rows if is_gibberish(t or "")]
            if bad:
                store.mark_embed_error(bad); errored += len(bad)
            if not good:
                continue
            ids = [i for i, _t in good]
            texts = [t for _i, t in good]
            try:
                vecs = store.embed_texts(texts)
                store.write_embeddings(list(zip(ids, vecs)))
                embedded += len(ids)
            except Exception as e:                # isolate the offender, don't die
                print(f"[embed] batch failed ({str(e)[:80]}) → per-text fallback", flush=True)
                for i, t in good:
                    try:
                        v = store.embed_texts([t])
                        store.write_embeddings([(i, v[0])])
                        embedded += 1
                    except Exception:
                        store.mark_embed_error([i]); errored += 1
        ready = store.finalize_ready_works()   # flip fully-embedded works reader-visible
    except Exception as e:                       # last-resort: never crash the daemon
        print(f"[embed] stage aborted: {str(e)[:120]}", flush=True)
    finally:
        if restore_chat:
            store.swap("coder")
    return {"pending": pend, "embedded": embedded, "errored": errored,
            "remaining": store.pending_embed_count(), "works_ready": ready}


def drive(text_workers: int = 12, ocr_workers: int = 1, embed_batch: int = 64,
          scan_every: int = 45, embed_min: int = 2000, ocr_min: int = 6,
          ocr_batch: int = 2, text_batch: int = 200, text_rounds: int = 2) -> None:
    """Autonomous single-4090 orchestrator: keep the chat model resident to
    attribute text (the front of the pipeline), and periodically BORROW the card
    for the two GPU side-tasks — OCR (Qwen2.5-VL) and embedding (Qwen3-Embed-8B)
    — restoring the chat model after each. One side-task per outer loop (at most
    one swap-pair) so the card never thrashes; OCR vs embed alternate under
    dual pressure so neither backlog starves.

    Text is attributed in BOUNDED batches (``text_batch`` PDFs × ``text_rounds``
    per loop) so a warp-speed backlog can't stall embeddings — the card cycles
    to the embedder as soon as ``embed_min`` chunks are pending, then returns to
    attribution. Runs forever; Ctrl-C to stop."""
    print("[drive] patristic orchestrator up — text-resident, swap OCR/embed on backlog",
          flush=True)
    import time as _t
    # OCR (Qwen2.5-VL) is gated OFF by default: the AWQ VL engine can die on load
    # and wedge the single card, which would also drop the resident chat/embed
    # model. Scanned PDFs stay queued as 'needs_ocr' (non-destructive) until the
    # VLM serve profile is proven, then set PATRISTIC_OCR_ENABLED=1 to re-enable.
    ocr_enabled = os.environ.get("PATRISTIC_OCR_ENABLED", "0") == "1"
    if not ocr_enabled:
        print("[drive] OCR side-task DISABLED (PATRISTIC_OCR_ENABLED!=1); "
              "scanned PDFs queued as needs_ocr", flush=True)
    # Embedding swaps the 4090 to the 8B embedder, taking :8000 OFFLINE — which
    # ALSO takes the LIVE Apostles app's LLM (Coach/paper/reader) down for the
    # whole embed window. On a SINGLE shared card that is unacceptable while the
    # app is in use. Default OFF: the 30B stays resident, serving BOTH attribution
    # and the app (vLLM batches them); chunks accumulate 'pending' and are drained
    # in a dedicated window (or on a 2nd card). Set PATRISTIC_EMBED_ENABLED=1 to embed.
    embed_enabled = os.environ.get("PATRISTIC_EMBED_ENABLED", "0") == "1"
    if not embed_enabled:
        print("[drive] EMBED side-task DISABLED (PATRISTIC_EMBED_ENABLED!=1); "
              ":8000 stays up for the live app — chunks queue as pending_embed", flush=True)
    prefer_embed = False
    while True:
      try:
        # ── 1) TEXT: attribute a bounded batch of new + freshly-OCR'd PDFs ──
        store.ensure_chat_mode()
        for _ in range(text_rounds):
            a = stage_a(text_workers, limit=text_batch)
            pend = store.pending_embed_count()
            print(f"[drive/text] total={a['total']} done={a['done_text']} "
                  f"quar={a['quarantined']} ocr={a['needs_ocr']} "
                  f"attrib_pending={a.get('attrib_pending',0)} err={a['error']} "
                  f"remaining_todo={a.get('remaining_todo',0)} pending_embed={pend}",
                  flush=True)
            processed = (a["done_text"] + a["quarantined"] + a["needs_ocr"]
                         + a["error"] + a.get("attrib_pending", 0))
            if processed == 0:               # caught up on text → move to side-tasks
                break
            if embed_enabled and pend >= embed_min:   # enough to embed → go drain
                break

        # ── reclaim project-disk space by ARCHIVING (moving, never deleting)
        #    terminally-processed source PDFs to a spare disk. Sources are kept so
        #    a work that later proves broken-font can still be re-OCR'd. Never
        #    needs_ocr (source stays in place for the OCR pass). ──
        try:
            from . import cleanup
            rec = cleanup.archive_processed()
            if rec["archived"]:
                print(f"[drive/cleanup] archived {rec['freed_gb']} GB → "
                      f"{rec['archive_dir']} ({rec['archived']} PDFs: {rec['by_status']})",
                      flush=True)
        except Exception as e:
            print(f"[drive/cleanup] skipped: {str(e)[:100]}", flush=True)

        ocr_ready = ocr_enabled and needs_ocr_count() >= ocr_min
        embed_ready = embed_enabled and store.pending_embed_count() >= embed_min

        # ── 2) one GPU side-task per loop (alternate under dual pressure) ──
        did = None
        if ocr_ready and embed_ready:
            did = "embed" if prefer_embed else "ocr"
            prefer_embed = not prefer_embed
        elif ocr_ready:
            did = "ocr"
        elif embed_ready:
            did = "embed"

        if did == "ocr":
            o = stage_ocr(ocr_batch, ocr_workers)   # swaps vlm, restores coder
            print(f"[drive/ocr] {o}", flush=True)
            continue                                 # re-attribute OCR'd text next loop
        if did == "embed":
            b = stage_b(embed_batch)                 # swaps embed, restores coder
            print(f"[drive/embed] {b}", flush=True)
            continue

        # ── nothing pressing: let downloads accumulate ──
        print(f"[drive/idle] caught up; sleeping {scan_every}s", flush=True)
        _t.sleep(scan_every)
      except Exception as e:                 # unattended loop must survive anything
        import traceback
        print(f"[drive/ERROR] loop iteration failed: {str(e)[:160]}", flush=True)
        traceback.print_exc()
        _t.sleep(15)


def status() -> dict:
    c = _db()
    rows = c.execute("SELECT status, count(*), sum(n_chunks) FROM pdfs GROUP BY status").fetchall()
    c.close()
    by = {r[0]: {"pdfs": r[1], "chunks": r[2] or 0} for r in rows}
    return {"pdfs": by, "pending_embed": store.pending_embed_count(),
            "gpu": store.gpu_status()}
