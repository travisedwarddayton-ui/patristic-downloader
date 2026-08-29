#!/usr/bin/env python
"""Build the patristic library: PDF -> patristic_data (text + 4096d embeddings).

  ingest.py text      # Stage A: text-ingest every new PDF (no GPU)
  ingest.py embed     # Stage B: embed pending chunks @4096d (swaps GPU, restores chat)
  ingest.py all       # text then embed
  ingest.py status    # what's ingested / pending / GPU state
  ingest.py watch     # daemon: text-ingest new PDFs; embed in batches on a timer
  ingest.py drive     # daemon: full orchestrator — attribute (chat), then swap
                      #         the 4090 to VLM for OCR and to the embedder as
                      #         backlogs dictate, restoring chat after each

Run with the project venv:
  /mnt/projects/dev/patristic-downloader/.venv/bin/python ingest.py <cmd>
"""
from __future__ import annotations

import json
import sys
import time

sys.path.insert(0, "/mnt/projects/dev/patristic-downloader/src")
from ingest import pipeline  # noqa: E402


def _watch(scan_every=90, embed_idle_after=6, auto_embed=True):
    """STAGE 1 (text) runs continuously as PDFs land — the 30B chat stays
    resident for content attribution. The embed pass (STAGE 2) is deliberately
    held back until DOWNLOADS GO QUIET (no new PDFs for ``embed_idle_after``
    rounds), so we don't thrash the single-4090 GPU swapping chat↔embedder
    during a warp-speed download. One big swap beats many small ones."""
    print("[watch] patristic ingestion daemon started (text-continuous)", flush=True)
    idle_rounds = 0
    last_total = -1
    while True:
        a = pipeline.stage_a()
        pend = pipeline.store.pending_embed_count()
        print(f"[watch] pdfs={a['total']} done={a['done_text']} quar={a['quarantined']} "
              f"ocr={a['needs_ocr']} attrib_pending={a.get('attrib_pending',0)} "
              f"chunks_pending_embed={pend}", flush=True)
        idle_rounds = idle_rounds + 1 if a["total"] == last_total else 0
        last_total = a["total"]
        if auto_embed and pend and idle_rounds >= embed_idle_after:
            print(f"[watch] downloads quiet {idle_rounds} rounds → embedding "
                  f"{pend} chunks (GPU swap to embedder, chat restored after)…", flush=True)
            b = pipeline.stage_b()
            print(f"[watch] embed done: {json.dumps(b)}", flush=True)
            idle_rounds = 0
        time.sleep(scan_every)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "text":
        print(json.dumps(pipeline.stage_a(), indent=1))
    elif cmd == "embed":
        print(json.dumps(pipeline.stage_b(), indent=1))
    elif cmd == "all":
        print(json.dumps({"text": pipeline.stage_a()}, indent=1))
        print(json.dumps({"embed": pipeline.stage_b()}, indent=1))
    elif cmd == "status":
        print(json.dumps(pipeline.status(), indent=1))
    elif cmd == "watch":
        _watch()
    elif cmd == "drive":
        pipeline.drive()
    elif cmd == "ocr":
        # Dedicated OCR drain: ONE vlm session (no repeated swaps under memory
        # pressure), SEQUENTIAL per-page transcription (no concurrent decode) —
        # the two things that crashed the interleaved path. Run in a window where
        # taking :8000 down is acceptable. Restores the chat model when done.
        import os
        os.environ.setdefault("PATRISTIC_VLM_MODE", "vlmocr")
        total = fails = 0
        while True:
            r = pipeline.stage_ocr(limit=4, workers=1, restore_chat=False)
            print(json.dumps(r), flush=True)
            if r.get("error"):
                break
            if r.get("ocr", 0) == 0 and r.get("failed", 0) == 0:
                break
            total += r.get("ocr", 0); fails += r.get("failed", 0)
        pipeline.store.swap("coder")   # restore the chat model
        print(json.dumps({"ocr_drain_done": True, "ocr'd": total, "failed": fails,
                          "remaining_needs_ocr": pipeline.needs_ocr_count()}))
    else:
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
