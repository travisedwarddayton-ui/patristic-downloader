"""Reclaim space on the project disk WITHOUT destroying sources: ARCHIVE (move)
terminally-processed source PDFs to a spare disk instead of deleting them. If a
work later proves to be broken-font garbage, its source is still on the archive
disk to re-OCR — nothing is lost.

Only touches manifest files in ``DELETABLE`` states — never ``needs_ocr`` (those
still need the source in place for the OCR pass) and never untracked / not-yet-
ingested PDFs (they aren't in the manifest). The manifest row is updated to the
new path so provenance survives the move.
"""
from __future__ import annotations

import os
import shutil
import sqlite3

DB = "/mnt/projects/dev/patristic-downloader/data/ingest/ingest.db"
# Archive on ROOT (/dev/nvme0n1p2, ~464 GB free) — a different physical disk from
# the project drive, so moving here frees /mnt/projects. Override via env.
ARCHIVE_DIR = os.environ.get("PATRISTIC_PDF_ARCHIVE", "/pdf-archive")

# NEVER put 'needs_ocr' here — those files still need their source for OCR.
DELETABLE = ("done_text", "quarantined")


def archive_processed(statuses: tuple[str, ...] = DELETABLE, *, dry_run: bool = False) -> dict:
    os.makedirs(ARCHIVE_DIR, exist_ok=True)
    c = sqlite3.connect(DB)
    ph = ",".join("?" * len(statuses))
    rows = c.execute(f"SELECT sha256, path, status FROM pdfs WHERE status IN ({ph})",
                     statuses).fetchall()
    moved = freed = missing = errors = 0
    by_status: dict[str, int] = {}
    for sha, path, status in rows:
        try:
            if not path or not os.path.exists(path):
                missing += 1
                continue
            if path.startswith(ARCHIVE_DIR):     # already archived
                continue
            sub = os.path.join(ARCHIVE_DIR, status)
            os.makedirs(sub, exist_ok=True)
            # sha prefix avoids basename collisions across the corpus
            dest = os.path.join(sub, f"{sha[:8]}_{os.path.basename(path)}")
            sz = os.path.getsize(path)
            if not dry_run:
                shutil.move(path, dest)          # cross-device = copy+unlink
                c.execute("UPDATE pdfs SET path=? WHERE sha256=?", (dest, sha))
            freed += sz
            moved += 1
            by_status[status] = by_status.get(status, 0) + 1
        except Exception:
            errors += 1
    if not dry_run:
        c.commit()
    c.close()
    return {"dry_run": dry_run, "archived": moved, "freed_gb": round(freed / 1e9, 2),
            "already_missing": missing, "errors": errors, "by_status": by_status,
            "archive_dir": ARCHIVE_DIR}


# Back-compat name used by the drive loop; now archives instead of deleting.
def delete_processed(statuses: tuple[str, ...] = DELETABLE, *, dry_run: bool = False) -> dict:
    r = archive_processed(statuses, dry_run=dry_run)
    r["deleted"] = r["archived"]                 # drive loop reads 'deleted'
    return r
