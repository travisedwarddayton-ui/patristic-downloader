"""PDF → text, with an honest quality verdict.

Digital PDFs extract cleanly with pypdf. Scanned image PDFs yield ~nothing —
we flag them ``needs_ocr`` rather than ingesting empty/garbage text (OCR is a
separate pass). Publisher preview stubs are caught by the caller's noise gate.
"""
from __future__ import annotations

import os
import re
import subprocess
import tempfile
from dataclasses import dataclass

import logging

import pypdf

# Broken-font PDFs make pypdf spew thousands of "invalid hex string" warnings
# (flooding logs + burning CPU). Silence them — the gibberish gate catches the
# garbage text downstream.
logging.getLogger("pypdf").setLevel(logging.ERROR)

# Greek + Latin + English so OCR handles the Fathers in their own tongues.
OCR_LANGS = os.environ.get("PATRISTIC_OCR_LANGS", "eng+grc+lat+ell")

# A legitimate book's text layer is <~2 MB. Beyond this the extraction is
# runaway garbage (broken CID font mapping every glyph to a huge codepoint) that
# can OOM the process — stop and let it be flagged for OCR instead.
MAX_TEXT_CHARS = int(os.environ.get("PATRISTIC_MAX_TEXT_CHARS", "3000000"))
EXTRACT_TIMEOUT = int(os.environ.get("PATRISTIC_EXTRACT_TIMEOUT", "90"))


@dataclass
class Extracted:
    text: str
    n_pages: int
    quality: str          # 'digital' | 'sparse' | 'needs_ocr' | 'error'
    chars_per_page: float
    error: str = ""


_WS = re.compile(r"[ \t]+")
_MULTINL = re.compile(r"\n{3,}")


def _clean(t: str) -> str:
    t = t.replace("\x00", " ")
    t = _WS.sub(" ", t)
    t = _MULTINL.sub("\n\n", t)
    return t.strip()


MAX_PAGES_EXTRACT = int(os.environ.get("PATRISTIC_MAX_PAGES", "1200"))  # bound pathological PDFs


def _raw_extract(path: str) -> tuple[str, int]:
    """Extract text with poppler's ``pdftotext`` to a TEMP FILE (never buffered in
    RAM), then read back at most ``MAX_TEXT_CHARS``. Isolated + timeout-guarded, so
    a malformed PDF can't crash the daemon; file-based + page-capped, so a
    broken-font PDF that makes poppler emit gigabytes can't OOM-kill it either
    (the prior ``capture_output`` buffered everything in memory → the OOM kills)."""
    with tempfile.NamedTemporaryFile(suffix=".txt", delete=False) as tf:
        out = tf.name
    text = ""
    try:
        subprocess.run(["pdftotext", "-q", "-l", str(MAX_PAGES_EXTRACT), path, out],
                       capture_output=True, timeout=EXTRACT_TIMEOUT)
        with open(out, "r", encoding="utf-8", errors="ignore") as f:
            text = f.read(MAX_TEXT_CHARS + 1)     # bounded read — memory-safe
    except (subprocess.TimeoutExpired, Exception):
        text = ""                                  # poison/hanging PDF → needs_ocr
    finally:
        try:
            os.remove(out)
        except OSError:
            pass
    if len(text) > MAX_TEXT_CHARS:
        text = text[:MAX_TEXT_CHARS]
    n = text.count("\x0c") or 1                    # pdftotext delimits pages with form-feed
    text = text.replace("\x0c", "\n")
    return _clean(text), max(1, n)


def ocr_pdf(path: str, timeout: int = 1800) -> str:
    """OCR a scanned PDF into text via ocrmypdf (--skip-text keeps any native
    text, OCRs only image pages → standardized clean text without degrading
    good pages). Greek+Latin+English. Returns '' on failure."""
    try:
        with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as tf:
            out = tf.name
        subprocess.run(
            ["ocrmypdf", "--skip-text", "--optimize", "0", "--language", OCR_LANGS,
             "--sidecar", out + ".txt", path, out],
            capture_output=True, timeout=timeout, check=False)
        txt = ""
        if os.path.exists(out + ".txt"):
            with open(out + ".txt", encoding="utf-8", errors="ignore") as f:
                txt = _clean(f.read())
        for p in (out, out + ".txt"):
            try: os.remove(p)
            except OSError: pass
        return txt
    except Exception:
        return ""


def extract_pdf(path: str, *, allow_ocr: bool = True) -> Extracted:
    try:
        text, n = _raw_extract(path)
        cpp = len(text) / max(1, n)
        if cpp >= 250:
            return Extracted(text=text, n_pages=n, quality="digital", chars_per_page=round(cpp, 1))
        if cpp >= 60:
            return Extracted(text=text, n_pages=n, quality="sparse", chars_per_page=round(cpp, 1))
        # scanned / no usable text layer → OCR fallback (native-first standardization)
        if allow_ocr:
            otext = ocr_pdf(path)
            ocpp = len(otext) / max(1, n)
            if ocpp >= 60:
                return Extracted(text=otext, n_pages=n, quality="ocr",
                                 chars_per_page=round(ocpp, 1))
        return Extracted(text=text, n_pages=n, quality="needs_ocr", chars_per_page=round(cpp, 1))
    except Exception as e:
        return Extracted(text="", n_pages=0, quality="error", chars_per_page=0.0,
                         error=str(e)[:200])
