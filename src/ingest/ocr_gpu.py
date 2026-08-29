"""GPU OCR for scanned PDFs — Qwen2.5-VL-7B on the 4090 (NEVER tesseract/CPU).

Scanned patristic books have no text layer, so pypdf yields nothing and they are
parked as ``needs_ocr``. This stage renders each page to an image (pdftoppm) and
asks the vision model to transcribe it VERBATIM — Greek and Latin included, with
diacritics — producing a clean native-text rendering (what the mobile reader
does). The transcript is written to a per-sha sidecar so the normal text
pipeline (attribution → chunk → embed) then handles it unchanged.

Requires the 4090 in ``vlm`` mode (model.sh vlm → :8001). The driver swaps the
card in/out; this module only assumes :8001 answers.
"""
from __future__ import annotations

import base64
import os
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor

import httpx

VLM_URL = os.environ.get("PATRISTIC_VLM_URL", "http://127.0.0.1:8001/v1/chat/completions")
VLM_MODELS_URL = VLM_URL.rsplit("/chat/completions", 1)[0] + "/models"
VLM_MODEL = os.environ.get("PATRISTIC_VLM_MODEL", "qwen2.5-vl-7b")
# Quality-first: render sharp (the VLM downscales to its 1 MP budget, so a crisp
# 200-DPI source antialiases better than a soft one) and OCR the WHOLE book.
RENDER_DPI = int(os.environ.get("PATRISTIC_OCR_DPI", "200"))
# Sanity ceiling only — real patristic volumes are <~1500pp. Beyond this a file
# is pathological/corrupt; we REFUSE it (visible error) rather than silently
# transcribe a fraction and pass it off as complete.
PAGE_CEILING = int(os.environ.get("PATRISTIC_OCR_PAGE_CEILING", "6000"))

_PROMPT = (
    "Transcribe ALL text on this page VERBATIM, exactly as printed. This is a page "
    "from a patristic / early-Christian book; it may be in Greek, Latin, or English. "
    "Preserve every word and all diacritics (accents, breathings, macrons). Reproduce "
    "paragraph breaks. Do NOT translate, summarise, correct, or add commentary. If the "
    "page is blank or only an image, reply with exactly: [[BLANK]]"
)


def vlm_ready() -> bool:
    try:
        r = httpx.get(VLM_MODELS_URL, timeout=4)
        return r.status_code == 200 and "vl" in r.text.lower()
    except Exception:
        return False


def _render(path: str, out_dir: str) -> list[str]:
    """Render every page to PNG via pdftoppm. Returns sorted page-image paths."""
    prefix = os.path.join(out_dir, "pg")
    subprocess.run(["pdftoppm", "-png", "-r", str(RENDER_DPI), path, prefix],
                   capture_output=True, timeout=3600, check=False)
    imgs = sorted(p for p in (os.path.join(out_dir, f) for f in os.listdir(out_dir))
                  if p.endswith(".png"))
    return imgs


def _transcribe(img_path: str) -> str:
    with open(img_path, "rb") as f:
        b64 = base64.b64encode(f.read()).decode()
    try:
        with httpx.Client(timeout=120) as c:
            r = c.post(VLM_URL, json={
                "model": VLM_MODEL,
                "messages": [{"role": "user", "content": [
                    {"type": "text", "text": _PROMPT},
                    {"type": "image_url",
                     "image_url": {"url": f"data:image/png;base64,{b64}"}},
                ]}],
                "temperature": 0.0, "max_tokens": 3000,
            })
            r.raise_for_status()
            txt = r.json()["choices"][0]["message"]["content"] or ""
    except Exception as e:
        return f"[[OCR_ERROR: {str(e)[:80]}]]"
    txt = txt.strip()
    return "" if txt == "[[BLANK]]" else txt


def ocr_pdf_gpu(path: str, workers: int = 8) -> tuple[str, dict]:
    """OCR a scanned PDF → transcript text + meta. Pages are transcribed
    concurrently (the VLM continuous-batches up to 16), then reassembled IN
    ORDER. Never raises: on failure returns ('', meta) so the caller quarantines."""
    meta = {"pages": 0, "errors": 0}
    with tempfile.TemporaryDirectory(prefix="patocr_") as td:
        try:
            imgs = _render(path, td)
        except Exception as e:
            meta["render_error"] = str(e)[:120]
            return "", meta
        if not imgs:
            return "", meta
        if len(imgs) > PAGE_CEILING:         # pathological → refuse, don't truncate
            meta["render_error"] = f"pathological page count {len(imgs)} > {PAGE_CEILING}"
            meta["total_pages"] = len(imgs)
            return "", meta
        meta["pages"] = len(imgs)
        # SEQUENTIAL, not concurrent: the Qwen2.5-VL AWQ engine dies (EngineDeadError)
        # under concurrent multimodal decode — one page at a time is the stable path.
        # Abort early on consecutive errors so a dead engine isn't hammered page after page.
        out: list[str] = []
        consec_err = 0
        for i, img in enumerate(imgs):
            t = _transcribe(img)
            if t.startswith("[[OCR_ERROR"):
                meta["errors"] += 1
                consec_err += 1
                if consec_err >= 3:
                    meta["aborted"] = f"engine errors after page {i + 1}"
                    break
                continue
            consec_err = 0
            if t:
                out.append(t)
        text = "\n\n".join(out)
    return text, meta
