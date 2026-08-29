"""Graph store + embedder + GPU swap + ingest manifest.

Writes into the SAME shared corpus graph the app reads (``patristic_data``),
using the SAME node shape as app/patristics/schema.py so the concept-extraction
graph and the Coach retrieval run over new texts unchanged.

Embeddings: qwen3-embedding-8b @4096d via the on-demand embed server (:8002).
The single 4090 can't co-reside the 30B chat + 8B embedder, so we swap via
``model.sh`` (which stops the resident model first — never double-launch).
"""
from __future__ import annotations

import os
import subprocess
import time

import httpx
from falkordb import FalkorDB

GRAPH_NAME = "patristic_data"
EMBED_URL = os.environ.get("PATRISTIC_EMBED_URL", "http://127.0.0.1:8002/v1/embeddings")
EMBED_MODELS_URL = EMBED_URL.rsplit("/embeddings", 1)[0] + "/models"
EMBED_MODEL = os.environ.get("PATRISTIC_EMBED_MODEL", "qwen3-embedding-8b")
EMBED_DIM = int(os.environ.get("PATRISTIC_EMBED_DIM", "4096"))
MODEL_SH = os.environ.get("MODEL_SH", "/mnt/projects/dev/framework-graph/model.sh")


# ── FalkorDB (apostles-falkordb-1 is network-internal; resolve its IP) ──────

def _falkor_host() -> str:
    if os.environ.get("FALKOR_HOST"):
        return os.environ["FALKOR_HOST"]
    try:
        out = subprocess.run(
            ["sudo", "docker", "inspect", "-f",
             "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
             "apostles-falkordb-1"],
            capture_output=True, text=True, timeout=15).stdout.strip()
        if out:
            return out
    except Exception:
        pass
    return "127.0.0.1"


_db: FalkorDB | None = None


def graph():
    global _db
    if _db is None:
        _db = FalkorDB(host=_falkor_host(), port=int(os.environ.get("FALKOR_PORT", "6379")))
    return _db.select_graph(GRAPH_NAME)


def init_schema() -> None:
    g = graph()
    for stmt in (
        "CREATE INDEX FOR (f:Father) ON (f.slug)",
        "CREATE INDEX FOR (w:Work) ON (w.slug)",
        "CREATE INDEX FOR (k:PatristicChunk) ON (k.id)",
        "CREATE INDEX FOR (k:PatristicChunk) ON (k.work_slug)",
    ):
        try: g.query(stmt)
        except Exception: pass
    try:
        g.query("CREATE VECTOR INDEX FOR (k:PatristicChunk) ON (k.embedding) "
                f"OPTIONS {{dimension:{EMBED_DIM}, similarityFunction:'cosine'}}")
    except Exception:
        pass


def existing_fathers() -> dict[str, str]:
    """Normalised father name -> existing slug, so we EXTEND the corpus and
    never duplicate/clobber a Father the Philokalia ingest already created."""
    import re
    r = graph().query("MATCH (f:Father) RETURN f.slug, f.name")
    out: dict[str, str] = {}
    for slug, name in r.result_set:
        for key in filter(None, (name, slug)):
            k = re.sub(r"[^a-z0-9]+", " ", str(key).lower()).strip()
            if k:
                out[k] = slug
    return out


def upsert_father(f: dict) -> None:
    """NON-DESTRUCTIVE: full properties only ON CREATE. If the Father already
    exists (e.g. from the Philokalia ingest) we leave its properties intact and
    only tag that this pipeline also contributed."""
    graph().query(
        "MERGE (f:Father {slug:$slug}) "
        "ON CREATE SET f.name=$name, f.tradition=$tradition, f.era=$era, "
        "              f.region=$region, f.source='patristic-downloader' "
        "ON MATCH SET f.also_ingested_via='patristic-downloader'",
        {"slug": f["slug"], "name": f.get("name", ""), "tradition": f.get("tradition", ""),
         "era": f.get("era", ""), "region": f.get("region", "")})


def upsert_work(w: dict) -> None:
    graph().query(
        "MERGE (w:Work {slug:$slug}) "
        "SET w.title=$title, w.father_slug=$fs, w.genre=$genre, w.language=$language, "
        "    w.source=$source, w.source_url=$source_url, w.ingested_via='patristic-downloader' "
        "WITH w MATCH (f:Father {slug:$fs}) MERGE (f)-[:WROTE]->(w)",
        {"slug": w["slug"], "title": w.get("title", ""), "fs": w["father_slug"],
         "genre": w.get("genre", ""), "language": w.get("language", "English (trans.)"),
         "source": w.get("source", ""), "source_url": w.get("source_url", "")})


def upsert_chunk_text(work_slug: str, father_slug: str, tradition: str,
                      chunks: list[dict], language: str = "English") -> int:
    """Write chunk TEXT (embedding pending). chunks:[{ordinal,ref,text}].
    ``language`` is stored so the Coach can translate non-English chunks on read
    (source text stays authoritative; the multilingual embedder embeds it as-is)."""
    if not chunks:
        return 0
    payload = [{"id": f"{work_slug}:{c['ordinal']}", "ordinal": c["ordinal"],
                "ref": c.get("ref", ""), "text": c["text"]} for c in chunks]
    graph().query(
        "MATCH (w:Work {slug:$ws}) UNWIND $chunks AS ch "
        "MERGE (w)-[:HAS_CHUNK]->(k:PatristicChunk {id: ch.id}) "
        "SET k.work_slug=$ws, k.father_slug=$fs, k.tradition=$trad, k.ordinal=ch.ordinal, "
        "    k.ref=ch.ref, k.text=ch.text, k.language=$lang, "
        "    k.embed_status=coalesce(k.embed_status,'pending'), "
        "    k.extract_status=coalesce(k.extract_status,'pending')",
        {"ws": work_slug, "fs": father_slug, "trad": tradition, "lang": language,
         "chunks": payload})
    return len(payload)


def pending_embed_count() -> int:
    r = graph().query("MATCH (k:PatristicChunk) WHERE k.embed_status='pending' "
                      "RETURN count(k)")
    return int(r.result_set[0][0]) if r.result_set else 0


def fetch_pending(limit: int) -> list[tuple[str, str]]:
    r = graph().query(
        "MATCH (k:PatristicChunk) WHERE k.embed_status='pending' "
        "RETURN k.id, k.text LIMIT $lim", {"lim": limit})
    return [(row[0], row[1]) for row in r.result_set]


def write_embeddings(rows: list[tuple[str, list[float]]]) -> None:
    payload = [{"id": i, "vec": v} for i, v in rows]
    graph().query(
        "UNWIND $rows AS r MATCH (k:PatristicChunk {id: r.id}) "
        "SET k.embedding=vecf32(r.vec), k.dim=$dim, k.model=$model, k.embed_status='ok'",
        {"rows": payload, "dim": EMBED_DIM, "model": EMBED_MODEL})


def finalize_ready_works() -> int:
    """Flip a Work to reader-visible ONLY once every one of its chunks is
    embedded (searchable). Uses ``embedding IS NULL`` as the universal 'pending'
    signal, so this correctly marks BOTH the original Philokalia corpus and newly
    ingested works. Sets w.n_chunks and w.ready. Returns the count now ready."""
    r = graph().query(
        "MATCH (w:Work) OPTIONAL MATCH (w)-[:HAS_CHUNK]->(k:PatristicChunk) "
        "WITH w, count(k) AS total, "
        "     sum(CASE WHEN k.embedding IS NULL THEN 1 ELSE 0 END) AS pending "
        "SET w.n_chunks = total, w.ready = (total > 0 AND pending = 0) "
        "WITH w WHERE w.ready = true RETURN count(w)")
    return int(r.result_set[0][0]) if r.result_set else 0


# ── Embedder ────────────────────────────────────────────────────────────────

def embedder_ready() -> bool:
    try:
        r = httpx.get(EMBED_MODELS_URL, timeout=4)
        return r.status_code == 200 and EMBED_MODEL.split("-")[0] in r.text.lower()
    except Exception:
        return False


CHAT_MODELS_URL = os.environ.get(
    "PATRISTIC_CHAT_MODELS_URL", "http://127.0.0.1:8000/v1/models")


def chat_ready() -> bool:
    """Is the 30B attribution chat model resident and answering on :8000?"""
    try:
        r = httpx.get(CHAT_MODELS_URL, timeout=4)
        return r.status_code == 200 and "qwen3-30b" in r.text.lower()
    except Exception:
        return False


def ensure_chat_mode() -> bool:
    if chat_ready():
        return True
    swap("coder")
    for _ in range(30):
        if chat_ready():
            return True
        time.sleep(2)
    return False


MAX_EMBED_CHARS = int(os.environ.get("PATRISTIC_MAX_EMBED_CHARS", "8000"))  # ~2k tokens, well under ctx


def embed_texts(texts: list[str]) -> list[list[float]]:
    # Defensive truncation: a stray over-long chunk must never 400 the whole batch.
    payload = [(t or " ")[:MAX_EMBED_CHARS] for t in texts]
    with httpx.Client(timeout=120) as c:
        r = c.post(EMBED_URL, json={"model": EMBED_MODEL, "input": payload})
        r.raise_for_status()
        data = r.json()["data"]
    vecs = [d["embedding"] for d in data]
    for v in vecs:
        if len(v) != EMBED_DIM:
            raise RuntimeError(f"embedder returned dim {len(v)}, expected {EMBED_DIM}")
    return vecs


def mark_embed_error(ids: list[str]) -> None:
    """Take chunks out of the pending queue permanently (bad input the embedder
    rejects) so they never re-block a batch. embed_status='error' ≠ 'pending'."""
    if not ids:
        return
    graph().query(
        "UNWIND $ids AS i MATCH (k:PatristicChunk {id:i}) SET k.embed_status='error'",
        {"ids": ids})


# ── GPU swap (never double-launch: model.sh stops the resident model first) ──

def gpu_status() -> str:
    try:
        return subprocess.run([MODEL_SH, "status"], capture_output=True, text=True,
                              timeout=20).stdout.strip()
    except Exception as e:
        return f"(status failed: {e})"


def swap(mode: str) -> bool:
    """mode: 'embed' | 'coder'. Blocks until the target server answers."""
    try:
        p = subprocess.run([MODEL_SH, mode], capture_output=True, text=True, timeout=300)
        ok = "ready:" in p.stdout
        return ok
    except Exception:
        return False


def ensure_embed_mode() -> bool:
    if embedder_ready():
        return True
    swap("embed")
    for _ in range(30):
        if embedder_ready():
            return True
        time.sleep(2)
    return False
