"""SQLite manifest = the single source of truth. Makes the whole run idempotent
and resumable: re-running never re-downloads a completed URL, and a ban/crash
loses nothing."""
from __future__ import annotations
import sqlite3
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS urls (
    url     TEXT PRIMARY KEY,
    host    TEXT,
    query   TEXT,
    status  TEXT DEFAULT 'pending',   -- pending|done|failed|dup
    path    TEXT,
    sha256  TEXT,
    bytes   INTEGER DEFAULT 0,
    err     TEXT,
    ts      REAL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_status ON urls(status);
CREATE INDEX IF NOT EXISTS idx_host   ON urls(host);
CREATE TABLE IF NOT EXISTS seen_hash (sha256 TEXT PRIMARY KEY, url TEXT);
"""


class Manifest:
    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as c:
            c.executescript(SCHEMA)

    @contextmanager
    def _conn(self):
        c = sqlite3.connect(self.db_path, timeout=60)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=NORMAL")
        try:
            yield c
            c.commit()
        finally:
            c.close()

    def add_urls(self, rows: list[tuple[str, str, str]]) -> int:
        """rows: (url, host, query). Returns count of newly-inserted urls."""
        with self._conn() as c:
            before = c.total_changes
            c.executemany(
                "INSERT OR IGNORE INTO urls(url,host,query) VALUES (?,?,?)", rows
            )
            return c.total_changes - before

    def pending(self, limit: int | None = None) -> list[tuple[str, str]]:
        q = "SELECT url, host FROM urls WHERE status='pending'"
        if limit:
            q += f" LIMIT {int(limit)}"
        with self._conn() as c:
            return c.execute(q).fetchall()

    def claim(self, limit: int) -> list[tuple[str, str]]:
        """Atomically grab up to `limit` pending urls and mark them 'active' so a
        long-lived worker pool never double-fetches. Crash-safe: leftover 'active'
        rows are reset to 'pending' at startup via reset_active()."""
        with self._conn() as c:
            # ORDER BY RANDOM() so the in-flight set spans many hosts at once
            # (independent throttles run in parallel) instead of clustering on
            # one host in insertion order -> higher aggregate saturation.
            rows = c.execute(
                "SELECT url, host FROM urls WHERE status='pending' "
                "ORDER BY RANDOM() LIMIT ?", (limit,)
            ).fetchall()
            if rows:
                c.executemany("UPDATE urls SET status='active' WHERE url=?",
                              [(u,) for u, _ in rows])
            return rows

    def reset_active(self) -> int:
        with self._conn() as c:
            cur = c.execute("UPDATE urls SET status='pending' WHERE status='active'")
            return cur.rowcount

    def pending_count(self) -> int:
        with self._conn() as c:
            return c.execute("SELECT COUNT(*) FROM urls WHERE status='pending'").fetchone()[0]

    def mark(self, url, status, *, path=None, sha256=None, bytes_=0, err=None, ts=0.0):
        with self._conn() as c:
            c.execute(
                "UPDATE urls SET status=?,path=?,sha256=?,bytes=?,err=?,ts=? WHERE url=?",
                (status, path, sha256, bytes_, err, ts, url),
            )

    def hash_seen(self, sha256: str) -> bool:
        with self._conn() as c:
            return c.execute("SELECT 1 FROM seen_hash WHERE sha256=?", (sha256,)).fetchone() is not None

    def remember_hash(self, sha256: str, url: str):
        with self._conn() as c:
            c.execute("INSERT OR IGNORE INTO seen_hash(sha256,url) VALUES (?,?)", (sha256, url))

    def stats(self) -> dict:
        with self._conn() as c:
            rows = dict(c.execute("SELECT status, COUNT(*) FROM urls GROUP BY status").fetchall())
            total_bytes = c.execute("SELECT COALESCE(SUM(bytes),0) FROM urls WHERE status='done'").fetchone()[0]
        rows["bytes"] = total_bytes
        return rows
