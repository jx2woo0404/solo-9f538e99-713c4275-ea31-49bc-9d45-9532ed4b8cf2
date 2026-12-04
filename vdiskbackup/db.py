"""SQLite storage for the 4 KiB virtual disk and backup metadata.

Data model
----------
``disk_blocks``    the live disk: 128 rows of exactly 4 KiB, starting all-zero.
``backups``        one row per backup attempt (running/success/aborted/failed).
``backup_items``   frozen 4 KiB bodies taken at backup start (the export delta).
``write_log``      audit trail of committed block writes.

Increment semantics
-------------------
A block is *dirty* when it has been written since the last successful backup's
start.  ``start_backup`` atomically copies every dirty block's current body
into ``backup_items`` and clears ``dirty``.  Therefore the package body is the
value **at the start of this backup**, not at packaging time.

Writes committed while the export runs set ``dirty`` again; they are not in
this package and are picked up by the next backup.  This also reproduces the
"window" rule: the delta of backup N is every block written between the start
of the last successful backup and the start of backup N.

On abort/failure the frozen blocks are re-marked dirty so a retry (which keeps
the same ``base_id``) sees everything, including writes made during the failed
export.

Baseline: ``base_id`` is the id of the last successful backup when the attempt
started; ``0`` means the all-zero disk.  Only one backup row may be ``running``.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator

BLOCK_COUNT = 128
BLOCK_SIZE = 4096
ZERO_BLOCK = b"\x00" * BLOCK_SIZE

RUNNING = "running"
SUCCESS = "success"
ABORTED = "aborted"
FAILED = "failed"


SCHEMA = """
CREATE TABLE IF NOT EXISTS disk_blocks (
    id            INTEGER PRIMARY KEY,          -- 0 .. 127
    body          BLOB NOT NULL,                -- exactly BLOCK_SIZE bytes
    dirty         INTEGER NOT NULL DEFAULT 0,   -- written since last success
    rev           INTEGER NOT NULL DEFAULT 0,   -- bumped by every write
    updated_at    REAL
);

CREATE TABLE IF NOT EXISTS backups (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    base_id         INTEGER NOT NULL,           -- 0 == all-zero baseline
    status          TEXT NOT NULL,
    started_at      REAL NOT NULL,
    finished_at     REAL,
    error           TEXT,
    package         TEXT,                       -- absolute path of the zip
    package_sha     TEXT,
    package_bytes   INTEGER,
    exported_blocks INTEGER NOT NULL DEFAULT 0,
    export_ms       REAL,
    disk_write_ms   REAL,
    peak_retained   INTEGER NOT NULL DEFAULT 0, -- copies held outside live disk
    peak_retained_bytes INTEGER NOT NULL DEFAULT 0,
    peak_rss_bytes  INTEGER NOT NULL DEFAULT 0,
    paused_total_ms REAL NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS backup_items (
    backup_id     INTEGER NOT NULL,
    block_id      INTEGER NOT NULL,
    body          BLOB NOT NULL,
    PRIMARY KEY (backup_id, block_id)
);

CREATE TABLE IF NOT EXISTS write_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    block_id      INTEGER NOT NULL,
    at            REAL NOT NULL,
    backup_id     INTEGER,                      -- attempt that captured this version
    rev           INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_backup_items_backup ON backup_items(backup_id);
CREATE INDEX IF NOT EXISTS ix_write_log_backup ON write_log(backup_id);
"""

_conn_lock = threading.RLock()


class Store:
    """Small SQLite wrapper.

    Connections are created per operation so Flask's threaded dev server is
    safe.  A process-local RLock serialises write transactions and the
    multi-statement operations; SQLite WAL lets reads continue meanwhile.
    """

    def __init__(self, db_path: str | os.PathLike[str]):
        self.db_path = str(db_path)

    # ------------------------------------------------------------------ conn
    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        with _conn_lock:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                yield conn
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            finally:
                conn.close()

    @contextmanager
    def q(self) -> Iterator[sqlite3.Connection]:
        with _conn_lock:
            conn = self.connect()
            try:
                yield conn
            finally:
                conn.close()

    # ---------------------------------------------------------------- init
    def initialise(self) -> None:
        conn = self.connect()
        try:
            conn.executescript(SCHEMA)
        finally:
            conn.close()
        with self.tx() as conn:
            # Frozen deltas only matter for an in-flight export; anything else
            # left behind by a crash is garbage.
            conn.execute(
                "DELETE FROM backup_items WHERE backup_id NOT IN"
                " (SELECT id FROM backups WHERE status='running')"
            )
            existing = {r[0] for r in conn.execute("SELECT id FROM disk_blocks")}
            for i in range(BLOCK_COUNT):
                if i not in existing:
                    conn.execute(
                        "INSERT INTO disk_blocks(id, body, dirty, rev, updated_at)"
                        " VALUES (?,?,0,0,NULL)",
                        (i, sqlite3.Binary(ZERO_BLOCK)),
                    )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES ('created_at', ?)"
                " ON CONFLICT(key) DO NOTHING",
                (str(time.time()),),
            )

    def created_at(self) -> float | None:
        with self.q() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key='created_at'").fetchone()
        return float(row[0]) if row else None

    # ---------------------------------------------------------------- disk
    def read_block(self, block_id: int) -> dict[str, Any] | None:
        with self.q() as conn:
            row = conn.execute(
                "SELECT id, body, dirty, rev, updated_at FROM disk_blocks WHERE id=?",
                (block_id,),
            ).fetchone()
        return dict(row) if row else None

    def read_blocks(self, block_ids: list[int]) -> dict[int, dict[str, Any]]:
        if not block_ids:
            return {}
        with self.q() as conn:
            rows = conn.execute(
                "SELECT id, body, dirty, rev, updated_at FROM disk_blocks"
                " WHERE id IN (%s)" % ",".join("?" * len(block_ids)),
                block_ids,
            ).fetchall()
        return {r["id"]: dict(r) for r in rows}

    def write_block(self, block_id: int, body: bytes, *, backup_id: int | None = None) -> dict[str, Any]:
        if len(body) != BLOCK_SIZE:
            raise ValueError(f"block body must be exactly {BLOCK_SIZE} bytes")
        now = time.time()
        with self.tx() as conn:
            row = conn.execute("SELECT rev FROM disk_blocks WHERE id=?", (block_id,)).fetchone()
            if row is None:
                raise KeyError(block_id)
            rev = row["rev"] + 1
            conn.execute(
                "UPDATE disk_blocks SET body=?, dirty=1, rev=?, updated_at=? WHERE id=?",
                (sqlite3.Binary(body), rev, now, block_id),
            )
            conn.execute(
                "INSERT INTO write_log(block_id, at, backup_id, rev) VALUES (?,?,?,?)",
                (block_id, now, backup_id, rev),
            )
        return {"block_id": block_id, "rev": rev, "updated_at": now}

    def disk_stats(self) -> dict[str, Any]:
        with self.q() as conn:
            rows = conn.execute(
                "SELECT id, dirty, rev, updated_at FROM disk_blocks ORDER BY id"
            ).fetchall()
        return {
            "block_count": len(rows),
            "block_size": BLOCK_SIZE,
            "dirty": sum(1 for r in rows if r["dirty"]),
            "written": sum(1 for r in rows if r["rev"] > 0),
            "revisions": sum(r["rev"] for r in rows),
            "blocks": [dict(r) for r in rows],
        }

    # ------------------------------------------------------------- backups
    def backup_by_id(self, backup_id: int) -> dict[str, Any] | None:
        with self.q() as conn:
            row = conn.execute("SELECT * FROM backups WHERE id=?", (backup_id,)).fetchone()
        return dict(row) if row else None

    def latest_running(self) -> dict[str, Any] | None:
        with self.q() as conn:
            row = conn.execute(
                "SELECT * FROM backups WHERE status=? ORDER BY id DESC LIMIT 1", (RUNNING,)
            ).fetchone()
        return dict(row) if row else None

    def last_successful(self) -> dict[str, Any] | None:
        with self.q() as conn:
            row = conn.execute(
                "SELECT * FROM backups WHERE status=? ORDER BY id DESC LIMIT 1", (SUCCESS,)
            ).fetchone()
        return dict(row) if row else None

    def start_backup(self, *, retry_of: int | None = None) -> dict[str, Any]:
        """Atomically create the attempt row and freeze the dirty delta."""
        with self.tx() as conn:
            running = conn.execute(
                "SELECT id FROM backups WHERE status=?", (RUNNING,)
            ).fetchone()
            if running:
                raise RuntimeError(f"backup {running['id']} is already running")

            base = conn.execute(
                "SELECT id FROM backups WHERE status=? ORDER BY id DESC LIMIT 1", (SUCCESS,)
            ).fetchone()
            base_id = base["id"] if base else 0

            if retry_of is not None:
                prior = conn.execute(
                    "SELECT base_id, status FROM backups WHERE id=?", (retry_of,)
                ).fetchone()
                if prior is None:
                    raise KeyError(retry_of)
                if prior["status"] not in (ABORTED, FAILED):
                    raise ValueError("only an aborted or failed backup can be retried")
                base_id = prior["base_id"]

            dirty = conn.execute(
                "SELECT id, body, rev FROM disk_blocks WHERE dirty=1 ORDER BY id"
            ).fetchall()
            now = time.time()
            cur = conn.execute(
                "INSERT INTO backups(base_id, status, started_at, exported_blocks)"
                " VALUES (?,?,?,?)",
                (base_id, RUNNING, now, len(dirty)),
            )
            new_id = cur.lastrowid
            for r in dirty:
                conn.execute(
                    "INSERT INTO backup_items(backup_id, block_id, body) VALUES (?,?,?)",
                    (new_id, r["id"], sqlite3.Binary(r["body"])),
                )
                conn.execute("UPDATE disk_blocks SET dirty=0 WHERE id=?", (r["id"],))
                conn.execute(
                    "INSERT INTO write_log(block_id, at, backup_id, rev) VALUES (?,?,?,?)",
                    (r["id"], now, new_id, r["rev"]),
                )
        result = self.backup_by_id(new_id)
        assert result is not None
        return result

    def backup_item_count(self, backup_id: int) -> int:
        with self.q() as conn:
            return conn.execute(
                "SELECT COUNT(*) FROM backup_items WHERE backup_id=?", (backup_id,)
            ).fetchone()[0]

    def fetch_backup_items(self, backup_id: int, offset: int, limit: int) -> list[tuple[int, bytes]]:
        with self.q() as conn:
            rows = conn.execute(
                "SELECT block_id, body FROM backup_items WHERE backup_id=?"
                " ORDER BY block_id LIMIT ? OFFSET ?",
                (backup_id, limit, offset),
            ).fetchall()
        return [(r["block_id"], bytes(r["body"])) for r in rows]

    def requeue_backup_items(self, backup_id: int) -> None:
        """Re-dirty every block frozen by a failed/aborted attempt."""
        with self.tx() as conn:
            ids = [
                r["block_id"]
                for r in conn.execute(
                    "SELECT block_id FROM backup_items WHERE backup_id=?", (backup_id,)
                )
            ]
            for bid in ids:
                conn.execute("UPDATE disk_blocks SET dirty=1 WHERE id=?", (bid,))

    def delete_backup_items(self, backup_id: int) -> None:
        with self.tx() as conn:
            conn.execute("DELETE FROM backup_items WHERE backup_id=?", (backup_id,))

    def finalise_backup(
        self,
        backup_id: int,
        *,
        status: str,
        package_path: str | None = None,
        package_sha: str | None = None,
        package_bytes: int | None = None,
        export_ms: float | None = None,
        disk_write_ms: float | None = None,
        peak_retained: int = 0,
        peak_retained_bytes: int = 0,
        peak_rss_bytes: int = 0,
        paused_total_ms: float = 0.0,
        error: str | None = None,
    ) -> dict[str, Any]:
        with self.tx() as conn:
            conn.execute(
                "UPDATE backups SET status=?, finished_at=?, package=?, package_sha=?,"
                " package_bytes=?, export_ms=?, disk_write_ms=?, peak_retained=?,"
                " peak_retained_bytes=?, peak_rss_bytes=?, paused_total_ms=?, error=?"
                " WHERE id=?",
                (
                    status,
                    time.time(),
                    package_path,
                    package_sha,
                    package_bytes,
                    export_ms,
                    disk_write_ms,
                    peak_retained,
                    peak_retained_bytes,
                    peak_rss_bytes,
                    paused_total_ms,
                    error,
                    backup_id,
                ),
            )
        result = self.backup_by_id(backup_id)
        assert result is not None
        return result

    def previous_package(self) -> dict[str, Any] | None:
        """Latest successful package still present on disk."""
        with self.q() as conn:
            row = conn.execute(
                "SELECT id, base_id, package, package_sha, package_bytes, finished_at,"
                " exported_blocks FROM backups"
                " WHERE status=? AND package IS NOT NULL ORDER BY id DESC LIMIT 1",
                (SUCCESS,),
            ).fetchone()
        if row is None or not os.path.exists(row["package"]):
            return None
        return dict(row)

    def successful_package(self, backup_id: int) -> dict[str, Any] | None:
        with self.q() as conn:
            row = conn.execute(
                "SELECT id, base_id, package, package_sha, package_bytes, finished_at,"
                " exported_blocks FROM backups"
                " WHERE id=? AND status=? AND package IS NOT NULL",
                (backup_id, SUCCESS),
            ).fetchone()
        if row is None or not os.path.exists(row["package"]):
            return None
        return dict(row)

    def history(self, limit: int = 20) -> list[dict[str, Any]]:
        with self.q() as conn:
            rows = conn.execute(
                "SELECT id, base_id, status, started_at, finished_at, error,"
                " exported_blocks, export_ms, disk_write_ms, peak_retained,"
                " peak_retained_bytes, peak_rss_bytes, paused_total_ms,"
                " package, package_bytes, package_sha"
                " FROM backups ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]
