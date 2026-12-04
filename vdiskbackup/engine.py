"""Single-flight asynchronous incremental backup exporter.

Lifecycle of an attempt:

0. ``start`` publishes a ``starting`` phase (visible via ``/api/status``) and
   raises the single-flight guard before doing any work.  The dirty delta is
   then frozen by ``Store.start_backup`` and the worker thread is launched.
   The manager lock is never held across the freeze transaction or thread
   launch, so status polls, block writes and downloads stay responsive while
   preparation is in progress.
1. ``Store.start_backup`` freezes the dirty delta (bodies at the start instant)
   and records the baseline.
2. This worker reads frozen bodies in small batches and streams a zip.
3. On success the zip is renamed atomically, fsynced and the attempt is marked
   successful.  Blocks written during the export stayed dirty and belong to the
   next attempt.
4. On abort/failure the frozen bodies are re-marked dirty, the attempt keeps its
   baseline, and the previously successful zip is left untouched for download.
5. If the worker thread itself cannot be launched (resource exhaustion,
   ``RuntimeError: can't start new thread`` ...), ``start`` runs the same
   failure bookkeeping synchronously: the attempt is marked ``failed`` with the
   reason, the frozen blocks are requeued and the start guard is released.
   The page reports the reason and a new round can start immediately without a
   process restart; the baseline stays the last successful backup.

Only one worker thread can exist at a time.  A row left ``running`` by a
process crash is failed and requeued on startup.
"""

from __future__ import annotations

import hashlib
import json
import os
import resource
import tempfile
import threading
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .db import BLOCK_COUNT, BLOCK_SIZE, ABORTED, FAILED, SUCCESS, Store

BATCH_BLOCKS = 4


def _peak_rss_bytes() -> int:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Linux: KiB.  macOS: bytes.
    return int(usage) if usage > 10_000_000 else int(usage) * 1024


class _Aborted(Exception):
    pass


@dataclass
class RunState:
    backup_id: int | None = None
    phase: str = "idle"  # idle|starting|running|paused|aborting|success|aborted|failed
    total: int = 0
    done: int = 0
    current_block: int | None = None
    delay_ms: int = 0
    retry_of: int | None = None
    started_at: float | None = None
    # Extra copies of old 4 KiB blocks retained in memory during the export
    # (the frozen snapshot is not in RAM; batches are).
    retained_now: int = 0
    peak_retained: int = 0
    peak_retained_bytes: int = 0
    rss_start_bytes: int = 0
    peak_rss_bytes: int = 0
    active_seconds: float = 0.0
    paused_seconds: float = 0.0
    disk_write_ms: float = 0.0
    export_ms: float = 0.0
    error: str | None = None
    message: str = "idle"
    finished: bool = False


class BackupManager:
    def __init__(self, store: Store, packages_dir: str | os.PathLike[str]):
        self.store = store
        self.packages_dir = Path(packages_dir)
        self.packages_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        # True from the moment start() claims the single-flight slot until the
        # worker actually enters _run (or launch failure terminates the round).
        # Covers the window where the new thread object exists but is not yet
        # alive, so duplicate starts are rejected as busy during preparation.
        self._starting = False
        self._pause = threading.Event()
        self._abort = threading.Event()
        self.state = RunState()
        self._sweep_partials()
        self._recover_orphan()

    # --------------------------------------------------------------- helpers
    def _sweep_partials(self) -> None:
        for p in self.packages_dir.glob("*.zip.part"):
            try:
                p.unlink()
            except OSError:
                pass

    def _recover_orphan(self) -> None:
        orphan = self.store.latest_running()
        if orphan is None:
            return
        self.store.requeue_backup_items(orphan["id"])
        self.store.delete_backup_items(orphan["id"])
        self.store.finalise_backup(
            orphan["id"], status=FAILED, error="process restarted during export"
        )

    def busy(self) -> bool:
        with self._lock:
            return self._starting or (
                self._thread is not None and self._thread.is_alive()
            )

    def _set(self, **kw: Any) -> None:
        with self._lock:
            for k, v in kw.items():
                setattr(self.state, k, v)

    # --------------------------------------------------------------- status
    def status(self) -> dict[str, Any]:
        with self._lock:
            s = self.state
            latest = self.store.backup_by_id(s.backup_id) if s.backup_id else None
            download = self.store.previous_package()
            last_ok = self.store.last_successful()
            snapshot = {
                "backup_id": s.backup_id,
                "phase": s.phase,
                "busy": self.busy(),
                "preparing": s.phase == "starting",
                "retry_of": s.retry_of,
                "total_blocks": s.total,
                "exported_blocks": s.done,
                "current_block": s.current_block,
                "delay_ms": s.delay_ms,
                "paused": self._pause.is_set(),
                "started_at": s.started_at,
                # Actual freeze instant of this round (backups.started_at,
                # recorded inside the freeze transaction); the page marks it.
                "frozen_at": s.started_at,
                "retained_now": s.retained_now,
                "peak_retained": s.peak_retained,
                "peak_retained_bytes": s.peak_retained_bytes,
                "rss_start_bytes": s.rss_start_bytes,
                "peak_rss_bytes": s.peak_rss_bytes,
                "active_ms": round(s.active_seconds * 1000, 1),
                "paused_ms": round(s.paused_seconds * 1000, 1),
                "disk_write_ms": round(s.disk_write_ms, 1),
                "export_ms": round(s.export_ms, 1),
                "error": s.error,
                "message": s.message,
            }
        return {
            "state": snapshot,
            "latest_backup": latest,
            "last_success": last_ok,
            "download": download,
        }

    # -------------------------------------------------------------- control
    def start(self, *, delay_ms: int = 0, retry: bool = False) -> dict[str, Any]:
        if delay_ms < 0 or delay_ms > 60_000:
            raise ValueError("delay must be between 0 and 60000 ms")
        with self._lock:
            if self._starting or (
                self._thread is not None and self._thread.is_alive()
            ):
                raise RuntimeError("a backup is already starting or running")
            retry_of = self._resolve_retry(retry)
            self._pause.clear()
            self._abort.clear()
            # Claim the single-flight slot and publish the "preparing" phase
            # before the freeze/thread setup.  _starting stays set until the
            # worker enters _run or the launch-failure path terminates the
            # round, so a second start is rejected with "busy" even in the
            # gap before the new thread is alive.
            self._starting = True
            self.state = RunState(
                phase="starting",
                delay_ms=int(delay_ms),
                retry_of=retry_of,
                started_at=None,
                message="preparing export thread",
            )

        # The freeze transaction runs outside the manager lock: concurrent
        # status polls, block writes and downloads must stay responsive while
        # preparation is underway, and a slow/blocked thread launch must keep
        # the "starting" phase observable.  The Store has its own lock.
        try:
            backup = self.store.start_backup(retry_of=retry_of)
        except BaseException:
            with self._lock:
                self._starting = False
                if self.state.backup_id is None and self.state.phase == "starting":
                    self.state = RunState(message="idle")
            raise

        try:
            with self._lock:
                # started_at is the freeze instant recorded inside the
                # start_backup transaction; the page marks this value.
                self.state = RunState(
                    backup_id=backup["id"],
                    phase="starting",
                    total=backup["exported_blocks"],
                    delay_ms=int(delay_ms),
                    retry_of=retry_of,
                    started_at=backup["started_at"],
                    rss_start_bytes=_peak_rss_bytes(),
                    peak_rss_bytes=_peak_rss_bytes(),
                    message="preparing export thread",
                )
                t = self._create_worker_thread(backup["id"])
                self._thread = t
            # Thread creation/start can block or raise under resource pressure
            # (e.g. RuntimeError: can't start new thread).  Do not hold the
            # manager lock across it so /api/status still reports "starting".
            t.start()
        except Exception as exc:
            self._fail_launch(backup, exc)
            raise RuntimeError(
                f"export thread failed to start: {type(exc).__name__}: {exc}"
            ) from exc
        return self.status()

    def _resolve_retry(self, retry: bool) -> int | None:
        if not retry:
            return None
        return self._newest_retryable()["id"]

    def _create_worker_thread(self, backup_id: int) -> threading.Thread:
        """Seam for constructing the export worker (tests may replace it)."""
        return threading.Thread(
            target=self._run,
            args=(backup_id,),
            daemon=True,
            name=f"backup-{backup_id}",
        )

    def _fail_launch(self, backup: dict[str, Any], exc: BaseException) -> None:
        """End the round when the export thread could not be started.

        The freeze already committed the attempt row and copied the dirty
        bodies into ``backup_items``.  Run the same bookkeeping as the worker's
        failure path: hand the frozen blocks back to the dirty set (so the
        next round re-freezes their latest values), drop the snapshot rows and
        mark the attempt ``failed`` with the reason.  The previous successful
        package is never touched.  The manager guard is released so a new
        round can start immediately after resources recover -- no restart.
        """
        backup_id = backup["id"]
        reason = f"{type(exc).__name__}: {exc}"
        msg = f"export thread failed to start: {reason}"
        try:
            self.store.requeue_backup_items(backup_id)
            self.store.delete_backup_items(backup_id)
            self.store.finalise_backup(
                backup_id,
                status=FAILED,
                error=msg,
                export_ms=0.0,
                disk_write_ms=0.0,
                peak_retained=0,
                peak_retained_bytes=0,
                peak_rss_bytes=0,
                paused_total_ms=0.0,
            )
        except Exception as finalise_exc:  # noqa: BLE001 - keep the guard releasable
            msg = (f"{msg}; failure bookkeeping also failed: "
                   f"{type(finalise_exc).__name__}: {finalise_exc}")
        with self._lock:
            self._starting = False
            self._thread = None
            self.state.phase = "failed"
            self.state.message = "export thread failed to start; round ended"
            self.state.error = msg
            self.state.finished = True
            self.state.current_block = None
            self.state.retained_now = 0
            self.state.export_ms = 0.0

    def _newest_retryable(self) -> dict[str, Any]:
        hist = self.store.history(limit=2)
        if not hist:
            raise ValueError("no backup has been attempted yet")
        newest = hist[0]
        if newest["status"] not in (ABORTED, FAILED):
            raise ValueError("only the most recent backup can be retried, and only if it "
                             "was aborted or failed")
        return newest

    def set_delay(self, delay_ms: int) -> dict[str, Any]:
        if delay_ms < 0 or delay_ms > 60_000:
            raise ValueError("delay must be between 0 and 60000 ms")
        with self._lock:
            self.state.delay_ms = int(delay_ms)
        return self.status()

    def pause(self) -> dict[str, Any]:
        self._pause.set()
        with self._lock:
            if self.state.phase == "running":
                self.state.phase = "paused"
                self.state.message = "paused"
        return self.status()

    def resume(self) -> dict[str, Any]:
        self._pause.clear()
        with self._lock:
            if self.state.phase == "paused":
                self.state.phase = "running"
                self.state.message = "running"
        return self.status()

    def abort(self) -> dict[str, Any]:
        self._abort.set()
        self._pause.clear()
        with self._lock:
            if self.state.phase in ("starting", "running", "paused"):
                self.state.phase = "aborting"
                self.state.message = "aborting"
        return self.status()

    # ---------------------------------------------------------------- worker
    def _throttled_sleep(self) -> None:
        """Sleep one delay slice, honoring pause and abort."""
        delay = self.state.delay_ms
        if delay <= 0:
            return
        deadline = time.perf_counter() + delay / 1000.0
        while True:
            if self._abort.is_set():
                raise _Aborted()
            if self._pause.is_set():
                self._wait_while_paused()
                deadline = time.perf_counter() + delay / 1000.0
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                return
            time.sleep(min(remaining, 0.02))

    def _wait_while_paused(self) -> None:
        t0 = time.perf_counter()
        self._set(phase="paused")
        while self._pause.is_set():
            if self._abort.is_set():
                self._set(paused_seconds=self.state.paused_seconds
                          + time.perf_counter() - t0)
                raise _Aborted()
            time.sleep(0.02)
        with self._lock:
            self.state.paused_seconds += time.perf_counter() - t0
        if not self._abort.is_set():
            self._set(phase="running")

    def _run(self, backup_id: int) -> None:
        tmp_path: str | None = None
        t_start = time.perf_counter()
        try:
            # Abort requested while the thread was still being prepared.
            if self._abort.is_set():
                raise _Aborted()
            total = self.store.backup_item_count(backup_id)
            with self._lock:
                # The worker is live: preparation is over.  Release the
                # startup guard and publish the running phase.
                self._starting = False
                self.state.phase = "running"
                self.state.total = total
                self.state.message = "running"
            # Retained old-block copies: every frozen snapshot body in the DB
            # plus the copies currently loaded into RAM for packaging.  The
            # peak is the maximum of that sum.
            baseline_retained = total
            self._set(
                retained_now=baseline_retained + min(BATCH_BLOCKS, total),
                peak_retained=max(self.state.peak_retained,
                                  baseline_retained + min(BATCH_BLOCKS, total)),
                peak_retained_bytes=max(self.state.peak_retained_bytes,
                                        (baseline_retained + min(BATCH_BLOCKS, total))
                                        * BLOCK_SIZE),
            )

            fd, tmp_path = tempfile.mkstemp(
                prefix=f".backup-{backup_id}-", suffix=".zip.part", dir=self.packages_dir
            )
            os.close(fd)
            manifest_blocks: list[dict[str, Any]] = []
            offset = 0
            done = 0

            with zipfile.ZipFile(tmp_path, "w", zipfile.ZIP_DEFLATED, allowZip64=True) as zf:
                while offset < total:
                    if self._abort.is_set():
                        raise _Aborted()
                    if self._pause.is_set():
                        self._wait_while_paused()

                    batch = self.store.fetch_backup_items(backup_id, offset, BATCH_BLOCKS)
                    if not batch:
                        break
                    batch_ids = {bid for bid, _ in batch}
                    # Snapshot copies still in the DB + this batch held in RAM.
                    retained = baseline_retained + len(batch)
                    self._set(
                        retained_now=retained,
                        peak_retained=max(self.state.peak_retained, retained),
                        peak_retained_bytes=max(self.state.peak_retained_bytes,
                                                retained * BLOCK_SIZE),
                        peak_rss_bytes=max(self.state.peak_rss_bytes, _peak_rss_bytes()),
                    )

                    for block_id, body in batch:
                        if self._abort.is_set():
                            raise _Aborted()
                        if self._pause.is_set():
                            self._wait_while_paused()
                        if len(body) != BLOCK_SIZE:
                            raise ValueError(f"block {block_id} has size {len(body)}")
                        entry = f"blocks/{block_id:04d}.bin"
                        t0 = time.perf_counter()
                        zf.writestr(entry, body)
                        t1 = time.perf_counter()
                        with self._lock:
                            self.state.disk_write_ms += (t1 - t0) * 1000
                        manifest_blocks.append(
                            {
                                "id": block_id,
                                "file": entry,
                                "size": len(body),
                                "sha256": hashlib.sha256(body).hexdigest(),
                            }
                        )
                        done += 1
                        self._set(done=done, current_block=block_id,
                                  peak_rss_bytes=max(self.state.peak_rss_bytes,
                                                     _peak_rss_bytes()))
                        self._throttled_sleep()

                    offset += len(batch_ids)

                backup = self.store.backup_by_id(backup_id)
                assert backup is not None
                manifest = {
                    "format": "vdisk-incremental-v1",
                    "backup_id": backup_id,
                    "base_backup_id": backup["base_id"],
                    "base_kind": "zero-disk" if backup["base_id"] == 0 else "backup",
                    "block_size": BLOCK_SIZE,
                    "block_count": BLOCK_COUNT,
                    "created_at": time.time(),
                    "exported_blocks": len(manifest_blocks),
                    "blocks": manifest_blocks,
                }
                t0 = time.perf_counter()
                zf.writestr(
                    "manifest.json",
                    json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8"),
                )
                t1 = time.perf_counter()
                with self._lock:
                    self.state.disk_write_ms += (t1 - t0) * 1000

            if self._abort.is_set():
                raise _Aborted()

            # Durability: fsync the temp file, hash it, publish atomically.
            t0 = time.perf_counter()
            with open(tmp_path, "rb") as fh:
                os.fsync(fh.fileno())
            sha = _sha256_file(tmp_path)
            size = os.path.getsize(tmp_path)
            final_path = self.packages_dir / f"backup-{backup_id}.zip"
            os.replace(tmp_path, final_path)
            tmp_path = None
            t1 = time.perf_counter()
            with self._lock:
                self.state.disk_write_ms += (t1 - t0) * 1000

            self.store.finalise_backup(
                backup_id,
                status=SUCCESS,
                package_path=str(final_path),
                package_sha=sha,
                package_bytes=size,
                export_ms=(time.perf_counter() - t_start) * 1000,
                disk_write_ms=self.state.disk_write_ms,
                peak_retained=self.state.peak_retained,
                peak_retained_bytes=self.state.peak_retained_bytes,
                peak_rss_bytes=self.state.peak_rss_bytes,
                paused_total_ms=self.state.paused_seconds * 1000,
            )
            self.store.delete_backup_items(backup_id)
            self._set(
                phase="success",
                message="backup completed",
                retained_now=0,
                finished=True,
                export_ms=(time.perf_counter() - t_start) * 1000,
                peak_retained=self.state.peak_retained,
                peak_rss_bytes=max(self.state.peak_rss_bytes, _peak_rss_bytes()),
            )
        except _Aborted:
            _cleanup(tmp_path)
            self._finalise_failure(backup_id, ABORTED, "aborted by user", t_start,
                                   requeue=True)
            self._set(phase="aborted", message="aborted; previous package kept",
                      finished=True, current_block=None, retained_now=0,
                      export_ms=(time.perf_counter() - t_start) * 1000)
        except Exception as exc:  # noqa: BLE001 - never let the worker die silently
            _cleanup(tmp_path)
            msg = f"{type(exc).__name__}: {exc}"
            self._finalise_failure(backup_id, FAILED, msg, t_start, requeue=True)
            self._set(phase="failed", message="failed; previous package kept",
                      error=msg, finished=True, current_block=None, retained_now=0,
                      export_ms=(time.perf_counter() - t_start) * 1000)
        finally:
            with self._lock:
                self._thread = None
                self._starting = False

    def _finalise_failure(self, backup_id: int, status: str, error: str,
                          t_start: float, *, requeue: bool) -> None:
        if requeue:
            self.store.requeue_backup_items(backup_id)
        self.store.delete_backup_items(backup_id)
        self.store.finalise_backup(
            backup_id,
            status=status,
            error=error,
            export_ms=(time.perf_counter() - t_start) * 1000,
            disk_write_ms=self.state.disk_write_ms,
            peak_retained=self.state.peak_retained,
            peak_retained_bytes=self.state.peak_retained_bytes,
            peak_rss_bytes=self.state.peak_rss_bytes,
            paused_total_ms=self.state.paused_seconds * 1000,
        )
        self._set(error=error)


def _cleanup(tmp_path: str | None) -> None:
    if tmp_path and os.path.exists(tmp_path):
        try:
            os.unlink(tmp_path)
        except OSError:
            pass


def _sha256_file(path: str | os.PathLike[str]) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()
