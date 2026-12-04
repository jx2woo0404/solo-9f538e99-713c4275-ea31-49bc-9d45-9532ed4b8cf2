"""Regression tests for backup-startup recovery.

Covers the three behaviours required by the startup fix:

1. While the export thread is being prepared the page-facing status API
   reports ``phase == "starting"`` (``preparing=true``, ``busy=true``) with the
   actual freeze time; a second start is rejected as busy (409); block writes
   and download of the previous successful package keep working.  Blocks
   written during the preparation window are captured by the NEXT round at
   its freeze instant with their latest values.
2. When the export thread cannot be started the round is terminated as
   ``failed`` with the reason (API error body + status + history), the frozen
   blocks are requeued and the single-flight guard is released.
3. After the resource condition clears, a new round starts in the same process
   (no restart), keeps the last successful backup as its baseline and produces
   a new downloadable package.
"""

from __future__ import annotations

import io
import json
import threading
import time
import zipfile

from vdiskbackup.app import create_app
from vdiskbackup.db import BLOCK_SIZE
from vdiskbackup.engine import BackupManager


# ----------------------------------------------------------------- helpers
def make_app(tmp_path):
    return create_app({
        "DATABASE": str(tmp_path / "vdisk.db"),
        "PACKAGES_DIR": str(tmp_path / "packages"),
        "TESTING": True,
    })


def hexblock(text: str) -> str:
    raw = (text.encode() + b"\x00" * BLOCK_SIZE)[:BLOCK_SIZE]
    return raw.hex()


def put(client, block_id: int, text: str):
    r = client.put(f"/api/block/{block_id}", json={"data": hexblock(text)})
    assert r.status_code == 200, r.get_json()
    return r.get_json()


def start_ok(client, delay_ms=0, retry=False):
    r = client.post("/api/backup/start", json={"delay_ms": delay_ms, "retry": retry})
    assert r.status_code == 200, r.get_json()
    return r.get_json()


def wait_done(client, timeout=20):
    deadline = time.time() + timeout
    st = None
    while time.time() < deadline:
        st = client.get("/api/status").get_json()
        s = st["state"]
        if not s["busy"] and s["phase"] in ("success", "aborted", "failed"):
            return st
        time.sleep(0.02)
    raise AssertionError(f"backup did not finish in time: {st}")


def wait_phase(client, phase, timeout=10):
    deadline = time.time() + timeout
    st = None
    while time.time() < deadline:
        st = client.get("/api/status").get_json()
        if st["state"]["phase"] == phase:
            return st
        time.sleep(0.01)
    raise AssertionError(f"phase {phase!r} not observed: {st}")


def wait_preparing(client, timeout=10):
    """Wait for the post-freeze 'starting' state (attempt row + freeze time)."""
    deadline = time.time() + timeout
    st = None
    while time.time() < deadline:
        st = client.get("/api/status").get_json()
        s = st["state"]
        if s["phase"] == "starting" and s["backup_id"] is not None:
            return st
        time.sleep(0.01)
    raise AssertionError(f"post-freeze starting state not observed: {st}")


def download_bytes(client, backup_id=None):
    url = "/download" if backup_id is None else f"/download?id={backup_id}"
    r = client.get(url)
    assert r.status_code == 200, (url, r.status_code)
    return r.data


def package_bodies(client, backup_id):
    data = download_bytes(client, backup_id)
    zf = zipfile.ZipFile(io.BytesIO(data))
    m = json.loads(zf.read("manifest.json"))
    return m, {b["id"]: zf.read(b["file"]) for b in m["blocks"]}


class _GatedWorker:
    """Worker-thread stand-in whose start() blocks until the test releases it."""

    def __init__(self, real_thread):
        self._real = real_thread

    def start(self):
        assert self._gate.wait(10), "preparation gate was not released"
        self._real.start()

    def is_alive(self):
        return self._real.is_alive()


# --------------------------------------------- 1. preparation observability
def test_preparing_phase_visible_busy_duplicate_writes_and_download(tmp_path, monkeypatch):
    app = make_app(tmp_path)
    c = app.test_client()
    c2 = app.test_client()
    manager = app.extensions["vdisk"]["manager"]

    # A completed first round gives a baseline and a package that must stay
    # downloadable throughout the preparation window.
    put(c, 1, "baseline-round-1")
    start_ok(c)
    done1 = wait_done(c)
    assert done1["state"]["phase"] == "success"
    pkg1_bytes = download_bytes(c, 1)

    # Pending delta that the gated round will freeze.
    put(c, 10, "prep-freeze-a-10")
    put(c, 11, "prep-freeze-a-11")

    gate = threading.Event()
    real_create = BackupManager._create_worker_thread

    def gated_create(self, backup_id):
        t = real_create(self, backup_id)
        worker = _GatedWorker(t)
        worker._gate = gate
        return worker

    monkeypatch.setattr(BackupManager, "_create_worker_thread", gated_create)

    result: dict = {}

    def click_start():
        try:
            result["resp"] = c.post("/api/backup/start", json={"delay_ms": 0})
        except Exception as exc:  # pragma: no cover - reported below
            result["exc"] = exc

    runner = threading.Thread(target=click_start)
    runner.start()

    # The page-facing status must expose "正在准备" while the thread launch is
    # parked in the gate (post-freeze state carries the attempt + freeze time).
    st = wait_preparing(c2)
    s = st["state"]
    assert s["busy"] is True
    assert s["preparing"] is True
    assert s["backup_id"] == 2
    assert s["frozen_at"] is not None and s["frozen_at"] > 0
    assert s["frozen_at"] == st["latest_backup"]["started_at"]
    assert st["latest_backup"]["status"] == "running"

    # Clicking start again must immediately be told it is busy (409).
    dup = c2.post("/api/backup/start", json={"delay_ms": 0})
    assert dup.status_code == 409, dup.get_json()
    assert "already starting or running" in dup.get_json()["error"]

    # Block writes keep completing during preparation (same blocks that were
    # frozen plus a brand-new one), with the newest values committed.
    put(c2, 10, "during-prep-latest-10")
    put(c2, 11, "during-prep-latest-11")
    put(c2, 12, "during-prep-new-12")
    b10 = c2.get("/api/block/10").get_json()
    assert b10["preview"].startswith("during-prep-latest-10")
    assert c2.get("/api/disk").status_code == 200

    # The previous successful package downloads byte-identically.
    assert download_bytes(c2) == pkg1_bytes
    assert download_bytes(c2, 1) == pkg1_bytes

    # Still preparing after all the interleaved activity.
    st2 = c2.get("/api/status").get_json()
    assert st2["state"]["phase"] == "starting"
    assert st2["state"]["busy"] is True

    gate.set()
    runner.join(timeout=10)
    assert not runner.is_alive(), "start request thread hung"
    assert "exc" not in result, result.get("exc")
    assert result["resp"].status_code == 200, result["resp"].get_json()

    # The gated round exports exactly the values frozen at its start (the
    # "prep-freeze" values), not the writes that landed after the freeze.
    done = wait_done(c2)
    assert done["state"]["phase"] == "success", done["state"]
    m2, bodies2 = package_bodies(c2, 2)
    assert m2["backup_id"] == 2 and m2["base_backup_id"] == 1
    assert sorted(bodies2) == [10, 11]
    assert bodies2[10].startswith(b"prep-freeze-a-10")
    assert bodies2[11].startswith(b"prep-freeze-a-11")

    # The writes interleaved during preparation are all picked up by the next
    # round, using the latest values at that next freeze instant.
    start_ok(c2)
    done3 = wait_done(c2)
    assert done3["state"]["phase"] == "success", done3["state"]
    m3, bodies3 = package_bodies(c2, 3)
    assert m3["base_backup_id"] == 2
    assert sorted(bodies3) == [10, 11, 12]
    assert bodies3[10].startswith(b"during-prep-latest-10")
    assert bodies3[11].startswith(b"during-prep-latest-11")
    assert bodies3[12].startswith(b"during-prep-new-12")


# --------------------------------------------- 2. real thread-start failure
def test_thread_start_failure_ends_round_and_recovers_without_restart(tmp_path, monkeypatch):
    import threading as _threading

    app = make_app(tmp_path)
    c = app.test_client()
    store = app.extensions["vdisk"]["store"]

    put(c, 1, "stable-success-baseline")
    start_ok(c)
    done = wait_done(c)
    assert done["state"]["phase"] == "success"
    pkg1 = download_bytes(c, 1)

    put(c, 2, "pending-before-launch-failure")

    # Simulate resource exhaustion at the real Thread.start() seam.
    def cannot_start(self):
        raise RuntimeError("can't start new thread (resource temporarily unavailable)")

    with monkeypatch.context() as mp:
        mp.setattr(_threading.Thread, "start", cannot_start)
        r = c.post("/api/backup/start", json={"delay_ms": 0})

    # The page sees the reason as an immediate error response ...
    assert r.status_code == 409
    body = r.get_json()
    assert body["ok"] is False
    assert "can't start new thread" in body["error"]

    # ... and the round is terminated (not left "running") with the reason.
    st = c.get("/api/status").get_json()
    s = st["state"]
    assert s["phase"] == "failed"
    assert s["busy"] is False
    assert "can't start new thread" in (s["error"] or "")
    hist0 = st["history"][0]
    assert hist0["id"] == 2 and hist0["status"] == "failed"
    assert "can't start new thread" in (hist0["error"] or "")

    # No row stays running; frozen snapshot rows were cleaned and the blocks
    # were re-marked dirty for the next round.
    assert store.latest_running() is None
    with store.q() as conn:
        leftover = conn.execute(
            "SELECT COUNT(*) FROM backup_items WHERE backup_id=2"
        ).fetchone()[0]
    assert leftover == 0
    dirty = c.get("/api/disk").get_json()["dirty"]
    assert dirty >= 1

    # The previous successful package is still served, byte-identical, and the
    # failed attempt has no package.
    assert download_bytes(c) == pkg1
    assert download_bytes(c, 1) == pkg1
    assert c.get("/download?id=2").status_code == 404

    # Resources recovered (patch scope ended): a brand-new round starts in the
    # same process, without any restart, and keeps baseline #1.  Write the
    # block once more so the next freeze captures the newest value.
    put(c, 2, "after-recovery-latest-value")
    r = c.post("/api/backup/start", json={"delay_ms": 0})
    assert r.status_code == 200, r.get_json()
    assert r.get_json()["latest_backup"]["base_id"] == 1
    assert r.get_json()["latest_backup"]["id"] == 3

    done = wait_done(c)
    assert done["state"]["phase"] == "success", done["state"]
    assert store.latest_running() is None

    m, bodies = package_bodies(c, 3)
    assert m["backup_id"] == 3
    assert m["base_backup_id"] == 1  # baseline stays the last SUCCESS backup
    assert set(bodies) == {2}
    assert bodies[2].startswith(b"after-recovery-latest-value")

    # The freshly produced package is now the default download.
    assert download_bytes(c) == download_bytes(c, 3)


# --------------------------------------------- 3. launch failure via seam
class _BrokenWorker:
    def start(self):
        raise RuntimeError("injected worker launch failure")

    def is_alive(self):
        return False


def test_launch_failure_releases_guard_for_immediate_retry(tmp_path, monkeypatch):
    app = make_app(tmp_path)
    c = app.test_client()
    manager = app.extensions["vdisk"]["manager"]

    put(c, 5, "ok-baseline")
    start_ok(c)
    wait_done(c)

    put(c, 6, "will-be-requeued")
    monkeypatch.setattr(manager, "_create_worker_thread", lambda backup_id: _BrokenWorker())

    r = c.post("/api/backup/start", json={})
    assert r.status_code == 409
    assert "injected worker launch failure" in r.get_json()["error"]

    st = c.get("/api/status").get_json()
    assert st["state"]["phase"] == "failed"
    assert manager.busy() is False

    # Undo the injection and immediately start again through the manager API.
    monkeypatch.undo()
    status = manager.start(delay_ms=0)
    assert status["state"]["phase"] in ("starting", "running")
    done = wait_done(c)
    assert done["state"]["phase"] == "success", done["state"]
    m, bodies = package_bodies(c, done["latest_backup"]["id"])
    assert set(bodies) == {6}
    assert bodies[6].startswith(b"will-be-requeued")


# --------------------------------------------- 4. starting rejects retry too
def test_retry_while_starting_is_busy(tmp_path, monkeypatch):
    app = make_app(tmp_path)
    c = app.test_client()

    put(c, 1, "base")
    start_ok(c)
    wait_done(c)
    put(c, 2, "next")

    gate = threading.Event()
    manager = app.extensions["vdisk"]["manager"]
    real_create = BackupManager._create_worker_thread

    def gated_create(self, backup_id):
        t = real_create(self, backup_id)
        w = _GatedWorker(t)
        w._gate = gate
        return w

    monkeypatch.setattr(BackupManager, "_create_worker_thread", gated_create)

    t = threading.Thread(target=lambda: c.post("/api/backup/start", json={}))
    t.start()
    wait_phase(c, "starting")

    # retry=true while preparation is in flight must also be rejected busy,
    # and must not create a second attempt row.
    r = c.post("/api/backup/start", json={"retry": True})
    assert r.status_code == 409
    gate.set()
    t.join(timeout=10)
    wait_done(c)

    hist = c.get("/api/status").get_json()["history"]
    statuses = [(h["id"], h["status"]) for h in hist[:3]]
    assert statuses[0][1] == "success"  # the gated round completed
    assert [h["id"] for h in hist if h["status"] == "running"] == []
