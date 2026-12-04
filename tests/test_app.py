"""End-to-end tests for the virtual disk incremental backup app.

Run with:  PYTHONPATH=/tmp/lib python3 -m pytest tests -q
(Flask is imported only through the app factory; tests use the WSGI test client.)
"""

from __future__ import annotations

import hashlib
import io
import json
import threading
import time
import zipfile

from vdiskbackup.app import create_app
from vdiskbackup.db import BLOCK_SIZE, Store


def make_app(tmp_path, **kw):
    return create_app({
        "DATABASE": str(tmp_path / "vdisk.db"),
        "PACKAGES_DIR": str(tmp_path / "packages"),
        "TESTING": True,
        **kw,
    })


def hexblock(text: str = "") -> str:
    raw = (text.encode() + b"\x00" * BLOCK_SIZE)[:BLOCK_SIZE]
    return raw.hex()


def put(client, block_id: int, text: str):
    r = client.put(f"/api/block/{block_id}", json={"data": hexblock(text)})
    assert r.status_code == 200, r.get_json()
    return r.get_json()


def read(client, block_id: int):
    return client.get(f"/api/block/{block_id}").get_json()


def start(client, delay_ms=0, retry=False):
    r = client.post("/api/backup/start", json={"delay_ms": delay_ms, "retry": retry})
    assert r.status_code == 200, r.get_json()
    return r.get_json()


def wait_done(client, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = client.get("/api/status").get_json()
        if not st["state"]["busy"] and st["state"]["phase"] in ("success", "aborted", "failed"):
            return st
        time.sleep(0.02)
    raise AssertionError("backup did not finish in time")


def package(client, backup_id=None):
    url = "/download" if backup_id is None else f"/download?id={backup_id}"
    r = client.get(url)
    assert r.status_code == 200
    return zipfile.ZipFile(io.BytesIO(r.data)), r.data


def manifest(zf):
    return json.loads(zf.read("manifest.json"))


def block_bodies(zf, m):
    return {b["id"]: zf.read(b["file"]) for b in m["blocks"]}


def make_many(client, ids, tag):
    for i in ids:
        put(client, i, f"{tag}-{i}")


# ---------------------------------------------------------------- basics
def test_initial_disk_is_128_zero_blocks(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    d = c.get("/api/disk").get_json()
    assert d["block_count"] == 128
    assert d["dirty"] == 0
    for b in d["blocks"]:
        assert b["rev"] == 0 and b["dirty"] == 0
    one = read(c, 0)
    assert one["non_zero_bytes"] == 0 and one["hex"] == "00" * BLOCK_SIZE


def test_write_and_read_roundtrip(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    put(c, 7, "abc")
    got = read(c, 7)
    assert got["non_zero_bytes"] == 3
    assert got["dirty"] is True and got["rev"] == 1
    # raw bytes also accepted
    r = c.put("/api/block/8", data=b"\x01" * BLOCK_SIZE,
              content_type="application/octet-stream")
    assert r.status_code == 200
    short = c.put("/api/block/9", data=b"short", content_type="application/octet-stream")
    assert short.status_code == 400


# ------------------------------------------------------------ increments
def test_first_backup_uses_zero_baseline_and_full_body(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, [1, 2, 3], "v1")
    st = start(c)
    assert st["latest_backup"]["base_id"] == 0
    done = wait_done(c)
    assert done["state"]["phase"] == "success"
    zf, _ = package(c)
    m = manifest(zf)
    assert m["base_backup_id"] == 0 and m["base_kind"] == "zero-disk"
    assert m["backup_id"] == 1
    bodies = block_bodies(zf, m)
    assert sorted(bodies) == [1, 2, 3]
    for i in (1, 2, 3):
        assert bodies[i] == (f"v1-{i}".encode() + b"\x00" * BLOCK_SIZE)[:BLOCK_SIZE]


def test_second_backup_only_exports_writes_since_last_start(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, [1, 2, 3], "v1")
    start(c)
    wait_done(c)
    # no writes -> empty delta, baseline is backup 1
    st = start(c)
    assert st["latest_backup"]["base_id"] == 1
    done = wait_done(c)
    assert done["state"]["phase"] == "success"
    zf, _ = package(c, 2)
    m = manifest(zf)
    assert m["blocks"] == []
    # write one block -> only it is exported, body is the new value
    put(c, 2, "v2")
    start(c)
    wait_done(c)
    zf, _ = package(c, 3)
    m = manifest(zf)
    bodies = block_bodies(zf, m)
    assert list(bodies) == [2]
    assert bodies[2].startswith(b"v2")
    assert m["base_backup_id"] == 2


def test_body_is_value_at_start_not_at_packaging_time(tmp_path):
    """Interleaved write while the export runs must not leak into this package."""
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, list(range(10)), "old")
    r = start(c, delay_ms=400)
    bid = r["latest_backup"]["id"]
    # Give the worker a moment, then overwrite the same blocks mid-flight.
    time.sleep(0.1)
    make_many(c, list(range(10)), "during")
    st = wait_done(c)
    assert st["state"]["phase"] == "success"
    zf, _ = package(c, bid)
    m = manifest(zf)
    bodies = block_bodies(zf, m)
    assert len(bodies) == 10
    for i, body in bodies.items():
        assert body.startswith(b"old"), (i, body[:10])
    # Blocks written during export are still dirty for the next run.
    d = c.get("/api/disk").get_json()
    assert d["dirty"] >= 10
    # Next backup sees exactly those blocks, with the "during" values.
    start(c)
    wait_done(c)
    zf, _ = package(c, bid + 1)
    m2 = manifest(zf)
    bodies2 = block_bodies(zf, m2)
    for i in range(10):
        assert bodies2[i].startswith(b"during")


def test_same_block_interleaved_writes_are_isolated(tmp_path):
    """Repeatedly overwrite one block while backup runs; snapshot stays fixed."""
    app = make_app(tmp_path)
    c = app.test_client()
    put(c, 0, "snapshot")
    r = start(c, delay_ms=300)
    bid = r["latest_backup"]["id"]
    for n in range(5):
        put(c, 0, f"live-{n}")
        time.sleep(0.03)
    st = wait_done(c)
    assert st["state"]["phase"] == "success"
    zf, _ = package(c, bid)
    body = block_bodies(zf, manifest(zf))[0]
    assert body.startswith(b"snapshot")
    assert read(c, 0)["preview"].startswith("live-4")


# -------------------------------------------------------- abort and retry
def test_abort_keeps_old_package_and_retry_reuses_baseline(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, [4, 5], "first")
    start(c)
    wait_done(c)
    zf1, bytes1 = package(c, 1)
    assert bytes1

    make_many(c, [6, 7, 8, 9], "second")
    r = start(c, delay_ms=400)
    bid = r["latest_backup"]["id"]
    assert bid == 2 and r["latest_backup"]["base_id"] == 1
    time.sleep(0.1)
    assert c.post("/api/backup/abort").get_json()["state"]["phase"] in ("aborted", "aborting", "running", "paused")
    st = wait_done(c)
    assert st["state"]["phase"] == "aborted"
    # old package still downloadable, byte-identical
    r = c.get("/download?id=1")
    assert r.status_code == 200 and r.data == bytes1
    assert c.get("/download").status_code == 200
    # the aborted attempt produced no package
    assert c.get("/download?id=2").status_code == 404
    # blocks frozen by the aborted attempt are dirty again
    d = c.get("/api/disk").get_json()
    assert d["dirty"] >= 4

    # retry: new id, same baseline 1, all 4 blocks, values at retry start
    put(c, 6, "changed-after-abort")
    r = start(c, retry=True)
    assert r["latest_backup"]["base_id"] == 1
    assert r["latest_backup"]["id"] == 3
    st = wait_done(c)
    assert st["state"]["phase"] == "success"
    zf, _ = package(c, 3)
    bodies = block_bodies(zf, manifest(zf))
    assert set(bodies) == {6, 7, 8, 9}
    assert bodies[6].startswith(b"changed-after-abort")


def test_abort_then_retry_twice_keeps_baseline(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    put(c, 10, "base")
    start(c)
    wait_done(c)
    for attempt in range(2):
        put(c, 11, f"t{attempt}")
        r = start(c, delay_ms=300)
        assert r["latest_backup"]["base_id"] == 1
        time.sleep(0.05)
        c.post("/api/backup/abort")
        wait_done(c)
        assert c.get(f"/download?id={r['latest_backup']['id']}").status_code == 404
    r = start(c, retry=True)
    assert r["latest_backup"]["base_id"] == 1
    wait_done(c)
    zf, _ = package(c, r["latest_backup"]["id"])
    bodies = block_bodies(zf, manifest(zf))
    assert set(bodies) == {11}
    assert bodies[11].startswith(b"t1")


def test_single_flight(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    put(c, 1, "x")
    start(c, delay_ms=500)
    second = c.post("/api/backup/start", json={"delay_ms": 0})
    assert second.status_code == 409
    c.post("/api/backup/abort")
    wait_done(c)


def test_pause_stops_progress_and_abort_works_while_paused(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, list(range(20)), "p")
    start(c, delay_ms=200)
    time.sleep(0.1)
    c.post("/api/backup/pause")
    s1 = c.get("/api/status").get_json()["state"]
    assert s1["paused"] is True
    time.sleep(0.4)
    s2 = c.get("/api/status").get_json()["state"]
    assert s2["exported_blocks"] == s1["exported_blocks"], (s1, s2)
    c.post("/api/backup/abort")
    wait_done(c)
    assert c.get("/download").status_code == 404  # no successful package yet


def test_pause_then_resume_completes(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, [1, 2], "r")
    start(c, delay_ms=150)
    time.sleep(0.1)
    c.post("/api/backup/pause")
    time.sleep(0.2)
    c.post("/api/backup/resume")
    st = wait_done(c)
    assert st["state"]["phase"] == "success"
    assert st["state"]["paused_ms"] >= 100


def test_metrics_present_and_sane(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, list(range(5)), "m")
    start(c, delay_ms=20)
    st = wait_done(c)
    s = st["state"]
    assert s["export_ms"] > 0
    assert s["disk_write_ms"] >= 0
    assert s["peak_retained"] >= 5
    assert s["peak_retained_bytes"] == s["peak_retained"] * BLOCK_SIZE
    assert s["peak_rss_bytes"] > 0
    hist = st["history"][0]
    assert hist["status"] == "success" and hist["peak_retained"] >= 5


def test_manifest_matches_disk_state_at_start(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    make_many(c, [0, 63, 127], "edges")
    start(c)
    wait_done(c)
    zf, _ = package(c)
    m = manifest(zf)
    assert m["block_size"] == BLOCK_SIZE and m["block_count"] == 128
    assert sorted(b["id"] for b in m["blocks"]) == [0, 63, 127]
    for b in m["blocks"]:
        body = zf.read(b["file"])
        assert len(body) == BLOCK_SIZE
        assert hashlib.sha256(body).hexdigest() == b["sha256"]


def test_page_renders(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    r = c.get("/")
    assert r.status_code == 200
    assert b"virtual" in r.data.lower() or b"\xe8\x99\x9a\xe6\x8b\x9f" in r.data


def test_orphan_running_row_is_recovered(tmp_path):
    store = Store(tmp_path / "vdisk.db")
    store.initialise()
    store.write_block(3, b"x" * BLOCK_SIZE)
    backup = store.start_backup()
    assert backup["status"] == "running"
    # Simulate restart: factory construction should fail + requeue it.
    app = make_app(tmp_path)
    c = app.test_client()
    hist = c.get("/api/status").get_json()["history"]
    assert hist[0]["status"] == "failed"
    d = c.get("/api/disk").get_json()
    assert d["dirty"] == 1


def test_concurrent_writers_during_export(tmp_path):
    app = make_app(tmp_path)
    c1 = app.test_client()
    c2 = app.test_client()
    make_many(c1, list(range(30)), "pre")
    start(c1, delay_ms=100)
    errors = []

    def writer():
        try:
            for n in range(20):
                put(c2, n % 30, f"mid-{n}")
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    t = threading.Thread(target=writer)
    t.start()
    t.join()
    st = wait_done(c1)
    assert not errors
    assert st["state"]["phase"] == "success"
    zf, _ = package(c1, 1)
    for body in block_bodies(zf, manifest(zf)).values():
        assert body.startswith(b"pre")
    # 20 interleaved writes landed in DB and are dirty for backup 2.
    assert c1.get("/api/disk").get_json()["dirty"] >= 1


def test_failure_keeps_old_package_and_retry_uses_original_baseline(tmp_path, monkeypatch):
    import vdiskbackup.engine as engine

    app = make_app(tmp_path)
    c = app.test_client()
    put(c, 12, "ok1")
    start(c)
    wait_done(c)
    old = c.get("/download?id=1")
    assert old.status_code == 200

    put(c, 13, "boom")
    real_sha = engine._sha256_file

    def explode(_path):
        raise OSError("simulated disk failure")

    monkeypatch.setattr(engine, "_sha256_file", explode)
    r = start(c)
    failed_id = r["latest_backup"]["id"]
    st = wait_done(c)
    assert st["state"]["phase"] == "failed"
    assert "simulated disk failure" in (st["state"]["error"] or "")
    assert c.get("/download?id=1").status_code == 200
    assert c.get(f"/download?id={failed_id}").status_code == 404
    # Block 13 is dirty again for the retry.
    assert c.get("/api/disk").get_json()["dirty"] >= 1

    monkeypatch.setattr(engine, "_sha256_file", real_sha)
    put(c, 13, "retried")
    r = start(c, retry=True)
    assert r["latest_backup"]["base_id"] == 1
    assert r["latest_backup"]["id"] == failed_id + 1
    st = wait_done(c)
    assert st["state"]["phase"] == "success"
    zf, _ = package(c, failed_id + 1)
    bodies = block_bodies(zf, manifest(zf))
    assert set(bodies) == {13}
    assert bodies[13].startswith(b"retried")
