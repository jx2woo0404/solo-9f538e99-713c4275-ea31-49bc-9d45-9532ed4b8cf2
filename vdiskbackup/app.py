"""Flask application for the virtual disk + incremental online backup demo.

HTTP surface
------------
GET  /                     HTML console
GET  /api/disk             block list, dirty flags, revision counters
GET  /api/block/<id>       one block, hex + legible body
PUT  /api/block/<id>       write one block (JSON {"data": "..."} or raw body)
POST /api/backup/start     start one backup (single-flight), optional delay_ms/retry
POST /api/backup/delay     change per-block throttle of the running export
POST /api/backup/pause     pause the running export
POST /api/backup/resume    resume a paused export
POST /api/backup/abort     abort the running export (keeps the old package)
GET  /api/status           live export progress + metrics + download info
GET  /download[?id=N]      download the latest (or a given) successful package
"""

from __future__ import annotations

import base64
import os
import re
from pathlib import Path
from typing import Any

from flask import (
    Flask,
    abort,
    jsonify,
    render_template,
    request,
    send_file,
)
from werkzeug.exceptions import BadRequest

from .db import BLOCK_COUNT, BLOCK_SIZE, Store
from .engine import BackupManager

def create_app(config: dict[str, Any] | None = None) -> Flask:
    cfg = {
        "DATABASE": os.environ.get("VDISK_DB", "/data/vdisk.db"),
        "PACKAGES_DIR": os.environ.get("VDISK_PACKAGES", "/data/packages"),
        "MAX_CONTENT_LENGTH": BLOCK_SIZE * 4,
    }
    if config:
        cfg.update(config)

    app = Flask(__name__, template_folder="templates", static_folder="static")
    app.config.update(cfg)

    db_path = app.config["DATABASE"]
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    store = Store(db_path)
    store.initialise()
    packages_dir = Path(app.config["PACKAGES_DIR"])
    manager = BackupManager(store, packages_dir)

    app.extensions["vdisk"] = {"store": store, "manager": manager}

    # ---------------------------------------------------------------- helpers
    def _json() -> dict[str, Any]:
        try:
            data = request.get_json(silent=True)
        except BadRequest:
            data = None
        return data if isinstance(data, dict) else {}

    def _error(status: int, msg: str, **extra: Any):
        payload = {"ok": False, "error": msg}
        payload.update(extra)
        return jsonify(payload), status

    def _parse_body() -> bytes:
        """Accept raw bytes or hex/base64/zero form in JSON."""
        if request.is_json:
            data = _json()
            if "data" in data:
                raw = data["data"]
                if not isinstance(raw, str):
                    raise ValueError("data must be a string")
                return _decode_block_text(raw)
            return b""
        if request.data:
            return request.get_data(cache=False, as_text=False)
        return b""

    # ------------------------------------------------------------------ pages
    @app.get("/")
    def index():
        return render_template(
            "index.html",
            block_count=BLOCK_COUNT,
            block_size=BLOCK_SIZE,
        )

    # ------------------------------------------------------------------- API
    @app.get("/api/disk")
    def api_disk():
        stats = store.disk_stats()
        return jsonify({
            "ok": True,
            "block_count": stats["block_count"],
            "block_size": stats["block_size"],
            "dirty": stats["dirty"],
            "written": stats["written"],
            "revisions": stats["revisions"],
            "blocks": stats["blocks"],
        })

    @app.get("/api/block/<int:block_id>")
    def api_get_block(block_id: int):
        if not 0 <= block_id < BLOCK_COUNT:
            return _error(404, f"block id out of range 0..{BLOCK_COUNT - 1}")
        row = store.read_block(block_id)
        if row is None:
            return _error(404, "block not found")
        body = bytes(row["body"])
        return jsonify({
            "ok": True,
            "block_id": block_id,
            "rev": row["rev"],
            "dirty": bool(row["dirty"]),
            "updated_at": row["updated_at"],
            "size": len(body),
            "non_zero_bytes": sum(1 for b in body if b != 0),
            "hex": body.hex(),
            "preview": _preview(body),
        })

    @app.put("/api/block/<int:block_id>")
    def api_put_block(block_id: int):
        if not 0 <= block_id < BLOCK_COUNT:
            return _error(404, f"block id out of range 0..{BLOCK_COUNT - 1}")
        try:
            body = _parse_body()
        except ValueError as exc:
            return _error(400, str(exc))
        if len(body) != BLOCK_SIZE:
            return _error(
                400,
                f"body must be exactly {BLOCK_SIZE} bytes (got {len(body)})",
            )
        try:
            result = store.write_block(block_id, body)
        except KeyError:
            return _error(404, "block not found")
        return jsonify({"ok": True, **result})

    # --------------------------------------------------------------- backups
    @app.post("/api/backup/start")
    def api_backup_start():
        data = _json()
        try:
            delay_ms = int(data.get("delay_ms", 0) or 0)
        except (TypeError, ValueError):
            return _error(400, "delay_ms must be an integer")
        retry = bool(data.get("retry", False))
        try:
            status = manager.start(delay_ms=delay_ms, retry=retry)
        except RuntimeError as exc:
            return _error(409, str(exc))
        except ValueError as exc:
            return _error(409, str(exc))
        return jsonify({"ok": True, **status})

    @app.post("/api/backup/delay")
    def api_backup_delay():
        data = _json()
        try:
            delay_ms = int(data.get("delay_ms", 0) or 0)
        except (TypeError, ValueError):
            return _error(400, "delay_ms must be an integer")
        if delay_ms < 0 or delay_ms > 60_000:
            return _error(400, "delay_ms must be between 0 and 60000")
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.set_delay(delay_ms)})

    @app.post("/api/backup/pause")
    def api_backup_pause():
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.pause()})

    @app.post("/api/backup/resume")
    def api_backup_resume():
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.resume()})

    @app.post("/api/backup/abort")
    def api_backup_abort():
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.abort()})

    @app.get("/api/status")
    def api_status():
        data = manager.status()
        data["disk"] = _disk_summary(store)
        data["history"] = [_public_history(h) for h in store.history(limit=12)]
        return jsonify({"ok": True, **data})

    # -------------------------------------------------------------- download
    @app.get("/download")
    def download():
        wanted = request.args.get("id", type=int)
        if wanted is not None:
            pkg = store.successful_package(wanted)
            if pkg is None:
                return abort(404, description="no successful package for that id")
        else:
            pkg = store.previous_package()
            if pkg is None:
                return abort(404, description="no successful package yet")
        path = Path(pkg["package"])
        if not path.exists():
            return abort(404, description="package file is missing")
        return send_file(
            path,
            mimetype="application/zip",
            as_attachment=True,
            download_name=f"vdisk-incremental-backup-{pkg['id']}.zip",
            max_age=0,
        )

    # -------------------------------------------------------------- errors
    @app.errorhandler(404)
    def not_found(_exc):
        if request.path.startswith("/api/") or request.path == "/download":
            return jsonify({"ok": False, "error": "not found"}), 404
        return render_template("index.html", block_count=BLOCK_COUNT,
                               block_size=BLOCK_SIZE), 404

    return app


def _decode_block_text(text: str) -> bytes:
    """Decode a 4 KiB block from ``zero``, hex, or base64 text."""
    t = text.strip()
    if t == "" or t.lower() in ("zero", "zeros", "null"):
        return b"\x00" * BLOCK_SIZE
    compact = re.sub(r"(?i)0x", "", t)
    compact = re.sub(r"[\s:_-]+", "", compact)
    if len(compact) == BLOCK_SIZE * 2 and all(c in "0123456789abcdefABCDEF" for c in compact):
        return bytes.fromhex(compact)
    if len(compact) == BLOCK_SIZE // 2:
        try:
            raw = base64.b64decode(compact, validate=True)
            if len(raw) == BLOCK_SIZE:
                return raw
        except Exception:
            pass
    raise ValueError("data must be 'zero', 4096 raw bytes, 8192 hex chars, "
                     f"or {BLOCK_SIZE // 2} base64 chars")


def _preview(body: bytes) -> str:
    out = []
    for b in body[:48]:
        if b == 0:
            out.append(".")
        elif 32 <= b < 127:
            out.append(chr(b))
        else:
            out.append("·")
    return "".join(out)


def _disk_summary(store: Store) -> dict[str, Any]:
    s = store.disk_stats()
    return {
        "block_count": s["block_count"],
        "block_size": s["block_size"],
        "dirty": s["dirty"],
        "written": s["written"],
        "revisions": s["revisions"],
    }


def _public_history(h: dict[str, Any]) -> dict[str, Any]:
    out = dict(h)
    out.pop("package", None)  # do not leak server paths
    return out
