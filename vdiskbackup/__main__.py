"""Waitress entry point used by both local runs and the Docker image."""

from __future__ import annotations

import os

from waitress import serve

from .app import create_app


def main() -> None:
    app = create_app()
    host = os.environ.get("VDISK_HOST", "0.0.0.0")
    port = int(os.environ.get("VDISK_PORT", "8080"))
    threads = int(os.environ.get("VDISK_THREADS", "8"))
    serve(app, host=host, port=port, threads=threads, ident="vdisk-backup")


if __name__ == "__main__":
    main()
