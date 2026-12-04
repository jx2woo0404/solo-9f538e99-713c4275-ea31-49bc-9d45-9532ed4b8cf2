"""Virtual 4 KiB-block disk with incremental online backup."""

from .app import create_app

__all__ = ["create_app"]
