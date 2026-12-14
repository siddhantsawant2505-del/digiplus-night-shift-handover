"""NOC FastAPI package exporting the ASGI application and factory."""

from __future__ import annotations

from .app import app, create_app

__all__ = ["app", "create_app"]
