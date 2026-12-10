"""Stateless FastAPI web adapter for Benefits Navigator using ``provclient`` only."""

from .app import app, create_app

__all__ = ["app", "create_app"]
