"""Authenticated market captures and a bounded synthetic capture control."""

from pathlib import Path
import sqlite3
from threading import Lock
from typing import Literal

from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

from azworxquant.v6.market_captures import ingest, snapshot


class CaptureRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    month: Literal["2025-01", "2025-02", "2025-03"]


def mount_market(app, root: Path):
    gate = Lock()

    @app.get("/api/v1/market/captures")
    def captures(source: Literal["synthetic", "binance_vision"] = "synthetic"):
        try:
            return snapshot(root, source)
        except (ValueError, OSError, TypeError, KeyError, sqlite3.Error):
            return JSONResponse({"error": "market_integrity_or_access_unavailable"}, status_code=409)

    @app.post("/api/v1/market/fixture-capture")
    def capture(body: CaptureRequest):
        if not gate.acquire(blocking=False):
            return JSONResponse({"error": "market_capture_in_progress"}, status_code=409)
        try:
            return ingest(root, body.month, fixture=True)
        except (ValueError, OSError, TypeError, KeyError, sqlite3.Error):
            return JSONResponse({"error": "market_capture_unavailable"}, status_code=409)
        finally:
            gate.release()
