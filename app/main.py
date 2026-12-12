"""FastAPI application factory for the tracking ingest service."""
from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from .api.track.batch import get_redis, router as track_router
from .db import get_engine
from .errors import TrackError


def create_app() -> FastAPI:
    app = FastAPI(
        title="Member Space Platform - Tracking Ingest",
        version="1.0.0",
        description="Batch ingestion endpoint, Redis Stream queue and COPY worker.",
    )
    app.include_router(track_router)

    @app.exception_handler(TrackError)
    async def _track_error_handler(request: Request, exc: TrackError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.to_body())

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        checks = {"redis": "ok", "database": "ok"}
        try:
            get_redis().ping()
        except Exception:
            checks["redis"] = "unavailable"
        try:
            with get_engine().connect() as connection:
                connection.execute(text("SELECT 1"))
        except Exception:
            checks["database"] = "unavailable"
        healthy = all(value == "ok" for value in checks.values())
        return JSONResponse(
            status_code=200 if healthy else 503,
            content={"status": "ok" if healthy else "degraded", **checks},
        )

    return app


app = create_app()
