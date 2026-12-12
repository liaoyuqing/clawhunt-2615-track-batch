"""Typed HTTP errors used by the ingest endpoint."""
from __future__ import annotations

from typing import Any


class TrackError(Exception):
    """An error the endpoint turns into a JSON response with a stable code."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.detail = detail or {}

    def to_body(self) -> dict[str, Any]:
        body: dict[str, Any] = {"error": {"code": self.code, "message": self.message}}
        if self.detail:
            body["detail"] = self.detail
        return body
