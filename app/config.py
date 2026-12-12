"""Runtime configuration.

Every value comes from an environment variable; nothing is written to disk and
no credential or host is embedded in the source tree.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache

DEFAULT_EVENT_ALLOWLIST: tuple[str, ...] = (
    "app_open",
    "app_close",
    "page_view",
    "resource_view",
    "contact_click",
    "search",
    "share",
    "form_submit",
)


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"environment variable {name} is required")
    return value


def _integer(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError as exc:  # pragma: no cover - configuration error path
        raise RuntimeError(f"environment variable {name} must be an integer") from exc


@dataclass(frozen=True)
class Settings:
    """Immutable process settings for the tracking ingest service."""

    database_url: str
    redis_url: str
    token_secret: str
    ip_pepper: str
    max_events: int = 50
    max_body_bytes: int = 65536
    max_inflated_bytes: int = 1048576
    max_ts_skew_seconds: int = 86400
    stream_key: str = "track:events"
    consumer_group: str = "track_ingest"
    alert_list_key: str = "track:alerts"
    dead_letter_stream: str = "track:events:dead"
    retry_key_prefix: str = "track:retry:"
    max_attempts: int = 3
    allowed_events: tuple[str, ...] = DEFAULT_EVENT_ALLOWLIST
    service_name: str = "track-ingest"

    @classmethod
    def from_env(cls) -> "Settings":
        allowed_raw = os.environ.get("TRACK_ALLOWED_EVENTS", "").strip()
        allowed = (
            tuple(part.strip() for part in allowed_raw.split(",") if part.strip())
            if allowed_raw
            else DEFAULT_EVENT_ALLOWLIST
        )
        return cls(
            database_url=_required("TRACK_DATABASE_URL"),
            redis_url=_required("TRACK_REDIS_URL"),
            token_secret=_required("TRACK_TOKEN_SECRET"),
            ip_pepper=_required("TRACK_IP_PEPPER"),
            max_events=_integer("TRACK_MAX_EVENTS", 50),
            max_body_bytes=_integer("TRACK_MAX_BODY_BYTES", 65536),
            max_inflated_bytes=_integer("TRACK_MAX_INFLATED_BYTES", 1048576),
            max_ts_skew_seconds=_integer("TRACK_MAX_TS_SKEW_SECONDS", 86400),
            stream_key=os.environ.get("TRACK_STREAM", "track:events"),
            consumer_group=os.environ.get("TRACK_CONSUMER_GROUP", "track_ingest"),
            alert_list_key=os.environ.get("TRACK_ALERT_LIST", "track:alerts"),
            dead_letter_stream=os.environ.get("TRACK_DEAD_LETTER_STREAM", "track:events:dead"),
            retry_key_prefix=os.environ.get("TRACK_RETRY_KEY_PREFIX", "track:retry:"),
            max_attempts=_integer("TRACK_MAX_ATTEMPTS", 3),
            allowed_events=allowed,
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings.from_env()
