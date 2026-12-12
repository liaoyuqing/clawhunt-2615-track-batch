"""Redis Stream producer plus alert and dead-letter helpers."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from ..config import Settings


def enqueue_batch(redis: Any, settings: Settings, payload: dict[str, Any]) -> str:
    """Append one batch to the stream; returns the stream message id."""
    encoded = json.dumps(payload, separators=(",", ":"), default=str)
    return str(redis.xadd(settings.stream_key, {"payload": encoded}))


def stream_depth(redis: Any, settings: Settings) -> int:
    return int(redis.xlen(settings.stream_key))


def pending_count(redis: Any, settings: Settings) -> int:
    try:
        summary = redis.xpending(settings.stream_key, settings.consumer_group)
    except Exception:
        return 0
    if isinstance(summary, dict):
        return int(summary.get("pending", 0) or 0)
    return int(summary[0]) if summary else 0


def emit_alert(redis: Any, settings: Settings, alert: dict[str, Any]) -> None:
    """Append one alert record; alerting must never mask the original failure."""
    record: dict[str, Any] = {
        "level": alert.pop("level", "warning"),
        "service": settings.service_name,
        "at": datetime.now(timezone.utc).isoformat(),
    }
    record.update(alert)
    try:
        redis.rpush(
            settings.alert_list_key,
            json.dumps(record, separators=(",", ":"), default=str),
        )
    except Exception:
        pass
