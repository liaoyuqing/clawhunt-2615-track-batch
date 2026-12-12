"""Structured JSON logs on stdout, one record per line."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any


def log_event(event: str, level: str = "info", **fields: Any) -> None:
    record: dict[str, Any] = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "event": event,
    }
    record.update(fields)
    print(json.dumps(record, separators=(",", ":"), default=str), flush=True)
