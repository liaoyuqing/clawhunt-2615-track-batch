"""Request shapes and per-event validation for POST /api/track/batch."""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

EVENT_NAME_MAX = 64
REASON_INVALID_EVENT = "invalid_event"
REASON_UNKNOWN_EVENT = "unknown_event_name"
REASON_MISSING_TS = "missing_ts"
REASON_INVALID_TS = "invalid_ts"


@dataclass
class RawEnvelope:
    sdk_version: str | None
    app_version: str | None
    device: dict[str, Any]
    events: list[Any]
    anon_id: Any
    top_level_identity_fields: dict[str, Any]


@dataclass
class AcceptedEvent:
    event_index: int
    event_name: str
    ts: datetime
    ts_corrected: bool
    props: dict[str, Any]


def parse_envelope(body: Any) -> RawEnvelope:
    """Validate the envelope itself (not the individual events)."""
    from ...errors import TrackError

    if not isinstance(body, dict):
        raise TrackError(422, "TRK_BODY_NOT_OBJECT", "request body must be a JSON object")

    events = body.get("events")
    if events is None:
        raise TrackError(422, "TRK_EVENTS_MISSING", "events is required", {"loc": ["body", "events"]})
    if not isinstance(events, list):
        raise TrackError(422, "TRK_EVENTS_NOT_ARRAY", "events must be an array", {"loc": ["body", "events"]})
    if len(events) == 0:
        raise TrackError(422, "TRK_EVENTS_EMPTY", "events must not be empty", {"loc": ["body", "events"]})

    device = body.get("device", {})
    if device is None:
        device = {}
    if not isinstance(device, dict):
        raise TrackError(422, "TRK_DEVICE_NOT_OBJECT", "device must be a JSON object")

    sdk_version = body.get("sdk_version")
    app_version = body.get("app_version")
    for field_name, value in (("sdk_version", sdk_version), ("app_version", app_version)):
        if value is not None and not isinstance(value, str):
            raise TrackError(422, "TRK_VERSION_NOT_STRING", f"{field_name} must be a string")

    identity_fields = {
        key: body[key] for key in ("contact_id", "org_id", "site_id") if key in body
    }
    return RawEnvelope(
        sdk_version=sdk_version,
        app_version=app_version,
        device=device,
        events=events,
        anon_id=body.get("anon_id"),
        top_level_identity_fields=identity_fields,
    )


def looks_like_uuid_v4(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError, TypeError):
        return False
    return parsed.version == 4 and str(parsed) == value.lower()


def _parse_ts(value: Any) -> datetime | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        seconds = float(value)
        if seconds > 1e11:  # client sent epoch milliseconds
            seconds /= 1000.0
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    return None


def classify_event(
    raw: Any,
    index: int,
    allowed_events: tuple[str, ...],
    received_at: datetime,
    max_skew_seconds: int,
) -> tuple[AcceptedEvent | None, str | None]:
    """Return (accepted_event, None) or (None, rejection_reason)."""
    if not isinstance(raw, dict):
        return None, REASON_INVALID_EVENT

    name = raw.get("event")
    if not isinstance(name, str) or not name.strip() or len(name) > EVENT_NAME_MAX:
        return None, REASON_INVALID_EVENT
    name = name.strip()
    if name not in allowed_events:
        return None, REASON_UNKNOWN_EVENT

    if "ts" not in raw or raw.get("ts") is None:
        return None, REASON_MISSING_TS
    ts = _parse_ts(raw.get("ts"))
    if ts is None:
        return None, REASON_INVALID_TS

    props = raw.get("props")
    if props is None:
        props = {}
    if not isinstance(props, dict):
        return None, REASON_INVALID_EVENT

    corrected = abs((ts - received_at).total_seconds()) > max_skew_seconds
    return (
        AcceptedEvent(
            event_index=index,
            event_name=name,
            ts=received_at if corrected else ts,
            ts_corrected=corrected,
            props=props,
        ),
        None,
    )


def strip_identity_fields(raw: Any) -> Any:
    """Drop client supplied identity fields; they are never trusted.

    The returned mapping has no contact_id, org_id or site_id key, so a forged
    value cannot reach the queue payload even by accident.
    """
    if not isinstance(raw, dict):
        return raw
    return {k: v for k, v in raw.items() if k not in ("contact_id", "org_id", "site_id")}
