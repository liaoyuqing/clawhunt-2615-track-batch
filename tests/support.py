"""Shared helpers for the tracking ingest test suite."""
from __future__ import annotations

import gzip
import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

ALLOWED_EVENT = "page_view"


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def epoch_ms(moment: datetime | None = None) -> int:
    return int((moment or now_utc()).timestamp() * 1000)


def token_secret() -> str:
    return os.environ["TRACK_TOKEN_SECRET"]


def member_token(
    contact_id: uuid.UUID | None = None,
    org_id: uuid.UUID | None = None,
    site_id: uuid.UUID | None = None,
    expires_in: int = 3600,
    issued_at: int | None = None,
) -> str:
    from app.services.track_identity import sign_session_token

    return sign_session_token(
        token_secret(),
        contact_id or uuid.uuid4(),
        org_id=org_id,
        site_id=site_id,
        expires_in=expires_in,
        issued_at=issued_at,
    )


def make_event(
    name: str = ALLOWED_EVENT,
    ts: Any = None,
    props: dict[str, Any] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "event": name,
        "ts": epoch_ms() if ts is None else ts,
        "props": {"page": "/members"} if props is None else props,
    }
    event.update(extra)
    return event


def make_events(count: int, **kwargs: Any) -> list[dict[str, Any]]:
    return [make_event(**kwargs) for _ in range(count)]


def envelope(events: list[Any], **overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "sdk_version": "2.4.0",
        "app_version": "1.9.3",
        "device": {"os": "android", "model": "test-device"},
        "events": events,
    }
    body.update(overrides)
    return body


def encode(body: dict[str, Any], use_gzip: bool = False) -> tuple[bytes, dict[str, str]]:
    raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
    headers = {"content-type": "application/json"}
    if use_gzip:
        raw = gzip.compress(raw)
        headers["content-encoding"] = "gzip"
    return raw, headers


def post_batch(
    client,
    body: dict[str, Any],
    token: str | None = None,
    use_gzip: bool = False,
    headers: dict[str, str] | None = None,
):
    raw, base_headers = encode(body, use_gzip=use_gzip)
    send_headers = dict(base_headers)
    if token:
        send_headers["x-session-token"] = token
    if headers:
        send_headers.update(headers)
    return client.post("/api/track/batch", content=raw, headers=send_headers)


def body_of_exact_size(total_bytes: int, event_count: int = 50) -> dict[str, Any]:
    """Build an envelope whose JSON encoding is exactly total_bytes long."""
    body = envelope(make_events(event_count))
    body["device"] = {"os": "android", "pad": ""}

    def size() -> int:
        return len(json.dumps(body, separators=(",", ":")).encode("utf-8"))

    delta = total_bytes - size()
    body["device"]["pad"] = "x" * max(delta, 0)
    while size() < total_bytes:
        body["device"]["pad"] += "x"
    while size() > total_bytes:
        body["device"]["pad"] = body["device"]["pad"][:-1]
    assert size() == total_bytes
    return body


def stream_payloads(redis_client) -> list[dict[str, Any]]:
    stream = os.environ.get("TRACK_STREAM", "track:events")
    payloads = []
    for _message_id, fields in redis_client.xrange(stream):
        payloads.append(json.loads(fields["payload"]))
    return payloads


def alerts(redis_client) -> list[dict[str, Any]]:
    key = os.environ.get("TRACK_ALERT_LIST", "track:alerts")
    return [json.loads(item) for item in redis_client.lrange(key, 0, -1)]


def fetch_rows(engine, batch_id) -> list[dict[str, Any]]:
    from sqlalchemy import text

    with engine.connect() as connection:
        result = connection.execute(
            text(
                "SELECT id, org_id, site_id, contact_id, anon_id, batch_id, event_index, "
                "event_name, ts, ts_corrected, received_at, ip_hash, sdk_version, app_version, "
                "device, props FROM track_event WHERE batch_id = :batch_id ORDER BY event_index"
            ),
            {"batch_id": str(batch_id)},
        )
        return [dict(row._mapping) for row in result]


def fetch_ingest_log(engine, batch_id) -> dict[str, Any] | None:
    from sqlalchemy import text

    with engine.connect() as connection:
        row = connection.execute(
            text(
                "SELECT batch_id, method, row_count, attempts, consumer, duration_ms, status "
                "FROM track_ingest_log WHERE batch_id = :batch_id"
            ),
            {"batch_id": str(batch_id)},
        ).first()
        return dict(row._mapping) if row else None


def count_rows(engine, batch_id) -> int:
    from sqlalchemy import text

    with engine.connect() as connection:
        return int(
            connection.execute(
                text("SELECT count(*) FROM track_event WHERE batch_id = :batch_id"),
                {"batch_id": str(batch_id)},
            ).scalar_one()
        )


def skew_ts(hours: float) -> int:
    return epoch_ms(now_utc() + timedelta(hours=hours))
