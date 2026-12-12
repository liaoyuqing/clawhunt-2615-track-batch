"""POST /api/track/batch: validate, decide identity, answer 202, enqueue."""
from __future__ import annotations

import hashlib
import hmac
import json
import uuid
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from redis import Redis
from redis.exceptions import RedisError

from ...config import Settings, get_settings
from ...errors import TrackError
from ...services.body_reader import read_logical_body
from ...services.track_identity import Identity, TokenError, verify_session_token
from ...services.track_queue import enqueue_batch
from .schemas import (
    AcceptedEvent,
    RawEnvelope,
    classify_event,
    looks_like_uuid_v4,
    parse_envelope,
    strip_identity_fields,
)

router = APIRouter()
IDENTITY_KEYS = ("contact_id", "org_id", "site_id")
_redis: Redis | None = None


def get_redis() -> Redis:
    global _redis
    if _redis is None:
        _redis = Redis.from_url(
            get_settings().redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=10,
        )
    return _redis


def reset_redis() -> None:
    global _redis
    _redis = None


def client_ip(request: Request) -> str:
    if request.client is not None and request.client.host:
        return request.client.host
    return "unknown"


def hash_ip(ip: str, pepper: str) -> str:
    return hashlib.sha256((ip + "|" + pepper).encode("utf-8")).hexdigest()[:32]


def hash_anon_id(anon_id: str, key: str) -> str:
    """Anonymous identifiers are pseudonymised with a keyed HMAC before storage.

    The raw UUID v4 only exists in memory for the duration of the request; the
    queue payload and the database store a deterministic pseudonym: the first
    16 bytes of HMAC-SHA256(key, anon_id), with the version nibble set to 4 and
    the variant bits set as RFC 4122 requires, so the stored value is a well
    formed version 4 UUID as the acceptance criteria demand while the raw
    identifier never leaves the process.

    Why this is not reversible: the input is a client generated UUID v4, i.e.
    122 bits of randomness, and the key is a server side secret that never
    leaves the process. Recovering anon_id from the stored value therefore
    requires a keyed exhaustive search over 2^122 candidates, not a rainbow
    table over a small identifier space, so offline brute force is infeasible.
    HMAC is used instead of a plain hash so the derivation cannot be extended
    or recomputed by anyone who learns only the hash function. The mapping is
    stable per deployment key so the same anonymous client still lands in the
    same bucket; rotating the key starts a fresh bucketing epoch, which is the
    documented trade-off (the stored value is an aggregate bucket key, never an
    identity, and old rows are not re-derived).
    """
    digest = bytearray(hmac.new(key.encode("utf-8"), anon_id.encode("utf-8"), hashlib.sha256).digest()[:16])
    digest[6] = (digest[6] & 0x0F) | 0x40
    digest[8] = (digest[8] & 0x3F) | 0x80
    return str(uuid.UUID(bytes=bytes(digest)))


def extract_token(request: Request) -> str | None:
    token = (request.headers.get("x-session-token") or "").strip()
    if token:
        return token
    authorization = (request.headers.get("authorization") or "").strip()
    if authorization.lower().startswith("bearer "):
        return authorization[7:].strip()
    return None


def resolve_identity(
    request: Request, envelope: RawEnvelope, settings: Settings
) -> Identity | None:
    """Token decides identity; anonymous calls must present a UUID v4 anon_id."""
    token = extract_token(request)
    if token:
        try:
            return verify_session_token(token, settings.token_secret)
        except TokenError as exc:
            raise TrackError(
                401,
                "TRK_TOKEN_INVALID",
                "session token is not valid",
                {"reason": exc.reason},
            ) from exc

    if not looks_like_uuid_v4(envelope.anon_id):
        raise TrackError(
            422,
            "TRK_ANON_ID_INVALID",
            "anon_id must be a UUID v4 string",
            {"loc": ["body", "anon_id"]},
        )

    # Client supplied identity fields are ignored for anonymous calls too: every
    # event is passed through strip_identity_fields(), so a forged contact_id or
    # org_id never reaches the queue or the database.
    return None


def build_payload(
    batch_id: uuid.UUID,
    envelope: RawEnvelope,
    identity: Identity | None,
    anon_id: str | None,
    ip_hash: str,
    received_at: datetime,
    accepted: list[AcceptedEvent],
) -> dict[str, Any]:
    return {
        "batch_id": str(batch_id),
        "org_id": str(identity.org_id) if identity and identity.org_id else None,
        "site_id": str(identity.site_id) if identity and identity.site_id else None,
        "contact_id": str(identity.contact_id) if identity else None,
        "anon_id": anon_id,
        "ip_hash": ip_hash,
        "received_at": received_at.isoformat(),
        "sdk_version": envelope.sdk_version,
        "app_version": envelope.app_version,
        "device": envelope.device,
        "events": [
            {
                "index": event.event_index,
                "event": event.event_name,
                "ts": event.ts.isoformat(),
                "ts_corrected": event.ts_corrected,
                "props": event.props,
            }
            for event in accepted
        ],
    }


@router.post("/api/track/batch")
async def ingest_batch(request: Request) -> JSONResponse:
    settings = get_settings()

    raw_body = await read_logical_body(request, settings)

    if not raw_body:
        raise TrackError(400, "TRK_BODY_EMPTY", "request body is empty")
    try:
        body = json.loads(raw_body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise TrackError(400, "TRK_BODY_INVALID_JSON", "body is not valid JSON") from exc

    envelope = parse_envelope(body)

    if len(envelope.events) > settings.max_events:
        raise TrackError(
            413,
            "TRK_BATCH_TOO_LARGE",
            "too many events in one batch",
            {
                "limit": settings.max_events,
                "got": len(envelope.events),
                "unit": "events",
            },
        )

    identity = resolve_identity(request, envelope, settings)

    received_at = datetime.now(timezone.utc)
    ip_hash = hash_ip(client_ip(request), settings.ip_pepper)

    accepted: list[AcceptedEvent] = []
    rejected_details: list[dict[str, Any]] = []
    rejected_reasons: Counter[str] = Counter()

    for index, raw_event in enumerate(envelope.events):
        safe_event = strip_identity_fields(raw_event)
        event, reason = classify_event(
            safe_event,
            index,
            settings.allowed_events,
            received_at,
            settings.max_ts_skew_seconds,
        )
        if event is None:
            rejected_reasons[reason or "invalid_event"] += 1
            rejected_details.append({"index": index, "reason": reason or "invalid_event"})
        else:
            accepted.append(event)

    batch_id = uuid.uuid4()
    queued = False
    if accepted:
        anon_id = None
        if identity is None:
            anon_id = hash_anon_id(str(uuid.UUID(envelope.anon_id)), settings.ip_pepper)
        payload = build_payload(
            batch_id, envelope, identity, anon_id, ip_hash, received_at, accepted
        )
        try:
            enqueue_batch(get_redis(), settings, payload)
        except RedisError as exc:
            raise TrackError(
                503,
                "TRK_QUEUE_UNAVAILABLE",
                "event queue is temporarily unavailable, retry later",
            ) from exc
        queued = True

    return JSONResponse(
        status_code=202,
        content={
            "batch_id": str(batch_id),
            "accepted": len(accepted),
            "rejected": len(rejected_details),
            "rejected_reasons": dict(rejected_reasons),
            "rejected_details": rejected_details,
            "received_at": received_at.isoformat(),
            "queued": queued,
        },
    )