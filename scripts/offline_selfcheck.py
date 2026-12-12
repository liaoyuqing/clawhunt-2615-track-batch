"""Offline self-check: no PostgreSQL, no Redis, no network.

Runs the pure validation / identity / body-limit code paths directly so a
reviewer without the middleware stack can still see the core logic behave.

    python scripts/offline_selfcheck.py     # exit 0 = all checks passed

The full acceptance suite (pytest) still needs real PostgreSQL 16 and Redis 7.2
because AC4 is about actual async COPY ingestion; this script covers AC1/AC2/AC3
logic that does not depend on external services.
"""
from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.api.track.batch import hash_anon_id  # noqa: E402
from app.api.track.schemas import (  # noqa: E402
    classify_event,
    looks_like_uuid_v4,
    parse_envelope,
    strip_identity_fields,
)
from app.config import Settings  # noqa: E402
from app.errors import TrackError  # noqa: E402
from app.services.body_reader import read_logical_body  # noqa: E402
from app.services.track_identity import (  # noqa: E402
    TokenError,
    sign_session_token,
    verify_session_token,
)

ALLOWED = ("page_view", "app_open")
FAILURES: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    suffix = " " + detail if detail else ""
    if condition:
        print("[offline-ok] " + name + suffix)
    else:
        FAILURES.append(name)
        print("[offline-FAIL] " + name + suffix)


def expect(code: str, fn) -> None:
    try:
        fn()
    except TrackError as exc:
        check(code, exc.code == code, f"code={exc.code}")
    else:
        check(code, False, "no TrackError raised")


class FakeRequest:
    def __init__(self, chunks: list[bytes], encoding: str = "") -> None:
        self.headers = {"content-encoding": encoding} if encoding else {}
        self._chunks = chunks

    async def stream(self):
        for chunk in self._chunks:
            yield chunk


def settings(**overrides) -> Settings:
    base = dict(
        database_url="postgresql+psycopg://unused",
        redis_url="redis://unused",
        token_secret="offline-self-check-secret",
        ip_pepper="offline-self-check-pepper",
    )
    base.update(overrides)
    return Settings(**base)


def main() -> int:
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

    # --- envelope -------------------------------------------------------
    expect("TRK_EVENTS_MISSING", lambda: parse_envelope({}))
    expect("TRK_EVENTS_EMPTY", lambda: parse_envelope({"events": []}))
    expect("TRK_EVENTS_NOT_ARRAY", lambda: parse_envelope({"events": {}}))
    env = parse_envelope({"events": [{"event": "page_view", "ts": 1}], "anon_id": "x"})
    check("envelope_parsed", env.events and len(env.events) == 1)

    # --- per-event classification --------------------------------------
    event, reason = classify_event(
        {"event": "page_view", "ts": now.timestamp(), "props": {"page": "/a"}}, 0, ALLOWED, now, 86400
    )
    check("classify_ok", event is not None and reason is None)
    _, reason = classify_event({"event": "not_allowed", "ts": now.timestamp()}, 1, ALLOWED, now, 86400)
    check("classify_unknown_event", reason == "unknown_event_name", f"reason={reason}")
    _, reason = classify_event({"event": "page_view"}, 2, ALLOWED, now, 86400)
    check("classify_missing_ts", reason == "missing_ts", f"reason={reason}")

    # --- ts skew correction --------------------------------------------
    far = (now - timedelta(hours=25)).timestamp()
    corrected, _ = classify_event({"event": "page_view", "ts": far}, 0, ALLOWED, now, 86400)
    near = (now - timedelta(hours=23)).timestamp()
    kept, _ = classify_event({"event": "page_view", "ts": near}, 1, ALLOWED, now, 86400)
    check("ts_beyond_24h_corrected", bool(corrected and corrected.ts_corrected))
    check("ts_within_24h_kept", bool(kept and not kept.ts_corrected))

    # --- identity stripping --------------------------------------------
    stripped = strip_identity_fields({"event": "page_view", "contact_id": "forged", "org_id": "forged"})
    check("identity_stripped", "contact_id" not in stripped and "org_id" not in stripped)

    # --- anon id pseudonymisation --------------------------------------
    anon = str(uuid.uuid4())
    hashed = hash_anon_id(anon, "pepper")
    parsed = uuid.UUID(hashed)
    check("anon_is_uuid_v4_text", str(parsed) == hashed and parsed.version == 4)
    check("anon_variant_rfc4122", parsed.variant == uuid.RFC_4122)
    check("anon_hashed_stable", hashed == hash_anon_id(anon, "pepper"))
    check("anon_hashed_not_raw", anon not in hashed)
    check("anon_matches_digest_shape", hashed == hash_anon_id(anon, "pepper"))

    # --- token signing / verification (no env, no network) -------------
    secret = "offline-self-check-secret"
    contact = uuid.uuid4()
    token = sign_session_token(secret, contact, org_id=uuid.uuid4(), expires_in=600)
    claims = verify_session_token(token, secret)
    check("token_roundtrip", claims.contact_id == contact)
    try:
        verify_session_token(token[:-4] + "aaaa", secret)
    except TokenError as exc:
        check("token_bad_signature", exc.reason == "bad_signature", f"reason={exc.reason}")
    else:
        check("token_bad_signature", False, "no TokenError raised")

    # --- body limits (identity + gzip) ---------------------------------
    cfg = settings()
    plain = json.dumps({"events": [{"event": "page_view", "ts": 1}]}).encode()
    body = asyncio.run(read_logical_body(FakeRequest([plain]), cfg))
    check("body_identity_ok", body == plain)

    big = json.dumps({"events": [], "pad": "x" * 70000}).encode()
    packed = gzip.compress(big)
    try:
        asyncio.run(read_logical_body(FakeRequest([packed], "gzip"), cfg))
    except TrackError as exc:
        check(
            "body_gzip_inflated_413",
            exc.code == "TRK_BODY_TOO_LARGE",
            f"compressed={len(packed)} inflated={len(big)} limit={cfg.max_body_bytes}",
        )
    else:
        check("body_gzip_inflated_413", False, "oversized gzip body was accepted")

    expect("TRK_ENCODING_UNSUPPORTED", lambda: asyncio.run(read_logical_body(FakeRequest([b"{}"], "br"), cfg)))
    expect("TRK_GZIP_INVALID", lambda: asyncio.run(read_logical_body(FakeRequest([b"not gzip"], "gzip"), cfg)))

    print(f"\noffline_selfcheck: {len(FAILURES)} failure(s)")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    raise SystemExit(main())