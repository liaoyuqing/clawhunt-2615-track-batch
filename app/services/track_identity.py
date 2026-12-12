"""Session token verification (the S3-MINI issuer is stubbed here).

The real issuer is the member mini program login ticket; this order only
verifies the signature, so the issuer is a stub. Token wire format:
v1.<base64url(payload_json)>.<base64url(hmac_sha256)>.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
import uuid
from dataclasses import dataclass
from typing import Any


class TokenError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Identity:
    contact_id: uuid.UUID
    org_id: uuid.UUID | None
    site_id: uuid.UUID | None


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64url_decode(value: str) -> bytes:
    padding = "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(value + padding)


def _sign(secret: str, signing_input: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256).digest()
    return _b64url_encode(digest)


def sign_session_token(
    secret: str,
    contact_id: uuid.UUID | str,
    org_id: uuid.UUID | str | None = None,
    site_id: uuid.UUID | str | None = None,
    expires_in: int = 3600,
    issued_at: int | None = None,
) -> str:
    """Stub issuer used by tests and local runs; the platform issues the real one."""
    now = int(time.time()) if issued_at is None else issued_at
    payload = {
        "sub": str(contact_id),
        "org_id": str(org_id) if org_id else None,
        "site_id": str(site_id) if site_id else None,
        "iat": now,
        "exp": now + expires_in,
    }
    payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    return f"v1.{payload_b64}.{_sign(secret, 'v1.' + payload_b64)}"


def _as_uuid(value: Any, field: str) -> uuid.UUID:
    try:
        return uuid.UUID(str(value))
    except (ValueError, TypeError) as exc:
        raise TokenError(f"invalid_{field}") from exc


def verify_session_token(token: str, secret: str, now: int | None = None) -> Identity:
    if not isinstance(token, str) or token.count(".") != 2:
        raise TokenError("malformed")
    version, payload_b64, signature = token.split(".")
    if version != "v1":
        raise TokenError("unsupported_version")
    try:
        expected = _sign(secret, "v1." + payload_b64)
    except (UnicodeDecodeError, ValueError) as exc:
        raise TokenError("malformed") from exc
    if not hmac.compare_digest(expected, signature):
        raise TokenError("bad_signature")
    try:
        payload = json.loads(_b64url_decode(payload_b64))
    except (ValueError, json.JSONDecodeError) as exc:
        raise TokenError("malformed") from exc
    if not isinstance(payload, dict):
        raise TokenError("malformed")
    current = int(time.time()) if now is None else now
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)):
        raise TokenError("malformed")
    if int(exp) <= current:
        raise TokenError("expired")
    contact_id = _as_uuid(payload.get("sub"), "contact_id")
    org_id = payload.get("org_id")
    site_id = payload.get("site_id")
    return Identity(
        contact_id=contact_id,
        org_id=_as_uuid(org_id, "org_id") if org_id else None,
        site_id=_as_uuid(site_id, "site_id") if site_id else None,
    )
