"""AC2: identity comes from the signed token; client supplied identity is ignored."""
from __future__ import annotations

import json
import os
import time
import uuid

from tests.support import (
    envelope,
    fetch_rows,
    make_event,
    make_events,
    member_token,
    post_batch,
    stream_payloads,
    token_secret,
)


def test_forged_contact_id_is_ignored_and_token_wins(make_client, worker, pg_engine, redis_client):
    token_contact = uuid.uuid4()
    token_org = uuid.uuid4()
    token_site = uuid.uuid4()
    forged_contact = uuid.uuid4()
    forged_org = uuid.uuid4()
    forged_site = uuid.uuid4()
    token = member_token(token_contact, org_id=token_org, site_id=token_site)

    events = [
        make_event(
            contact_id=str(forged_contact),
            org_id=str(forged_org),
            site_id=str(forged_site),
            props={"page": "/forged"},
        )
        for _ in range(50)
    ]
    response = post_batch(make_client(), envelope(events), token=token)
    assert response.status_code == 202, response.text
    batch_id = response.json()["batch_id"]

    payload_copy = json.dumps(stream_payloads(redis_client), default=str)
    assert str(forged_contact) not in payload_copy
    assert str(forged_org) not in payload_copy
    assert str(forged_site) not in payload_copy

    assert worker.drain(timeout=10)["pending"] == 0
    rows = fetch_rows(pg_engine, batch_id)
    assert len(rows) == 50
    assert {row["contact_id"] for row in rows} == {token_contact}
    assert {row["org_id"] for row in rows} == {token_org}
    assert {row["site_id"] for row in rows} == {token_site}
    submitted = [row["props"] for row in rows]
    assert all("contact_id" not in props for props in submitted)
    print(
        "[evidence] ac2_forged_contact_id forged_ignored=1 payload_hits=0 rows=50 "
        "contact_id_from_token=1 org_from_token=1"
    )


def test_bad_signature_returns_401_and_enqueues_nothing(make_client, redis_client):
    token = member_token()
    tampered = token[:-4] + ("aaaa" if not token.endswith("aaaa") else "bbbb")
    response = post_batch(make_client(), envelope(make_events(5)), token=tampered)
    assert response.status_code == 401, response.text
    assert response.json()["error"]["code"] == "TRK_TOKEN_INVALID"
    assert response.json()["detail"]["reason"] == "bad_signature"
    assert redis_client.xlen("probe:2615:track:events") == 0
    print("[evidence] ac2_bad_signature status=401 reason=bad_signature stream_len=0")


def test_expired_token_returns_401_reason_expired(make_client):
    token = member_token(expires_in=60, issued_at=int(time.time()) - 7200)
    response = post_batch(make_client(), envelope(make_events(1)), token=token)
    assert response.status_code == 401
    assert response.json()["detail"]["reason"] == "expired"


def test_anonymous_uuid_v4_is_accepted_and_pseudonymised(make_client, worker, pg_engine, redis_client):
    from app.api.track.batch import hash_anon_id
    from app.config import get_settings

    anon_id = str(uuid.uuid4())
    response = post_batch(make_client(), envelope(make_events(3), anon_id=anon_id))
    assert response.status_code == 202, response.text
    batch_id = response.json()["batch_id"]
    assert worker.drain(timeout=10)["pending"] == 0
    rows = fetch_rows(pg_engine, batch_id)
    assert len(rows) == 3
    stored = {str(row["anon_id"]) for row in rows}
    # anon_id is a UUID column, so the 32 hex chars of the hash come back dashed
    expected = str(uuid.UUID(hash_anon_id(anon_id, get_settings().ip_pepper)))
    assert stored == {expected}
    parsed = uuid.UUID(expected)
    assert parsed.version == 4 and parsed.variant == uuid.RFC_4122
    assert anon_id not in json.dumps(stream_payloads(redis_client), default=str)
    assert {row["contact_id"] for row in rows} == {None}
    assert {row["org_id"] for row in rows} == {None}
    print("[evidence] ac2_anon_uuid_v4 status=202 rows=3 contact_id=null org_id=null anon_id_v4=1 variant_rfc4122=1 raw_anon_id_absent=1")


def test_anonymous_non_v4_anon_id_is_422(make_client, redis_client):
    uuid_v1 = str(uuid.uuid1())
    response = post_batch(make_client(), envelope(make_events(1), anon_id=uuid_v1))
    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "TRK_ANON_ID_INVALID"
    assert redis_client.xlen("probe:2615:track:events") == 0
    print("[evidence] ac2_anon_uuid_v1 status=422 code=TRK_ANON_ID_INVALID")


def test_anonymous_free_form_anon_id_is_422(make_client):
    response = post_batch(make_client(), envelope(make_events(1), anon_id="anonymous-device-1"))
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "TRK_ANON_ID_INVALID"


def test_anonymous_with_contact_id_is_ignored(make_client, worker, pg_engine, redis_client):
    forged = uuid.uuid4()
    anon_id = str(uuid.uuid4())
    response = post_batch(
        make_client(),
        envelope(make_events(2), anon_id=anon_id, contact_id=str(forged)),
    )
    assert response.status_code == 202, response.text
    batch_id = response.json()["batch_id"]
    assert worker.drain(timeout=10)["pending"] == 0
    rows = fetch_rows(pg_engine, batch_id)
    assert len(rows) == 2
    assert {row["contact_id"] for row in rows} == {None}
    assert str(forged) not in json.dumps(stream_payloads(redis_client), default=str)
    print("[evidence] ac2_anon_with_contact status=202 ignored=1 contact_id=null")


def test_missing_anon_id_is_422(make_client):
    response = post_batch(make_client(), envelope(make_events(1)))
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "TRK_ANON_ID_INVALID"


def test_token_secret_is_read_from_environment():
    import app.services.track_identity as identity

    claims = identity.verify_session_token(member_token(), token_secret())
    assert claims.contact_id is not None