"""AC1: 51 events or a body above 64 KB is rejected with 413 before enqueueing."""
from __future__ import annotations

import json

from tests.support import (
    body_of_exact_size,
    encode,
    envelope,
    make_events,
    member_token,
    post_batch,
    stream_payloads,
)


def _xlen(redis_client) -> int:
    from app.config import get_settings

    return int(redis_client.xlen(get_settings().stream_key))


def test_fifty_events_returns_202(make_client, redis_client):
    client = make_client()
    response = post_batch(client, envelope(make_events(50)), token=member_token())
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["accepted"] == 50
    assert _xlen(redis_client) == 1
    print("[evidence] ac1_fifty_events status=202 accepted=50 stream_len=1")


def test_fifty_one_events_returns_413_and_skips_queue(make_client, redis_client):
    client = make_client()
    response = post_batch(client, envelope(make_events(51)), token=member_token())
    assert response.status_code == 413, response.text
    body = response.json()
    assert body["error"]["code"] == "TRK_BATCH_TOO_LARGE"
    assert body["detail"]["limit"] == 50
    assert body["detail"]["got"] == 51
    assert body["detail"]["unit"] == "events"
    assert _xlen(redis_client) == 0
    print(
        "[evidence] ac1_51_events status=413 code=TRK_BATCH_TOO_LARGE limit=50 got=51 stream_len=0"
    )


def test_body_of_65536_bytes_is_accepted(make_client, redis_client):
    client = make_client()
    body = body_of_exact_size(65536, 50)
    raw, headers = encode(body)
    assert len(raw) == 65536
    headers["x-session-token"] = member_token()
    response = client.post("/api/track/batch", content=raw, headers=headers)
    assert response.status_code == 202, response.text
    assert response.json()["accepted"] == 50
    assert _xlen(redis_client) == 1
    print("[evidence] ac1_body_exact_65536 status=202 bytes=65536 accepted=50")


def test_body_of_65537_bytes_returns_413(make_client, redis_client):
    client = make_client()
    raw, headers = encode(body_of_exact_size(65537, 50))
    assert len(raw) == 65537
    headers["x-session-token"] = member_token()
    response = client.post("/api/track/batch", content=raw, headers=headers)
    assert response.status_code == 413, response.text
    body = response.json()
    assert body["error"]["code"] == "TRK_BODY_TOO_LARGE"
    assert body["detail"]["limit"] == 65536
    assert _xlen(redis_client) == 0
    print("[evidence] ac1_body_65537 status=413 code=TRK_BODY_TOO_LARGE limit=65536 stream_len=0")


def test_gzip_ceiling_applies_to_inflated_size(make_client, redis_client):
    client = make_client()
    payload = body_of_exact_size(70000, 50)
    raw, headers = encode(payload, use_gzip=True)
    assert len(raw) < 65536, "compressed body must be small enough to pass the compressed read cap"
    headers["x-session-token"] = member_token()
    response = client.post("/api/track/batch", content=raw, headers=headers)
    assert response.status_code == 413, response.text
    body = response.json()
    assert body["error"]["code"] == "TRK_BODY_TOO_LARGE"
    assert body["detail"]["limit"] == 65536
    assert body["detail"]["content_encoding"] == "gzip"
    assert _xlen(redis_client) == 0
    print(
        "[evidence] ac1_gzip_inflated status=413 compressed_bytes="
        + str(len(raw))
        + " inflated_bytes=70000 limit=65536 stream_len=0"
    )


def test_gzip_body_under_ceiling_is_accepted(make_client, redis_client):
    client = make_client()
    response = post_batch(
        client, envelope(make_events(40)), token=member_token(), use_gzip=True
    )
    assert response.status_code == 202, response.text
    assert response.json()["accepted"] == 40
    payloads = stream_payloads(redis_client)
    assert len(payloads) == 1
    assert len(payloads[0]["events"]) == 40
    print("[evidence] ac1_gzip_ok status=202 accepted=40 stream_len=1")


def test_empty_events_is_422(make_client, redis_client):
    client = make_client()
    response = post_batch(client, envelope([]), token=member_token())
    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "TRK_EVENTS_EMPTY"
    assert _xlen(redis_client) == 0
    print("[evidence] ac1_empty_events status=422 code=TRK_EVENTS_EMPTY")


def test_events_must_be_a_list(make_client):
    client = make_client()
    response = post_batch(client, envelope({"not": "a list"}), token=member_token())
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "TRK_EVENTS_NOT_ARRAY"


def test_invalid_json_is_400(make_client):
    client = make_client()
    response = client.post(
        "/api/track/batch",
        content=b"{not json",
        headers={"content-type": "application/json", "x-session-token": member_token()},
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "TRK_BODY_INVALID_JSON"


def test_unsupported_content_encoding_is_415(make_client):
    client = make_client()
    response = client.post(
        "/api/track/batch",
        content=json.dumps(envelope(make_events(1))).encode(),
        headers={
            "content-type": "application/json",
            "content-encoding": "deflate",
            "x-session-token": member_token(),
        },
    )
    assert response.status_code == 415
    assert response.json()["error"]["code"] == "TRK_ENCODING_UNSUPPORTED"
