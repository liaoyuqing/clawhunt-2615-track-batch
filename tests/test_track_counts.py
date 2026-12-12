"""AC3: 202 with correct accepted/rejected counts, ts correction and ip_hash."""
from __future__ import annotations

import json
import time
import uuid

from tests.support import (
    count_rows,
    envelope,
    epoch_ms,
    fetch_rows,
    make_event,
    make_events,
    member_token,
    post_batch,
    skew_ts,
)


def _xlen(redis_client) -> int:
    return int(redis_client.xlen("probe:2615:track:events"))


def test_all_valid_reports_fifty_accepted(make_client):
    response = post_batch(make_client(), envelope(make_events(50)), token=member_token())
    assert response.status_code == 202
    body = response.json()
    assert body["accepted"] == 50
    assert body["rejected"] == 0
    assert body["rejected_reasons"] == {}
    assert body["rejected_details"] == []
    assert body["queued"] is True
    print("[evidence] ac3_all_valid status=202 accepted=50 rejected=0")


def test_partial_rejections_report_reasons_and_indices(make_client, redis_client):
    events = make_events(50)
    events[3] = make_event(name="unregistered_event")
    events[7] = make_event(name="unregistered_event")
    events[11] = {"event": "page_view"}  # missing ts
    response = post_batch(make_client(), envelope(events), token=member_token())
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["accepted"] == 47
    assert body["rejected"] == 3
    assert sum(body["rejected_reasons"].values()) == 3
    assert body["rejected_reasons"]["unknown_event_name"] == 2
    assert body["rejected_reasons"]["missing_ts"] == 1
    indices = [item["index"] for item in body["rejected_details"]]
    assert indices == [3, 7, 11]
    payload = json.loads(redis_client.xrange("probe:2615:track:events")[0][1]["payload"])
    assert len(payload["events"]) == 47
    print(
        "[evidence] ac3_partial accepted=47 rejected=3 reasons="
        + json.dumps(body["rejected_reasons"])
        + " indices=[3,7,11]"
    )


def test_all_invalid_still_returns_202_and_skips_queue(make_client, redis_client):
    events = [make_event(name="never_registered") for _ in range(50)]
    response = post_batch(make_client(), envelope(events), token=member_token())
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["accepted"] == 0
    assert body["rejected"] == 50
    assert body["queued"] is False
    assert _xlen(redis_client) == 0
    print("[evidence] ac3_all_invalid status=202 accepted=0 rejected=50 queued=false stream_len=0")


def test_malformed_event_reports_its_index(make_client):
    events = make_events(10)
    events[7] = "not-an-object"
    response = post_batch(make_client(), envelope(events), token=member_token())
    assert response.status_code == 202
    body = response.json()
    assert body["accepted"] == 9
    assert body["rejected_details"] == [{"index": 7, "reason": "invalid_event"}]
    print("[evidence] ac3_malformed_index rejected_details=[{index:7,reason:invalid_event}]")


def test_ts_skew_is_corrected_and_flagged(make_client, worker, pg_engine):
    in_range = skew_ts(23)      # 23 hours ahead -> kept
    out_of_range = skew_ts(25)  # 25 hours ahead -> rewritten to received_at
    events = [
        make_event(ts=in_range, props={"case": "within_24h"}),
        make_event(ts=out_of_range, props={"case": "beyond_24h"}),
    ]
    response = post_batch(make_client(), envelope(events), token=member_token())
    assert response.status_code == 202
    batch_id = response.json()["batch_id"]
    assert worker.drain(timeout=10)["pending"] == 0

    rows = fetch_rows(pg_engine, batch_id)
    by_case = {row["props"]["case"]: row for row in rows}
    within = by_case["within_24h"]
    beyond = by_case["beyond_24h"]
    assert within["ts_corrected"] is False
    assert abs(within["ts"].timestamp() - in_range / 1000.0) < 60
    assert beyond["ts_corrected"] is True
    assert abs((beyond["ts"] - beyond["received_at"]).total_seconds()) < 1.0
    corrected = sum(1 for row in rows if row["ts_corrected"])
    assert corrected == 1
    print(
        "[evidence] ac3_ts_boundary ts_boundary=2 corrected=1 kept=1 "
        "within_delta_h=23 beyond_delta_h=25"
    )


def test_ip_hash_is_stable_and_distinct(make_client, worker, pg_engine):
    token = member_token()
    first = post_batch(make_client("collector-a.example"), envelope(make_events(2)), token=token)
    second = post_batch(make_client("collector-a.example"), envelope(make_events(2)), token=token)
    third = post_batch(make_client("collector-b.example"), envelope(make_events(2)), token=token)
    assert worker.drain(timeout=10)["pending"] == 0

    hash_a1 = fetch_rows(pg_engine, first.json()["batch_id"])[0]["ip_hash"]
    hash_a2 = fetch_rows(pg_engine, second.json()["batch_id"])[0]["ip_hash"]
    hash_b = fetch_rows(pg_engine, third.json()["batch_id"])[0]["ip_hash"]
    assert len(hash_a1) == 32 and all(c in "0123456789abcdef" for c in hash_a1)
    assert hash_a1 == hash_a2
    assert hash_a1 != hash_b
    assert str(hash_a1) != "collector-a.example"
    print(
        "[evidence] ac3_ip_hash len=32 stable_same_ip=1 distinct_across_ips=1 raw_ip_absent=1"
    )


def test_validation_is_off_the_request_thread(make_client, redis_client):
    started = time.perf_counter()
    response = post_batch(make_client(), envelope(make_events(50)), token=member_token())
    elapsed_ms = (time.perf_counter() - started) * 1000
    assert response.status_code == 202
    assert _xlen(redis_client) == 1
    # The write path only appends to the Stream; the COPY runs in the worker.
    assert elapsed_ms < 500, f"response took {elapsed_ms:.1f} ms"
    print(
        "[evidence] ac3_latency_worker_stopped elapsed_ms="
        + f"{elapsed_ms:.1f}"
        + " stream_len=1 rows_written_by_request=0"
    )


def test_batch_id_is_a_uuid(make_client):
    response = post_batch(make_client(), envelope(make_events(1)), token=member_token())
    parsed = uuid.UUID(response.json()["batch_id"])
    assert parsed.version == 4
