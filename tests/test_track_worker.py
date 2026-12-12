"""AC4: the Redis Stream queue and a real worker that COPYs batches into PostgreSQL 16.

The worker runs as a real subprocess (python -m app.workers.track_ingest) against
the configured Redis 7.2 and PostgreSQL 16, so the assertions cover the actual
XREADGROUP -> COPY -> XACK path instead of a mocked queue.
"""
from __future__ import annotations

import dataclasses
import json
import os
import subprocess
import sys
import threading
import uuid
from pathlib import Path

from sqlalchemy import text

from app.config import get_settings
from app.workers.track_ingest import TrackIngestWorker
from tests.support import (
    alerts,
    count_rows,
    envelope,
    fetch_ingest_log,
    fetch_rows,
    make_events,
    member_token,
    post_batch,
)

ROOT = Path(__file__).resolve().parents[1]


def _run_worker(*args: str, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONUNBUFFERED"] = "1"
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "app.workers.track_ingest", *args],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def _summary(proc: subprocess.CompletedProcess[str]) -> dict:
    for line in reversed(proc.stdout.strip().splitlines()):
        line = line.strip()
        if line.startswith("{") and '"worker"' in line:
            return json.loads(line)
    raise AssertionError(
        "worker printed no JSON summary\nstdout:\n" + proc.stdout + "\nstderr:\n" + proc.stderr
    )


def _pending(redis_client) -> int:
    settings = get_settings()
    summary = redis_client.xpending(settings.stream_key, settings.consumer_group)
    return int(summary["pending"]) if summary else 0


def test_runs_against_real_redis_7_and_postgres_16(pg_engine, redis_client):
    with pg_engine.connect() as connection:
        server_version = connection.execute(text("select current_setting('server_version')")).scalar_one()
        banner = connection.execute(text("select version()")).scalar_one()
        vector_available = connection.execute(
            text("select count(*) from pg_available_extensions where name = 'vector'")
        ).scalar_one()
    redis_version = redis_client.info("server")["redis_version"]

    assert server_version.startswith("16."), server_version
    assert "PostgreSQL 16" in banner, banner
    assert vector_available >= 1, "pgvector must be available in the test cluster"
    assert redis_version.startswith("7.2"), redis_version
    print(
        "[evidence] ac4_middleware postgres="
        + server_version
        + " pgvector_available="
        + str(vector_available)
        + " redis="
        + redis_version
    )


def test_batch_is_queued_then_copied_by_the_worker(make_client, redis_client, pg_engine):
    settings = get_settings()
    token = member_token()
    response = post_batch(make_client(), envelope(make_events(50)), token=token)
    assert response.status_code == 202, response.text
    batch_id = response.json()["batch_id"]

    # The request thread only appends to the Stream.
    assert int(redis_client.xlen(settings.stream_key)) == 1
    assert count_rows(pg_engine, batch_id) == 0

    proc = _run_worker("--drain", "--timeout", "20", "--consumer", "worker-e2e", "--json")
    assert proc.returncode == 0, proc.stderr
    summary = _summary(proc)
    assert summary["processed"] == 1
    assert summary["copied_rows"] == 50
    assert summary["pending"] == 0
    assert summary["consumer"] == "worker-e2e"
    assert summary["copy_sql"].startswith("COPY track_event")
    assert "COPY track_event" in proc.stdout
    assert "copy_batch" in proc.stdout

    rows = fetch_rows(pg_engine, batch_id)
    assert len(rows) == 50
    assert [row["event_index"] for row in rows] == list(range(50))
    assert [str(row["contact_id"]) for row in rows] == [str(rows[0]["contact_id"])] * 50
    assert all(row["ts_corrected"] is False for row in rows)
    assert all(row["received_at"] is not None for row in rows)
    assert all(len(row["ip_hash"]) == 32 for row in rows)

    ingest_log = fetch_ingest_log(pg_engine, batch_id)
    assert ingest_log["method"] == "copy"
    assert ingest_log["row_count"] == 50
    assert ingest_log["attempts"] == 1
    assert ingest_log["status"] == "ok"
    assert ingest_log["consumer"] == "worker-e2e"

    assert int(redis_client.xlen(settings.stream_key)) == 0
    assert _pending(redis_client) == 0
    print(
        "[evidence] ac4_copy_ingest queued_stream_len=1 rows_before_worker=0 rows_after_worker=50 "
        "method=copy attempts=1 pending_after=0 stream_after=0"
    )


def test_retry_after_commit_is_idempotent(make_client, redis_client, pg_engine):
    settings = get_settings()
    response = post_batch(make_client(), envelope(make_events(50)), token=member_token())
    assert response.status_code == 202
    batch_id = response.json()["batch_id"]

    # The fault fires once after the COPY has committed but before XACK, which is
    # exactly the crash window a retry has to survive.
    proc = _run_worker(
        "--drain",
        "--timeout",
        "20",
        "--consumer",
        "worker-retry",
        "--json",
        extra_env={"TRACK_FAULT_INJECT": "after_copy_once:" + batch_id},
    )
    assert proc.returncode == 0, proc.stderr
    summary = _summary(proc)
    assert summary["failed_attempts"] == 1
    assert summary["copied_rows"] == 100  # first attempt + successful retry
    assert summary["processed"] == 1
    assert summary["pending"] == 0

    assert count_rows(pg_engine, batch_id) == 50, "the retry must rewrite, never duplicate"
    ingest_log = fetch_ingest_log(pg_engine, batch_id)
    assert ingest_log["attempts"] == 2
    assert ingest_log["status"] == "ok"

    recorded_alerts = alerts(redis_client)
    failed_alerts = [item for item in recorded_alerts if item["kind"] == "track_copy_failed"]
    assert len(failed_alerts) == 1
    assert failed_alerts[0]["level"] == "warning"
    assert failed_alerts[0]["batch_id"] == batch_id

    assert int(redis_client.xlen(settings.stream_key)) == 0
    assert _pending(redis_client) == 0
    print(
        "[evidence] ac4_retry_idempotent failed_attempts=1 rows=50 attempts=2 alerts=1 "
        "pending_after=0 no_double_write=1"
    )


def test_two_workers_racing_on_one_message_write_one_batch(make_client, redis_client, pg_engine):
    response = post_batch(make_client(), envelope(make_events(50)), token=member_token())
    assert response.status_code == 202
    batch_id = response.json()["batch_id"]

    settings = get_settings()
    first = TrackIngestWorker(settings=settings, redis_client=redis_client, engine=pg_engine, consumer="worker-a")
    second = TrackIngestWorker(settings=settings, redis_client=redis_client, engine=pg_engine, consumer="worker-b")
    first.ensure_group()

    message_id, fields = redis_client.xrange(settings.stream_key)[0]
    outcomes: dict[str, bool] = {}

    def deliver(worker: TrackIngestWorker, key: str) -> None:
        outcomes[key] = worker.process_message(message_id, fields)

    threads = [
        threading.Thread(target=deliver, args=(first, "a")),
        threading.Thread(target=deliver, args=(second, "b")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not any(thread.is_alive() for thread in threads)
    assert outcomes == {"a": True, "b": True}
    assert count_rows(pg_engine, batch_id) == 50
    assert fetch_ingest_log(pg_engine, batch_id)["status"] == "ok"
    print(
        "[evidence] ac4_concurrent_workers workers=2 rows=50 duplicate_rows=0 lock=advisory_xact"
    )


def test_failed_batch_is_dead_lettered_and_alerts(redis_client, pg_engine):
    # A payload that can never be copied (an event without ts) fails before any
    # SQL runs, so the batch is retried and finally dead-lettered.
    settings = dataclasses.replace(get_settings(), max_attempts=1)
    batch_id = str(uuid.uuid4())
    broken = {
        "batch_id": batch_id,
        "org_id": None,
        "site_id": None,
        "contact_id": None,
        "anon_id": None,
        "ip_hash": "0" * 32,
        "received_at": "2026-01-01T00:00:00+00:00",
        "sdk_version": "2.4.0",
        "app_version": "1.9.3",
        "device": {"os": "android"},
        "events": [{"index": 0, "event": "page_view"}],
    }
    redis_client.xadd(settings.stream_key, {"payload": json.dumps(broken)})

    worker = TrackIngestWorker(
        settings=settings,
        redis_client=redis_client,
        engine=pg_engine,
        consumer="worker-dead-letter",
    )
    summary = worker.drain(timeout=10)
    assert summary["dead_lettered"] == 1
    assert summary["pending"] == 0

    dead_entries = redis_client.xrange(settings.dead_letter_stream)
    assert len(dead_entries) == 1
    assert dead_entries[0][1]["batch_id"] == batch_id

    critical = [item for item in alerts(redis_client) if item["level"] == "critical"]
    assert len(critical) == 1
    assert critical[0]["kind"] == "track_batch_dead_lettered"
    assert critical[0]["batch_id"] == batch_id

    assert int(redis_client.xlen(settings.stream_key)) == 0
    assert count_rows(pg_engine, batch_id) == 0
    print(
        "[evidence] ac4_dead_letter dead_lettered=1 dead_stream=1 critical_alerts=1 pending_after=0"
    )
