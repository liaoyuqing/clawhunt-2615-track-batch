"""Redis Stream consumer that writes each batch to track_event with one COPY.

Design notes
------------
* One stream message is one batch. The worker copies all accepted events of a
  batch with a single COPY, inside one transaction.
* Idempotency: the transaction takes a per-batch advisory lock and deletes any
  rows of the same batch_id before copying. A retry after a crash between
  commit and XACK therefore rewrites the batch instead of duplicating it, and
  two workers racing on the same message serialise on the advisory lock.
* Failure handling: the message stays pending (no XACK) so it is retried; every
  failed attempt appends an alert. After TRACK_MAX_ATTEMPTS the batch is moved
  to the dead-letter stream, acknowledged and a critical alert is emitted.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime
from typing import Any, Callable

import redis as redis_lib
from sqlalchemy import text

from ..config import Settings, get_settings
from ..db import make_engine
from ..logging_utils import log_event
from ..services.track_queue import emit_alert, pending_count

COPY_COLUMNS = (
    "id, org_id, site_id, contact_id, anon_id, batch_id, event_index, event_name, "
    "ts, ts_corrected, received_at, ip_hash, sdk_version, app_version, device, props"
)
COPY_SQL = f"COPY track_event ({COPY_COLUMNS}) FROM STDIN"

INGEST_LOG_SQL = text(
    """
    INSERT INTO track_ingest_log (batch_id, method, row_count, attempts, consumer,
                                  duration_ms, status, last_error)
    VALUES (:batch_id, :method, :row_count, :attempts, :consumer,
            :duration_ms, :status, :last_error)
    ON CONFLICT (batch_id) DO UPDATE SET
        method = excluded.method,
        row_count = excluded.row_count,
        attempts = excluded.attempts,
        consumer = excluded.consumer,
        duration_ms = excluded.duration_ms,
        status = excluded.status,
        last_error = excluded.last_error
    """
)

ADVISORY_LOCK_SQL = text("SELECT pg_advisory_xact_lock(hashtext(:key)::bigint)")
DELETE_BATCH_SQL = text("DELETE FROM track_event WHERE batch_id = :batch_id")


def _json_or_none(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def _bool_literal(value: bool) -> str:
    return "t" if value else "f"


class TrackIngestWorker:
    """Consumes the tracking stream and copies batches into track_event."""

    def __init__(
        self,
        settings: Settings | None = None,
        redis_client: redis_lib.Redis | None = None,
        engine=None,
        consumer: str | None = None,
        failure_hook: Callable[[str, int], None] | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.redis = redis_client or redis_lib.Redis.from_url(
            self.settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=15,
        )
        self.engine = engine or make_engine(self.settings.database_url)
        self.consumer = consumer or f"track-worker-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.failure_hook = failure_hook
        self.stats: dict[str, int] = {
            "processed": 0,
            "copied_rows": 0,
            "failed_attempts": 0,
            "copy_calls": 0,
            "dead_lettered": 0,
        }
        self._fault = os.environ.get("TRACK_FAULT_INJECT", "").strip()
        self._fault_consumed = False

    # ------------------------------------------------------------------ group
    def ensure_group(self) -> None:
        try:
            self.redis.xgroup_create(
                self.settings.stream_key,
                self.settings.consumer_group,
                id="0",
                mkstream=True,
            )
            log_event(
                "consumer_group_created",
                stream=self.settings.stream_key,
                group=self.settings.consumer_group,
            )
        except redis_lib.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    # --------------------------------------------------------------- reading
    def run_once(self, block_ms: int = 200, count: int = 20) -> int:
        self.ensure_group()
        response = self.redis.xreadgroup(
            self.settings.consumer_group,
            self.consumer,
            {self.settings.stream_key: ">"},
            count=count,
            block=block_ms,
        )
        processed = 0
        for _stream, entries in response or []:
            for message_id, fields in entries:
                if self.process_message(message_id, fields):
                    processed += 1
        return processed

    def recover_pending(self, min_idle_ms: int = 0, count: int = 20) -> int:
        """Claim messages left pending by a crashed worker and process them."""
        self.ensure_group()
        try:
            response = self.redis.xautoclaim(
                self.settings.stream_key,
                self.settings.consumer_group,
                self.consumer,
                min_idle_time=min_idle_ms,
                start_id="0-0",
                count=count,
            )
        except redis_lib.ResponseError:
            return 0
        entries = response[1] if isinstance(response, (list, tuple)) and len(response) > 1 else []
        processed = 0
        for message_id, fields in entries:
            if fields and self.process_message(message_id, fields):
                processed += 1
        return processed

    def pending(self) -> int:
        return pending_count(self.redis, self.settings)

    def drain(self, timeout: float = 15.0) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.ensure_group()
            processed = self.run_once(block_ms=100, count=20)
            if self.pending():
                self.recover_pending(min_idle_ms=0)
            if processed == 0 and self.pending() == 0:
                break
        summary = dict(self.stats)
        summary["pending"] = self.pending()
        summary["stream_len"] = int(self.redis.xlen(self.settings.stream_key))
        return summary

    # ------------------------------------------------------------ processing
    def process_message(self, message_id: str, fields: dict[str, Any]) -> bool:
        retry_key = f"{self.settings.retry_key_prefix}{message_id}"
        attempt = int(self.redis.hincrby(retry_key, "attempts", 1))
        payload: dict[str, Any] = {}
        try:
            payload = json.loads(fields["payload"])
            self._copy_batch(payload, attempt)
        except Exception as exc:  # noqa: BLE001 - one bad batch must not stop the worker
            self.stats["failed_attempts"] += 1
            error = f"{type(exc).__name__}: {exc}"[:300]
            batch_id = str(payload.get("batch_id") or "")
            emit_alert(
                self.redis,
                self.settings,
                {
                    "kind": "track_copy_failed",
                    "level": "warning",
                    "batch_id": batch_id,
                    "message_id": message_id,
                    "attempt": attempt,
                    "consumer": self.consumer,
                    "error": error,
                },
            )
            log_event(
                "copy_failed",
                level="warning",
                batch_id=batch_id,
                message_id=message_id,
                attempt=attempt,
                error=error,
            )
            if attempt >= self.settings.max_attempts:
                self._dead_letter(message_id, fields, batch_id, error, attempt)
            return False

        self.redis.xack(self.settings.stream_key, self.settings.consumer_group, message_id)
        self.redis.xdel(self.settings.stream_key, message_id)
        self.redis.hdel(retry_key, "attempts")
        self.stats["processed"] += 1
        log_event(
            "batch_ingested",
            batch_id=str(payload.get("batch_id")),
            rows=len(payload.get("events") or []),
            attempts=attempt,
            message_id=message_id,
        )
        return True

    def _dead_letter(
        self,
        message_id: str,
        fields: dict[str, Any],
        batch_id: str,
        error: str,
        attempt: int,
    ) -> None:
        self.stats["dead_lettered"] += 1
        try:
            self.redis.xadd(
                self.settings.dead_letter_stream,
                {
                    "payload": str(fields.get("payload", "")),
                    "message_id": message_id,
                    "batch_id": batch_id,
                    "error": error,
                    "attempts": str(attempt),
                    "failed_at": datetime.utcnow().isoformat() + "Z",
                },
            )
        except Exception:
            pass
        emit_alert(
            self.redis,
            self.settings,
            {
                "kind": "track_batch_dead_lettered",
                "level": "critical",
                "batch_id": batch_id,
                "message_id": message_id,
                "attempt": attempt,
                "error": error,
                "consumer": self.consumer,
            },
        )
        log_event(
            "batch_dead_lettered",
            level="error",
            batch_id=batch_id,
            message_id=message_id,
            attempts=attempt,
        )
        self.redis.xack(self.settings.stream_key, self.settings.consumer_group, message_id)
        self.redis.xdel(self.settings.stream_key, message_id)

    def _maybe_inject_fault(self, batch_id: str, attempt: int) -> None:
        """Test-only fault injection: fail once after the COPY has committed.

        Enabled with TRACK_FAULT_INJECT=after_copy_once:<batch_id>; used by the
        retry/idempotency test to simulate a crash between commit and XACK.
        """
        if not self._fault or self._fault_consumed:
            return
        mode, _, target = self._fault.partition(":")
        if mode != "after_copy_once" or target != batch_id:
            return
        self._fault_consumed = True
        raise RuntimeError("injected failure after COPY commit (test fault injection)")

    def _copy_batch(self, payload: dict[str, Any], attempt: int) -> int:
        batch_id = str(payload["batch_id"])
        events = payload.get("events") or []
        received_at = payload.get("received_at") or datetime.utcnow().isoformat() + "Z"
        rows: list[tuple[Any, ...]] = []
        for event in events:
            rows.append(
                (
                    str(uuid.uuid4()),
                    payload.get("org_id"),
                    payload.get("site_id"),
                    payload.get("contact_id"),
                    payload.get("anon_id"),
                    batch_id,
                    int(event["index"]),
                    event["event"],
                    event["ts"],
                    _bool_literal(bool(event.get("ts_corrected"))),
                    received_at,
                    payload.get("ip_hash"),
                    payload.get("sdk_version"),
                    payload.get("app_version"),
                    _json_or_none(payload.get("device")) or "{}",
                    _json_or_none(event.get("props")) or "{}",
                )
            )

        started = time.monotonic()
        with self.engine.begin() as connection:
            connection.execute(ADVISORY_LOCK_SQL, {"key": f"track_event:{batch_id}"})
            connection.execute(DELETE_BATCH_SQL, {"batch_id": batch_id})
            dbapi_connection = connection.connection.driver_connection
            with dbapi_connection.cursor() as cursor:
                with cursor.copy(COPY_SQL) as copy:
                    for row in rows:
                        copy.write_row(row)
            self.stats["copy_calls"] += 1
            duration_ms = int((time.monotonic() - started) * 1000)
            connection.execute(
                INGEST_LOG_SQL,
                {
                    "batch_id": batch_id,
                    "method": "copy",
                    "row_count": len(rows),
                    "attempts": attempt,
                    "consumer": self.consumer,
                    "duration_ms": duration_ms,
                    "status": "ok",
                    "last_error": None,
                },
            )

        self.stats["copied_rows"] += len(rows)
        log_event(
            "copy_batch",
            batch_id=batch_id,
            rows=len(rows),
            attempts=attempt,
            duration_ms=duration_ms,
            sql=COPY_SQL,
            transaction="advisory_lock + delete_batch + copy",
        )
        if self.failure_hook is not None:
            self.failure_hook(batch_id, attempt)
        self._maybe_inject_fault(batch_id, attempt)
        return len(rows)


# ------------------------------------------------------------------- command
def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="track-ingest-worker",
        description="Copy accepted tracking batches from the Redis Stream into track_event.",
    )
    parser.add_argument("--once", action="store_true", help="process one read pass and exit")
    parser.add_argument("--drain", action="store_true", help="consume until the stream and pending list are empty")
    parser.add_argument("--run", action="store_true", help="run forever")
    parser.add_argument("--timeout", type=float, default=15.0, help="drain timeout in seconds")
    parser.add_argument("--block-ms", type=int, default=1000, help="blocking read timeout for --run")
    parser.add_argument("--count", type=int, default=20, help="max messages per read")
    parser.add_argument("--consumer", default=None, help="consumer name shown in XPENDING / XINFO")
    parser.add_argument("--recover-pending", action="store_true", help="claim stale pending messages before reading")
    parser.add_argument("--json", action="store_true", help="print the final summary as JSON")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = get_settings()
    worker = TrackIngestWorker(settings=settings, consumer=args.consumer)
    exit_code = 0

    if args.recover_pending:
        worker.recover_pending(min_idle_ms=0, count=args.count)

    if args.drain:
        summary = worker.drain(timeout=args.timeout)
    elif args.once:
        worker.ensure_group()
        processed = worker.run_once(block_ms=200, count=args.count)
        summary = dict(worker.stats)
        summary.update(processed=processed, pending=worker.pending(), stream_len=int(worker.redis.xlen(settings.stream_key)))
    else:
        worker.ensure_group()
        log_event("worker_started", consumer=worker.consumer, stream=settings.stream_key, group=settings.consumer_group)
        try:
            while True:
                worker.run_once(block_ms=args.block_ms, count=args.count)
                if worker.pending():
                    worker.recover_pending(min_idle_ms=0, count=args.count)
        except KeyboardInterrupt:
            log_event("worker_stopped", consumer=worker.consumer)
        summary = dict(worker.stats)
        summary["pending"] = worker.pending()

    payload = {
        "worker": "track_ingest",
        "consumer": worker.consumer,
        "stream": settings.stream_key,
        "group": settings.consumer_group,
        "copy_sql": COPY_SQL,
        **summary,
    }
    print(json.dumps(payload, separators=(",", ":"), default=str), flush=True)
    if summary.get("pending"):
        exit_code = 3
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
