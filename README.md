# Track batch ingest service

A small, self-contained FastAPI service that accepts a client SDK event batch,
validates it, answers `202 Accepted` with per-batch counters, and hands the batch
to a Redis Stream. A separate worker copies the batch into PostgreSQL with one
`COPY` per batch, retries failures and raises alerts.

Scope of this repository: `POST /api/track/batch`, the Redis Stream queue, the
ingest worker, the `track_event` / `track_ingest_log` schema and the test suite.

## Request and response

```
POST /api/track/batch
Content-Type: application/json
Content-Encoding: gzip        (optional)
X-Session-Token: <token>      (member call)   or   Authorization: Bearer <token>

{
  "sdk_version": "2.4.0",
  "app_version": "1.9.3",
  "device": {"os": "android", "model": "..."},
  "anon_id": "<uuid v4>",           // anonymous calls only
  "events": [
    {"event": "page_view", "ts": 1765500000000, "props": {"page": "/members"}}
  ]
}
```

`ts` accepts epoch milliseconds, epoch seconds or an ISO-8601 string.

```
202 Accepted
{
  "batch_id": "<uuid v4>",
  "accepted": 47,
  "rejected": 3,
  "rejected_reasons": {"unknown_event_name": 2, "missing_ts": 1},
  "rejected_details": [{"index": 3, "reason": "unknown_event_name"}],
  "received_at": "2026-01-01T00:00:00+00:00",
  "queued": true
}
```

An empty `events` array, a non-array `events` value and an unparsable body never
reach the queue: they answer `422`, `422` and `400` respectively. `queued` is
`false` when every event of the batch was rejected.

### Limits

| Limit | Value | Response when exceeded |
| --- | --- | --- |
| events per batch | 50 | `413 TRK_BATCH_TOO_LARGE` (`detail.limit = 50`) |
| body size, after gzip inflation | 65536 bytes | `413 TRK_BODY_TOO_LARGE` |
| compressed body | 65536 bytes | `413 TRK_BODY_TOO_LARGE` |
| inflated body (zip-bomb guard) | 1048576 bytes | `413 TRK_BODY_TOO_LARGE` |

The size ceiling is applied to the inflated payload, so a compressed body that
expands past 64 KB is rejected even though its compressed form is small.
`Content-Encoding` other than `gzip` answers `415 TRK_ENCODING_UNSUPPORTED`; a
broken gzip stream answers `400 TRK_GZIP_INVALID`.

### Identity

* Member call: the signed session token is the only identity source. `contact_id`,
  `org_id` and `site_id` are taken from the token claims and are stripped from
  every event before validation, so a client supplied `contact_id` is ignored.
  Invalid signature answers `401 TRK_TOKEN_INVALID` with `detail.reason`
  (`bad_signature`, `expired`, `malformed`, ...).
* Anonymous call: `anon_id` is required and must be a UUID v4 (`422`
  `TRK_ANON_ID_INVALID` otherwise). Any identity field the client sends
  (`contact_id`, `org_id`, `site_id`) is ignored and stripped before
  validation, exactly as in the member path, so an anonymous batch is still
  accepted with `202` and its rows carry `contact_id = null`.

The token verifier here is a stub with the production shape: HMAC-SHA256 over a
base64url payload, versioned as `v1.<payload>.<signature>`. Replacing
`app/services/track_identity.py:verify_session_token` with the real session
service keeps the rest of the pipeline unchanged.

### Server side fields

* `received_at` is the server timestamp of the request.
* `ip_hash` is `sha256(client_ip + "|" + pepper)[:32]`; the raw address is never
  stored and never logged.
* `anon_id` is pseudonymised before it leaves the request (`hash_anon_id`): the
  first 16 bytes of `sha256(anon_id + "|" + pepper)` are stored with the RFC 4122
  version and variant bits set, so the value is a well formed version 4 UUID and
  the raw client identifier is never queued, stored or logged. The pepper is
  stable per deployment, so the same anonymous client still groups to the same
  bucket.
* An event whose `ts` differs from `received_at` by more than 24 hours is stored
  with `ts = received_at` and `ts_corrected = true`; smaller skew is kept as sent.

## Pipeline

```
client -> POST /api/track/batch
          validate (size, envelope, identity, per-event rules)
          -> 202 counters
          -> XADD <stream> {payload: batch json}

worker -> XREADGROUP <group> <consumer>
          BEGIN; pg_advisory_xact_lock(batch); DELETE batch rows; COPY rows; log; COMMIT
          -> XACK + XDEL
          on failure: leave pending, RPUSH alert, retry; after N attempts -> dead letter + critical alert
```

The request path never touches PostgreSQL; only the worker writes rows. That is
what keeps the response in the low hundreds of milliseconds even when the
database is busy.

## Configuration

All values come from the environment; no credential or host is stored in the tree.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `TRACK_DATABASE_URL` | yes | - | SQLAlchemy URL of the PostgreSQL 16 database (pgvector image) |
| `TRACK_REDIS_URL` | yes | - | Redis 7.2 URL, database selected in the path |
| `TRACK_TOKEN_SECRET` | yes | - | HMAC secret used by the stub token verifier; rotate via the secret store and restart, old tokens then fail signature checks |
| `TRACK_IP_PEPPER` | yes | - | Pepper for `ip_hash` |
| `TRACK_STREAM` | no | `track:events` | Stream key |
| `TRACK_CONSUMER_GROUP` | no | `track_ingest` | Consumer group |
| `TRACK_ALERT_LIST` | no | `track:alerts` | List receiving alert records |
| `TRACK_DEAD_LETTER_STREAM` | no | `track:events:dead` | Stream receiving abandoned batches |
| `TRACK_RETRY_KEY_PREFIX` | no | `track:retry:` | Per-message attempt counter prefix |
| `TRACK_MAX_EVENTS` | no | `50` | Events per batch |
| `TRACK_MAX_BODY_BYTES` | no | `65536` | Inflated body ceiling |
| `TRACK_MAX_INFLATED_BYTES` | no | `1048576` | Absolute inflation ceiling |
| `TRACK_MAX_TS_SKEW_SECONDS` | no | `86400` | Skew above which `ts` is corrected |
| `TRACK_MAX_ATTEMPTS` | no | `3` | Failed attempts before dead lettering |
| `TRACK_ALLOWED_EVENTS` | no | built-in list | Comma separated event name allowlist |

Example for a local run (values are placeholders; export them in your shell):

```
export TRACK_DATABASE_URL="postgresql+psycopg://<user>:<password>@<host>:<port>/<db>"
export TRACK_REDIS_URL="redis://:<password>@<host>:<port>/<db>"
export TRACK_TOKEN_SECRET="<secret>"
export TRACK_IP_PEPPER="<pepper>"
```

## Running

```
pip install -r requirements.txt
alembic upgrade head
uvicorn app.main:app --host 0.0.0.0 --port 8000
python -m app.workers.track_ingest --run            # forever
python -m app.workers.track_ingest --drain --json    # consume until empty, print stats
```

`python -m app.workers.track_ingest --help` lists `--once`, `--drain`, `--run`,
`--recover-pending`, `--timeout`, `--count` and `--consumer`. The summary line
contains `processed`, `copied_rows`, `failed_attempts`, `copy_calls`,
`dead_lettered`, `pending`, `stream_len` and the exact `copy_sql`.

Health check: `GET /healthz` answers `{"status": "ok"}`.

## Worker guarantees

* **One COPY per batch.** All accepted events of a batch are written by a single
  `COPY track_event (...) FROM STDIN` inside one transaction, together with the
  `track_ingest_log` row (`method = 'copy'`).
* **At-least-once delivery, idempotent write.** The transaction takes
  `pg_advisory_xact_lock` on the batch, deletes rows of that `batch_id` and then
  copies. A crash between `COMMIT` and `XACK` therefore re-runs the batch without
  duplicating rows, and two workers racing on the same message serialise instead of
  interleaving.
* **Retry and alert.** A failed attempt leaves the message pending, increments the
  per-message attempt counter and pushes a `track_copy_failed` alert. After
  `TRACK_MAX_ATTEMPTS` the batch is copied to the dead-letter stream, acknowledged
  and reported with a `critical` alert.
* **Test-only fault injection.** `TRACK_FAULT_INJECT=after_copy_once:<batch_id>`
  raises once after the COPY commits, which reproduces the commit/ack crash window
  in the retry test. It is inert when unset.

## Schema

`track_event` holds one row per accepted event: `org_id`, `site_id`, `contact_id`,
`anon_id`, `batch_id`, `event_index`, `event_name`, `ts`, `ts_corrected`,
`received_at`, `ip_hash`, `sdk_version`, `app_version`, `device` (jsonb),
`props` (jsonb), plus the audit columns. `UNIQUE (batch_id, event_index)` makes a
duplicated row impossible even without the delete-then-copy step.

`track_ingest_log` holds one row per batch: `method`, `row_count`, `attempts`,
`consumer`, `duration_ms`, `status`, `last_error`. It is the operational record of
how each batch reached the table.

## Tests

### Offline self-check (no middleware, no network)

```
python scripts/offline_selfcheck.py
```

Twenty assertions over the pure code paths — envelope validation, per-event
classification, the 24h `ts` boundary, identity stripping, `anon_id`
pseudonymisation, token sign/verify and both body ceilings (including a gzipped
body that inflates past 64 KB). It imports the shipped modules directly, so a
reviewer can inspect the core logic without PostgreSQL or Redis. Exit code 0
means every check passed.

### Full acceptance suite (real middleware)

The suite runs against a real PostgreSQL 16 and a real Redis 7.2; nothing is
faked, because AC4 is about actual asynchronous COPY ingestion. Set
`TRACK_DATABASE_URL` and `TRACK_REDIS_URL` first, then:

```
python -m pytest -q
```

The `migrated_schema` fixture runs `alembic upgrade head`, and an autouse fixture
truncates the tables and removes the stream, alert, dead-letter and retry keys
before and after every test.

| Test module | Acceptance criterion |
| --- | --- |
| `tests/test_track_limits.py` | 51 events and bodies above 64 KB answer `413` and enqueue nothing; gzip is inflated before the check |
| `tests/test_track_identity.py` | forged `contact_id` is ignored and rows carry token identity; bad signature `401`; anonymous UUID v4 accepted (pseudonymised, forged identity ignored), non-v4 `422` |
| `tests/test_track_counts.py` | `202` with correct `accepted`/`rejected` counters, `ts` correction, `ip_hash` |
| `tests/test_track_worker.py` | real queue plus worker: `COPY` into `track_event`, retry without duplication, concurrent workers, dead letter |

`tests/test_track_worker.py` starts the worker as a subprocess, so the
`XREADGROUP -> COPY -> XACK` path is exercised end to end.

## Layout

```
app/api/track/schemas.py      envelope and per-event validation
app/api/track/batch.py        POST /api/track/batch handler
app/services/track_identity.py  token signing and verification (stub)
app/services/body_reader.py   gzip inflation and size ceilings
app/services/track_queue.py   stream producer, alerts
app/workers/track_ingest.py   consumer worker and COPY writer
app/models.py                 track_event, track_ingest_log
migrations/versions/          alembic migration
tests/                        real PostgreSQL 16 and Redis 7.2 test suite
```

## Integrating with the mini-program SDK

The SDK side is out of scope for this repository. The contract it must satisfy is
the request shape above plus one rule: the session token is the identity, so the
SDK never sends `contact_id` for a logged-in member, and always sends `anon_id`
(UUID v4) for an anonymous call. A device that batches more than 50 events or
more than 64 KB of JSON must split the batch; the server answers `413` otherwise.