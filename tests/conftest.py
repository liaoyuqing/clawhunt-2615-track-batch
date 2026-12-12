"""Test fixtures: real PostgreSQL 16 and real Redis 7.2, no fakes.

Required environment variables (never hard-coded here):
  TRACK_DATABASE_URL  SQLAlchemy URL for the PostgreSQL 16 test database
  TRACK_REDIS_URL     Redis URL; tests use a dedicated key prefix from TRACK_STREAM
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

if not os.environ.get("TRACK_DATABASE_URL") or not os.environ.get("TRACK_REDIS_URL"):
    raise pytest.UsageError(
        "TRACK_DATABASE_URL and TRACK_REDIS_URL must be set to a real PostgreSQL 16 "
        "database and a real Redis 7.2 instance before running the suite"
    )

os.environ.setdefault("TRACK_TOKEN_SECRET", "test-only-token-secret")
os.environ.setdefault("TRACK_IP_PEPPER", "test-only-ip-pepper")
os.environ.setdefault("TRACK_STREAM", "probe:2615:track:events")
os.environ.setdefault("TRACK_CONSUMER_GROUP", "track_ingest")
os.environ.setdefault("TRACK_ALERT_LIST", "probe:2615:track:alerts")
os.environ.setdefault("TRACK_DEAD_LETTER_STREAM", "probe:2615:track:events:dead")
os.environ.setdefault("TRACK_RETRY_KEY_PREFIX", "probe:2615:track:retry:")

from sqlalchemy import text  # noqa: E402

ALEMBIC_ENV = os.environ.copy()


def run_alembic(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=str(ROOT),
        env=ALEMBIC_ENV,
        capture_output=True,
        text=True,
    )


@pytest.fixture(scope="session", autouse=True)
def migrated_schema():
    result = run_alembic("upgrade", "head")
    if result.returncode != 0:
        # A previous run may have left the tables without a version row.
        from app.db import make_engine

        engine = make_engine(os.environ["TRACK_DATABASE_URL"])
        with engine.begin() as connection:
            connection.execute(text("DROP TABLE IF EXISTS track_event CASCADE"))
            connection.execute(text("DROP TABLE IF EXISTS track_ingest_log CASCADE"))
            connection.execute(text("DROP TABLE IF EXISTS alembic_version CASCADE"))
        engine.dispose()
        result = run_alembic("upgrade", "head")
    assert result.returncode == 0, result.stderr
    print("[evidence] alembic_upgrade_head exit=" + str(result.returncode))
    return result


@pytest.fixture(scope="session")
def pg_engine():
    from app.db import make_engine

    engine = make_engine(os.environ["TRACK_DATABASE_URL"])
    yield engine
    engine.dispose()


@pytest.fixture(scope="session")
def redis_client():
    import redis as redis_lib

    client = redis_lib.Redis.from_url(os.environ["TRACK_REDIS_URL"], decode_responses=True)
    assert client.ping() is True
    yield client
    client.close()


@pytest.fixture(autouse=True)
def clean_state(pg_engine, redis_client):
    from app.config import get_settings

    settings = get_settings()
    redis_client.delete(settings.stream_key, settings.alert_list_key, settings.dead_letter_stream)
    for key in redis_client.scan_iter(match=settings.retry_key_prefix + "*"):
        redis_client.delete(key)
    with pg_engine.begin() as connection:
        connection.execute(text("DELETE FROM track_event"))
        connection.execute(text("DELETE FROM track_ingest_log"))
    yield
    with pg_engine.begin() as connection:
        connection.execute(text("DELETE FROM track_event"))
        connection.execute(text("DELETE FROM track_ingest_log"))


@pytest.fixture
def make_client():
    from fastapi.testclient import TestClient

    from app.api.track.batch import reset_redis
    from app.main import create_app

    reset_redis()
    app = create_app()

    def _make(client_host: str = "collector-a.example"):
        return TestClient(app, client=(client_host, 443))

    yield _make
    reset_redis()


@pytest.fixture
def worker(pg_engine, redis_client):
    from app.config import get_settings
    from app.workers.track_ingest import TrackIngestWorker

    return TrackIngestWorker(settings=get_settings(), redis_client=redis_client, engine=pg_engine)
