"""Shared fixtures for integration tests against Postgres and ClickHouse.

Integration tests skip when a database is unreachable, so `pytest` still works
on a laptop without the stack. CI sets REQUIRE_INTEGRATION=1, which turns
those skips into failures: a broken CI service can never pass silently.
"""

import os
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import numpy as np
import psycopg
import pytest

from pulsegrid.common.queries import floor_bucket
from pulsegrid.common.settings import Settings


def require_or_skip(reason: str) -> None:
    if os.environ.get("REQUIRE_INTEGRATION"):
        pytest.fail(f"integration dependency unavailable (REQUIRE_INTEGRATION is set): {reason}")
    pytest.skip(reason)


@pytest.fixture
def pg_settings(tmp_path) -> Settings:  # type: ignore[no-untyped-def]
    s = Settings(out_dir=str(tmp_path), dry_run=True)
    try:
        psycopg.connect(s.postgres_dsn, connect_timeout=3).close()
    except psycopg.OperationalError as e:
        require_or_skip(f"postgres not reachable: {e}")
    return s


@pytest.fixture
def ch(pg_settings: Settings):  # type: ignore[no-untyped-def]
    from pulsegrid.common import clients

    try:
        client = clients.clickhouse(pg_settings)
        client.command("SELECT 1")
    except Exception as e:  # connection errors vary by transport
        require_or_skip(f"clickhouse not reachable: {e}")
    yield client
    client.close()


# --------------------------------------------------------------------------- synthetic fleet

MODELS = ("M-A", "M-B")
REGIONS = ("r-1", "r-2")
FAULTY_MODEL = "M-A"
FAULT_MULT = 1.4
DEVICES_PER_COHORT = 1600
BUCKETS = 14  # one row per device per 5-minute bucket, ending one bucket before now


@dataclass(frozen=True)
class SeededRelease:
    id: int
    candidate: str
    baseline: str
    now: datetime


def _rows(version: str, prefix: str, faulty: bool, first_bucket: datetime, rng: np.random.Generator) -> list[list]:
    rows = []
    for d in range(DEVICES_PER_COHORT):
        model, region = MODELS[d % 2], REGIONS[(d // 2) % 2]
        offset = rng.lognormal(0, 0.25)
        mult = FAULT_MULT if faulty and model == FAULTY_MODEL else 1.0
        for b in range(BUCKETS):
            t = first_bucket + timedelta(minutes=5 * b, seconds=int(rng.integers(0, 300)))
            rows.append(
                [
                    uuid.UUID(int=int(rng.integers(0, 2**63)) << 64 | int(rng.integers(0, 2**63))),
                    f"{prefix}-{d:05d}",
                    model,
                    version,
                    "9.9.9",
                    region,
                    t,
                    float(4.0 * offset * rng.lognormal(0, 0.3) * mult),
                    int(rng.poisson(30)),
                    int(450 * rng.lognormal(0, 0.25)),
                    int(rng.poisson(0.3)),
                    int(rng.random() < 0.2),
                    0,
                ]
            )
    return rows


COLUMNS = [
    "event_id",
    "device_id",
    "device_model",
    "os_version",
    "app_version",
    "region",
    "event_time",
    "battery_drain_pct_hr",
    "cpu_wakeups_min",
    "cold_launch_ms",
    "ui_hang_count",
    "thermal_state",
    "is_late",
]
TABLES = ("telemetry_raw", "metrics_5m", "device_metrics_5m")


@pytest.fixture
def seeded_release(pg_settings: Settings, ch) -> Iterator[SeededRelease]:  # type: ignore[no-untyped-def]
    """A private OS release whose candidate cohort has a +40% battery fault on model M-A.

    Data lives under unique version strings, so it never mixes with live
    demo data, and everything is deleted afterwards.
    """
    tag = uuid.uuid4().hex[:8]
    cand, base = f"it-{tag}-cand", f"it-{tag}-base"
    now = datetime.now(UTC)
    first = floor_bucket(now) - timedelta(minutes=5 * BUCKETS)
    rng = np.random.default_rng(int(tag, 16))

    ch.insert("pulsegrid.telemetry_raw", _rows(base, f"{tag}b", False, first, rng), column_names=COLUMNS)
    ch.insert("pulsegrid.telemetry_raw", _rows(cand, f"{tag}c", True, first, rng), column_names=COLUMNS)
    with psycopg.connect(pg_settings.postgres_dsn, autocommit=True) as conn:
        rid = conn.execute(
            "INSERT INTO releases (name, dimension, version, baseline_version, status) "
            "VALUES (%s, 'os_version', %s, %s, 'retired') RETURNING id",
            (f"IT {tag}", cand, base),
        ).fetchone()[0]  # type: ignore[index]
    try:
        yield SeededRelease(rid, cand, base, now)
    finally:
        with psycopg.connect(pg_settings.postgres_dsn, autocommit=True) as conn:
            conn.execute("DELETE FROM regressions WHERE release_id = %s AND parent_id IS NOT NULL", (rid,))
            conn.execute("DELETE FROM regressions WHERE release_id = %s", (rid,))
            conn.execute("DELETE FROM releases WHERE id = %s", (rid,))  # cascades detection_state
        for table in TABLES:
            ch.command(
                f"ALTER TABLE pulsegrid.{table} DELETE WHERE os_version IN ('{cand}', '{base}')",
                settings={"mutations_sync": 2},
            )
