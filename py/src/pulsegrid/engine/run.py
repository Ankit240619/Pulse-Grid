"""Regression engine: one run per 5-minute window, leader-elected via Postgres.

Each run:
  1. picks the latest sealed window (ends >= allowed lateness behind now)
  2. for each rolling-out release, loads per-device means for the baseline and
     candidate cohorts (one query each) and tests the whole cohort plus every
     device_model and region slice on every metric
  3. applies Benjamini-Hochberg across all tests in the run
  4. updates consecutive-breach state; a test must breach in N consecutive
     windows before anything is emitted (repeated looks at the data
     otherwise inflate false positives)
  5. emits confirmed regressions to Kafka topic regressions.detected
"""

import logging
import signal
import threading
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
from clickhouse_connect.driver.client import Client as CHClient
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from pulsegrid.common import clients, queries
from pulsegrid.common.fingerprint import slice_label
from pulsegrid.common.metrics import Dimension
from pulsegrid.common.models import RegressionDetected, Release, SliceStats
from pulsegrid.common.settings import Settings, get_settings
from pulsegrid.engine.detect import Test, apply_fdr, build_tests, explain_away

log = logging.getLogger("pulsegrid.engine")

TOPIC = "regressions.detected"
LOCK_KEY = 7_420_001  # pg advisory lock id for leader election

RUNS = Counter("pulsegrid_engine_runs_total", "Engine runs", ["outcome"])
TESTS = Gauge("pulsegrid_engine_tests", "Tests in the last run", ["kind"])
EMITTED = Counter("pulsegrid_engine_emitted_total", "Regression events emitted")
RUN_SECONDS = Histogram("pulsegrid_engine_run_seconds", "Engine run duration")

STATE_SQL = """
INSERT INTO detection_state AS d
    (fingerprint, release_id, metric, slice, consecutive_breaches, last_run_at, last_breach_at)
VALUES (%(fp)s, %(release_id)s, %(metric)s, %(slice)s, %(inc)s, %(window_end)s,
        CASE WHEN %(breach)s THEN %(window_end)s::timestamptz END)
ON CONFLICT (fingerprint) DO UPDATE SET
    consecutive_breaches = CASE
        WHEN d.last_run_at >= EXCLUDED.last_run_at THEN d.consecutive_breaches  -- window already counted
        WHEN %(breach)s THEN d.consecutive_breaches + 1
        ELSE 0 END,
    last_breach_at = CASE WHEN %(breach)s AND d.last_run_at < EXCLUDED.last_run_at
                          THEN EXCLUDED.last_run_at ELSE d.last_breach_at END,
    last_run_at = GREATEST(d.last_run_at, EXCLUDED.last_run_at)
RETURNING consecutive_breaches
"""


class Engine:
    def __init__(self, s: Settings, ch: CHClient, pg: ConnectionPool, producer: Producer) -> None:
        self.s, self.ch, self.pg, self.producer = s, ch, pg, producer

    def run_once(self, now: datetime, release_ids: list[int] | None = None) -> dict[str, Any]:
        """Run detection for the latest sealed window.

        `release_ids` scopes the run to specific releases (used by integration
        tests and manual re-runs). A scoped run neither checks nor records
        engine_runs, so it never blocks or duplicates the scheduled fleet run.
        """
        s = self.s
        scoped = release_ids is not None
        started = datetime.now(UTC)
        start, end = queries.sealed_window(now, s.window_minutes, s.allowed_lateness_minutes)

        with self.pg.connection() as conn:
            if not scoped and conn.execute("SELECT 1 FROM engine_runs WHERE window_end = %s", (end,)).fetchone():
                return {"skipped": True, "window_end": end}
            rows = (
                conn.execute("SELECT * FROM releases WHERE id = ANY(%s) ORDER BY id", (release_ids,))
                if scoped
                else conn.execute("SELECT * FROM releases WHERE status = 'rolling_out' ORDER BY id")
            ).fetchall()
            releases = [Release(**r) for r in rows]

        tests: list[Test] = []
        frames: list[tuple[list[Test], queries.DeviceFrame, queries.DeviceFrame]] = []
        for rel in releases:
            dim = Dimension(rel.dimension)
            base = queries.device_frame(self.ch, {dim: rel.baseline_version}, start, end)
            cand = queries.device_frame(self.ch, {dim: rel.version}, start, end)
            rel_tests = build_tests(rel, base, cand, s.min_devices)
            frames.append((rel_tests, base, cand))
            tests.extend(rel_tests)
        apply_fdr(tests, s.alpha, s.min_effect)
        for rel_tests, base, cand in frames:
            explain_away(rel_tests, base, cand, s.alpha, s.min_effect, s.min_devices)

        emitted = 0
        with self.pg.connection() as conn, conn.transaction():
            for t in tests:
                row = conn.execute(
                    STATE_SQL,
                    {
                        "fp": t.fingerprint,
                        "release_id": t.release.id,
                        "metric": t.metric.value,
                        "slice": Jsonb(t.slice),
                        "inc": int(t.breach),
                        "breach": t.breach,
                        "window_end": end,
                    },
                ).fetchone()
                t.consecutive = row["consecutive_breaches"] if row else 0
                if t.breach and t.consecutive >= s.consecutive_breaches:
                    self._emit(t, start, end, now)
                    emitted += 1
            gated = sum(t.result.gated for t in tests)
            breaches = sum(t.breach for t in tests)
            if not scoped:
                conn.execute(
                    """INSERT INTO engine_runs (started_at, finished_at, window_start, window_end,
                                            tests, skipped, breaches, emitted)
                   VALUES (%s, now(), %s, %s, %s, %s, %s, %s)""",
                    (started, start, end, len(tests) - gated, gated, breaches, emitted),
                )
        self.producer.flush(30)

        TESTS.labels("tested").set(len(tests) - gated)
        TESTS.labels("gated").set(gated)
        TESTS.labels("breaching").set(breaches)
        explained = {t.fingerprint: t for t in tests}
        for t in tests:
            if t.explained_by:
                k = explained[t.explained_by]
                log.info(
                    "suppressed %s %s [%s] effect=%+.1f%%: explained by [%s]",
                    t.release.name,
                    t.metric,
                    slice_label(t.slice),
                    100 * t.result.effect_pct,
                    slice_label(k.slice),
                )
            if t.breach:
                log.info(
                    "breach %s %s [%s] effect=%+.1f%% q=%.2e consecutive=%d",
                    t.release.name,
                    t.metric,
                    slice_label(t.slice),
                    100 * t.result.effect_pct,
                    t.q_value,
                    t.consecutive,
                )
        summary = {
            "window_start": start,
            "window_end": end,
            "releases": len(releases),
            "tests": len(tests) - gated,
            "gated": gated,
            "breaches": breaches,
            "emitted": emitted,
        }
        log.info("run complete %s", summary)
        return summary

    def _emit(self, t: Test, start: datetime, end: datetime, now: datetime) -> None:
        r = t.result
        event = RegressionDetected(
            fingerprint=t.fingerprint,
            release_id=t.release.id,
            release_dimension=t.release.dimension,
            candidate_version=t.release.version,
            baseline_version=t.release.baseline_version,
            metric=t.metric,
            stats=SliceStats(
                slice=t.slice,
                n_base=r.n_base,
                n_cand=r.n_cand,
                baseline_value=r.baseline_value,
                candidate_value=r.candidate_value,
                effect_pct=r.effect_pct,
                effect_r=r.effect_r,
                p_value=r.p_value,
                q_value=t.q_value,
            ),
            window_start=start,
            window_end=end,
            consecutive_breaches=t.consecutive,
            detected_at=now,
        )
        self.producer.produce(TOPIC, key=t.fingerprint, value=event.model_dump_json())
        EMITTED.inc()


def acquire_leadership(dsn: str, stop: threading.Event) -> psycopg.Connection | None:
    """Block until this process holds the engine's advisory lock (or stop is set)."""
    while not stop.is_set():
        try:
            conn = psycopg.connect(dsn, autocommit=True)
            if conn.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,)).fetchone()[0]:  # type: ignore[index]
                log.info("acquired engine leadership")
                return conn
            conn.close()
            log.info("another engine instance is leader; waiting")
        except psycopg.OperationalError as e:
            log.warning("postgres unavailable: %s", e)
        stop.wait(10)
    return None


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    s = get_settings()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    start_http_server(9100)

    leader = acquire_leadership(s.postgres_dsn, stop)
    if leader is None:
        return
    engine = Engine(
        s,
        clients.clickhouse(s),
        clients.postgres_pool(s, max_size=2),
        Producer(
            {
                "bootstrap.servers": s.kafka_brokers,
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "lz4",
            }
        ),
    )
    interval = 300
    while not stop.is_set():
        try:
            with RUN_SECONDS.time():
                engine.run_once(datetime.now(UTC))
            RUNS.labels("ok").inc()
        except Exception:
            RUNS.labels("error").inc()
            log.exception("engine run failed")
        # Wake 30s after the next 5-minute boundary, when a new window has sealed.
        now = datetime.now(UTC)
        nxt = queries.floor_bucket(now) + timedelta(seconds=interval + 30)
        stop.wait(max(1.0, (nxt - now).total_seconds()))
    leader.close()


if __name__ == "__main__":
    main()
