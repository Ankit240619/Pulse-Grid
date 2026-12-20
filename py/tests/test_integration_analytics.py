"""Integration tests: ClickHouse queries, the analytics API, and the regression engine.

They run against real Postgres and ClickHouse using the `seeded_release`
fixture: a private release whose candidate cohort has a +40% battery fault
on device model M-A (see conftest.py).
"""

import json
import uuid
from datetime import timedelta
from typing import Any

import numpy as np
import pytest
from conftest import DEVICES_PER_COHORT, FAULTY_MODEL, SeededRelease
from fastapi.testclient import TestClient

from pulsegrid.api.app import app
from pulsegrid.common import clients, queries
from pulsegrid.common.metrics import Dimension, Metric
from pulsegrid.common.settings import Settings
from pulsegrid.engine.run import Engine

pytestmark = pytest.mark.integration


@pytest.fixture
def api(seeded_release: SeededRelease):  # type: ignore[no-untyped-def]
    with TestClient(app) as client:
        yield client


# --------------------------------------------------------------------------- query layer


def test_materialized_views_and_device_frame(ch, seeded_release: SeededRelease):
    r = seeded_release
    start, end = queries.sealed_window(r.now, 30, 15)
    base = queries.device_frame(ch, {Dimension.os_version: r.baseline}, start, end)
    cand = queries.device_frame(ch, {Dimension.os_version: r.candidate}, start, end)
    assert len(base) == len(cand) == DEVICES_PER_COHORT

    healthy = np.median(cand.select(Metric.battery_drain_pct_hr, {"device_model": "M-B"}))
    faulty = np.median(cand.select(Metric.battery_drain_pct_hr, {"device_model": FAULTY_MODEL}))
    assert 1.25 < faulty / healthy < 1.55  # the +40% fault survives the MV round trip
    rest = cand.select(Metric.battery_drain_pct_hr, {}, exclude={"device_model": FAULTY_MODEL})
    assert rest.size == DEVICES_PER_COHORT // 2

    q = queries.event_quantiles(
        ch, Metric.cold_launch_ms, {Dimension.os_version: r.candidate}, start, end, Dimension.region
    )
    assert set(q) == {"r-1", "r-2"}
    for v in q.values():
        assert 0 < v.p50 < v.p95 < v.p99
        assert v.devices == DEVICES_PER_COHORT // 2


# --------------------------------------------------------------------------- API


def test_compare_finds_the_faulty_model_and_caches(api: TestClient, seeded_release: SeededRelease):
    params = {"release_id": seeded_release.id, "metric": "battery_drain_pct_hr", "group_by": "device_model"}
    first = api.get("/v1/releases/compare", params=params)
    assert first.status_code == 200, first.text
    groups = {g["group"]: g for g in first.json()["groups"]}
    assert groups[FAULTY_MODEL]["significant"] and 25 < groups[FAULTY_MODEL]["delta_pct"] < 55
    assert not groups["M-B"]["significant"]
    assert groups["M-B"]["baseline"]["p50"] < groups["M-B"]["baseline"]["p95"]

    second = api.get("/v1/releases/compare", params=params)
    assert (first.headers["X-Cache"], second.headers["X-Cache"]) == ("MISS", "HIT")
    assert second.json() == first.json()


def test_compare_exclude_reveals_echoes(api: TestClient, seeded_release: SeededRelease):
    params: dict[str, Any] = {"release_id": seeded_release.id, "metric": "battery_drain_pct_hr", "group_by": "region"}
    marginal = api.get("/v1/releases/compare", params=params).json()
    assert all(g["significant"] for g in marginal["groups"])  # every region looks worse...

    residual = api.get("/v1/releases/compare", params={**params, "exclude": f"device_model:{FAULTY_MODEL}"}).json()
    assert residual["exclude"] == {"device_model": FAULTY_MODEL}
    assert not any(g["significant"] for g in residual["groups"])  # ...only because of M-A


@pytest.mark.parametrize(
    "params,status",
    [
        ({"metric": "battery_drain_pct_hr", "exclude": "device_model"}, 422),  # malformed exclude
        ({"metric": "battery_drain_pct_hr", "exclude": "os_version:x"}, 422),  # release dimension
        ({"metric": "battery_drain_pct_hr", "group_by": "os_version"}, 422),
        ({"metric": "not_a_metric"}, 422),
    ],
)
def test_compare_validation(api: TestClient, seeded_release: SeededRelease, params: dict, status: int):
    resp = api.get("/v1/releases/compare", params={"release_id": seeded_release.id, **params})
    assert resp.status_code == status


def test_timeseries(api: TestClient, seeded_release: SeededRelease):
    start = (seeded_release.now - timedelta(hours=2)).isoformat()
    resp = api.get(
        "/v1/metrics/timeseries",
        params={
            "metric": "battery_drain_pct_hr",
            "os_version": seeded_release.candidate,
            "group_by": "device_model",
            "start": start,
            "step": 900,
        },
    )
    assert resp.status_code == 200, resp.text
    series = resp.json()["series"]
    assert set(series) == {"M-A", "M-B"}
    last_full = series["M-A"][-2]
    assert last_full["p50"] < last_full["p95"] < last_full["p99"]
    assert last_full["devices"] == DEVICES_PER_COHORT // 2
    assert np.median([p["p50"] for p in series["M-A"]]) > np.median([p["p50"] for p in series["M-B"]])

    assert api.get("/v1/metrics/timeseries", params={"metric": "cold_launch_ms", "step": 301}).status_code == 422
    assert (
        api.get(
            "/v1/metrics/timeseries",
            params={"metric": "cold_launch_ms", "start": "2026-01-01T00:00:00Z", "end": "2026-02-01T00:00:00Z"},
        ).status_code
        == 422
    )


def test_regressions_endpoints(api: TestClient, seeded_release: SeededRelease):
    resp = api.get("/v1/regressions", params={"status": "all", "limit": 5})
    assert resp.status_code == 200 and "regressions" in resp.json()
    assert api.get(f"/v1/regressions/{uuid.uuid4()}/evidence").status_code == 404
    assert api.get("/v1/releases/compare", params={"release_id": 0, "metric": "cold_launch_ms"}).status_code == 404


# --------------------------------------------------------------------------- engine


class CapturingProducer:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def produce(self, topic: str, key: str, value: str) -> None:
        self.events.append(json.loads(value))

    def flush(self, timeout: float = 0) -> int:
        return 0


def test_engine_detects_attributes_and_confirms(pg_settings: Settings, ch, seeded_release: SeededRelease):
    s = pg_settings.model_copy(update={"window_minutes": 30})
    pool = clients.postgres_pool(s, max_size=2)
    producer = CapturingProducer()
    engine = Engine(s, ch, pool, producer)  # type: ignore[arg-type]
    try:
        first = engine.run_once(seeded_release.now, [seeded_release.id])
        assert first["breaches"] >= 1 and first["emitted"] == 0  # needs 2 consecutive windows
        engine.run_once(seeded_release.now, [seeded_release.id])  # same window again: not counted twice
        second = engine.run_once(seeded_release.now + timedelta(minutes=5), [seeded_release.id])
        assert second["emitted"] == 1, second

        (event,) = producer.events
        assert event["metric"] == "battery_drain_pct_hr"
        assert event["stats"]["slice"] == {"device_model": FAULTY_MODEL}
        assert event["consecutive_breaches"] == 2
        assert event["stats"]["effect_pct"] > 0.25

        # The fleet and both regions breach marginally but are explained by M-A.
        with pool.connection() as conn:
            state = conn.execute(
                "SELECT slice, consecutive_breaches FROM detection_state "
                "WHERE release_id = %s AND metric = 'battery_drain_pct_hr'",
                (seeded_release.id,),
            ).fetchall()
            runs = conn.execute("SELECT count(*) AS n FROM engine_runs WHERE window_end > now()").fetchone()
        by_slice = {json.dumps(r["slice"], sort_keys=True): r["consecutive_breaches"] for r in state}
        assert by_slice[json.dumps({"device_model": FAULTY_MODEL})] == 2
        assert by_slice["{}"] == 0
        assert by_slice[json.dumps({"region": "r-1"})] == by_slice[json.dumps({"region": "r-2"})] == 0
        assert runs["n"] == 0  # scoped runs never write engine_runs
    finally:
        pool.close()
