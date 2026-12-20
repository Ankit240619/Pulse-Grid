"""PulseGrid self-serve analytics API.

GET /v1/metrics/timeseries          P50/P95/P99 over time (ClickHouse t-digest rollups)
GET /v1/releases/compare            baseline vs candidate by device_model/region/app_version
GET /v1/regressions                 regressions with their statistics
GET /v1/regressions/{id}/evidence   full evidence: stats history, suspects, commits

POST /v1/ingest/batch is served by the Go gateway; Caddy routes both under
one origin.
"""

import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal
from uuid import UUID

import numpy as np
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from prometheus_client import Histogram, make_asgi_app

from pulsegrid.api.cache import cache_key, get_or_compute
from pulsegrid.common import clients, queries
from pulsegrid.common.fingerprint import slice_label
from pulsegrid.common.metrics import SPECS, Dimension, Metric
from pulsegrid.common.models import Release
from pulsegrid.common.settings import Settings, get_settings
from pulsegrid.common.stats import bh_adjust, compare, is_breach

REQUEST_LATENCY = Histogram(
    "pulsegrid_api_request_duration_seconds",
    "API latency",
    ["route", "status"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    s = get_settings()
    app.state.settings = s
    app.state.ch = clients.clickhouse(s)
    app.state.pg = clients.postgres_pool(s)
    app.state.redis = clients.redis_client(s)
    yield
    app.state.pg.close()
    app.state.redis.close()
    app.state.ch.close()


app = FastAPI(
    title="PulseGrid Analytics API",
    version="1.0.0",
    description="Fleet telemetry percentiles, release cohort comparison, and detected regressions.",
    lifespan=lifespan,
)
app.mount("/metrics", make_asgi_app())


@app.middleware("http")
async def observe(request: Request, call_next):  # type: ignore[no-untyped-def]
    start = time.perf_counter()
    response: Response = await call_next(request)
    route = request.scope.get("route")
    path = getattr(route, "path", "unmatched")
    REQUEST_LATENCY.labels(path, str(response.status_code)).observe(time.perf_counter() - start)
    return response


def state(request: Request) -> Any:
    return request.app.state


State = Annotated[Any, Depends(state)]


@app.get("/healthz", include_in_schema=False)
def healthz() -> dict[str, str]:
    return {"status": "ok"}


# --------------------------------------------------------------------------- timeseries

MAX_RANGE = timedelta(days=7)
MAX_POINTS = 2000


@app.get("/v1/metrics/timeseries", tags=["metrics"])
def get_timeseries(
    st: State,
    metric: Metric,
    start: Annotated[datetime | None, Query(description="Default: end - 6h")] = None,
    end: Annotated[datetime | None, Query(description="Default: now")] = None,
    step: Annotated[int, Query(ge=300, le=86400, description="Seconds, multiple of 300")] = 300,
    os_version: str | None = None,
    app_version: str | None = None,
    device_model: str | None = None,
    region: str | None = None,
    group_by: Dimension | None = None,
) -> dict[str, Any]:
    end = (end or datetime.now(UTC)).astimezone(UTC)
    start = (start or end - timedelta(hours=6)).astimezone(UTC)
    if start >= end:
        raise HTTPException(422, "start must be before end")
    if end - start > MAX_RANGE:
        raise HTTPException(422, "range is limited to 7 days")
    if step % 300:
        raise HTTPException(422, "step must be a multiple of 300 seconds")
    if (end - start).total_seconds() / step > MAX_POINTS:
        raise HTTPException(422, f"too many points; increase step (max {MAX_POINTS})")

    filters = _filters(os_version=os_version, app_version=app_version, device_model=device_model, region=region)
    rows = queries.timeseries(st.ch, metric, filters, start, end, step, group_by)
    series: dict[str, list[dict[str, Any]]] = {}
    for t, g, q in rows:
        series.setdefault(g or "all", []).append(
            {"t": t, "p50": q.p50, "p95": q.p95, "p99": q.p99, "events": q.events, "devices": q.devices}
        )
    return {
        "metric": metric,
        "unit": SPECS[metric].unit,
        "start": start,
        "end": end,
        "step_seconds": step,
        "filters": filters,
        "group_by": group_by,
        "series": series,
    }


def _filters(**kw: str | None) -> dict[Dimension, str]:
    return {Dimension(k): v for k, v in kw.items() if v}


# --------------------------------------------------------------------------- compare


def load_release(st: Any, release_id: int) -> Release:
    with st.pg.connection() as conn:
        row = conn.execute("SELECT * FROM releases WHERE id = %s", (release_id,)).fetchone()
    if row is None:
        raise HTTPException(404, f"release {release_id} not found")
    return Release(**row)


def compare_release(
    st: Any,
    s: Settings,
    release: Release,
    metric: Metric,
    group_by: Dimension | Literal["none"],
    window_minutes: int,
    end: datetime,
    exclude: dict[Dimension, str] | None = None,
) -> dict[str, Any]:
    start = end - timedelta(minutes=window_minutes)
    dim = Dimension(release.dimension)
    gb = None if group_by == "none" else Dimension(group_by)
    if gb == dim:
        raise HTTPException(422, f"cannot group by the release dimension ({dim})")

    if exclude and dim in exclude:
        raise HTTPException(422, f"cannot exclude on the release dimension ({dim})")
    base_f, cand_f = {dim: release.baseline_version}, {dim: release.version}
    base_dev = queries.device_means(st.ch, metric, base_f, start, end, gb, exclude)
    cand_dev = queries.device_means(st.ch, metric, cand_f, start, end, gb, exclude)
    base_q = queries.event_quantiles(st.ch, metric, base_f, start, end, gb, exclude)
    cand_q = queries.event_quantiles(st.ch, metric, cand_f, start, end, gb, exclude)

    groups = sorted(set(base_dev) | set(cand_dev))
    results = [compare(base_dev.get(g, _empty()), cand_dev.get(g, _empty()), metric, s.min_devices) for g in groups]
    tested = [i for i, r in enumerate(results) if not r.gated]
    q_values = dict(zip(tested, bh_adjust([results[i].p_value for i in tested]), strict=True))

    rows = []
    for i, (g, r) in enumerate(zip(groups, results, strict=True)):
        q = q_values.get(i, 1.0)
        bq, cq = base_q.get(g), cand_q.get(g)
        rows.append(
            {
                "group": g or "all",
                "baseline": _cohort(r.n_base, r.baseline_value, bq),
                "candidate": _cohort(r.n_cand, r.candidate_value, cq),
                "delta_pct": None if r.effect_pct != r.effect_pct else round(100 * r.effect_pct, 2),
                "effect_r": None if r.gated else round(r.effect_r, 4),
                "p_value": None if r.gated else r.p_value,
                "q_value": None if r.gated else q,
                "gated": r.gated,
                "significant": (not r.gated) and is_breach(q, r.effect_pct, s.alpha, s.min_effect),
            }
        )
    return {
        "release": release.model_dump(),
        "metric": metric,
        "unit": SPECS[metric].unit,
        "center": SPECS[metric].center,
        "group_by": group_by,
        "window": {"start": start, "end": end},
        "exclude": exclude or {},
        "policy": {"min_devices": s.min_devices, "alpha": s.alpha, "min_effect_pct": 100 * s.min_effect},
        "groups": rows,
    }


def _empty() -> np.ndarray:
    return np.empty(0)


def _cohort(n: int, center: float, q: queries.Quantiles | None) -> dict[str, Any]:
    return {
        "devices": n,
        "device_center": None if center != center else round(center, 4),
        "p50": q and round(q.p50, 4),
        "p95": q and round(q.p95, 4),
        "p99": q and round(q.p99, 4),
        "events": q and q.events,
    }


@app.get("/v1/releases/compare", tags=["releases"])
def get_compare(
    st: State,
    response: Response,
    release_id: int,
    metric: Metric,
    group_by: Dimension | Literal["none"] = "none",
    window_minutes: Annotated[int | None, Query(ge=15, le=24 * 60, description="Default: engine window")] = None,
    exclude: Annotated[
        list[str] | None,
        Query(
            description="Leave out one slice's devices, e.g. exclude=device_model:Phone16-Pro (repeatable; "
            "conditions combine into one slice). Shows what the remaining devices look like."
        ),
    ] = None,
) -> dict[str, Any]:
    """Compare a release's candidate cohort with its baseline cohort.

    Uses the latest sealed window (ending at least the allowed lateness
    behind now). Each group gets the event-level P50/P95/P99, the
    device-level center, the relative change, and a one-sided
    Mann-Whitney U test on per-device means with BH correction across groups.
    """
    s: Settings = st.settings
    release = load_release(st, release_id)
    window_minutes = window_minutes or s.window_minutes
    _, end = queries.sealed_window(datetime.now(UTC), window_minutes, s.allowed_lateness_minutes)
    excl = _parse_exclude(exclude or [])
    params = {"r": release_id, "m": metric, "g": group_by, "w": window_minutes, "e": end, "x": sorted(excl.items())}
    value, hit = get_or_compute(
        st.redis,
        cache_key("compare", params),
        60,
        lambda: compare_release(st, s, release, metric, group_by, window_minutes, end, excl),
    )
    response.headers["X-Cache"] = "HIT" if hit else "MISS"
    return value


def _parse_exclude(items: list[str]) -> dict[Dimension, str]:
    out: dict[Dimension, str] = {}
    for item in items:
        dim, sep, value = item.partition(":")
        try:
            if not sep or not value:
                raise ValueError
            out[Dimension(dim)] = value
        except ValueError:
            raise HTTPException(422, f"exclude must look like dimension:value, got {item!r}") from None
    return out


# --------------------------------------------------------------------------- regressions


@app.get("/v1/regressions", tags=["regressions"])
def list_regressions(
    st: State,
    status: Literal["open", "resolved", "suppressed", "all"] = "open",
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
) -> dict[str, Any]:
    sql = """
        SELECT g.id, g.fingerprint, g.parent_id, g.status, g.metric, g.slice,
               r.id AS release_id, r.name AS release, r.dimension, r.version, r.baseline_version,
               g.p_value, g.q_value, g.effect_pct, g.effect_r, g.n_base, g.n_cand,
               g.baseline_value, g.candidate_value,
               g.blast_radius->>'classification' AS blast_radius,
               g.suspects->0->>'sha' AS top_suspect,
               g.triage_mode, g.issue_url, g.detection_count, g.first_detected_at, g.last_detected_at
        FROM regressions g JOIN releases r ON r.id = g.release_id
        WHERE (%(status)s = 'all' OR g.status = %(status)s)
        ORDER BY g.last_detected_at DESC
        LIMIT %(limit)s
    """
    with st.pg.connection() as conn:
        rows = conn.execute(sql, {"status": status, "limit": limit}).fetchall()
    for r in rows:
        r["slice_label"] = slice_label(r["slice"])
        r["links"] = {"evidence": f"/v1/regressions/{r['id']}/evidence"}
    return {"count": len(rows), "regressions": rows}


@app.get("/v1/regressions/{regression_id}/evidence", tags=["regressions"])
def get_evidence(st: State, regression_id: UUID) -> dict[str, Any]:
    s: Settings = st.settings
    with st.pg.connection() as conn:
        reg = conn.execute(
            """SELECT g.*, r.name AS release, r.dimension, r.version, r.baseline_version
               FROM regressions g JOIN releases r ON r.id = g.release_id WHERE g.id = %s""",
            (regression_id,),
        ).fetchone()
        if reg is None:
            raise HTTPException(404, "regression not found")
        observations = conn.execute(
            """SELECT observed_at, window_start, window_end, p_value, q_value, effect_pct, n_base, n_cand
               FROM regression_observations WHERE regression_id = %s ORDER BY observed_at DESC LIMIT 100""",
            (regression_id,),
        ).fetchall()
        commits = conn.execute(
            """SELECT sha, author, title, body, files_changed, components, committed_at
               FROM commits WHERE release_id = %s ORDER BY committed_at DESC""",
            (reg["release_id"],),
        ).fetchall()
        children = conn.execute(
            "SELECT id, slice, effect_pct, q_value FROM regressions WHERE parent_id = %s", (regression_id,)
        ).fetchall()

    metric = reg["metric"]
    filt = "&".join(f"{k}={v}" for k, v in sorted(reg["slice"].items()))
    rel_filter = f"{reg['dimension']}={reg['version']}"
    return {
        "regression": reg,
        "slice_label": slice_label(reg["slice"]),
        "statistics": {
            "test": "one-sided Mann-Whitney U on per-device means (candidate > baseline)",
            "multiple_testing": "Benjamini-Hochberg FDR across all tests in the engine run",
            "policy": {
                "alpha": s.alpha,
                "min_effect_pct": 100 * s.min_effect,
                "min_devices": s.min_devices,
                "consecutive_breaches": s.consecutive_breaches,
            },
            "p_value": reg["p_value"],
            "q_value": reg["q_value"],
            "effect_pct": reg["effect_pct"],
            "effect_r": reg["effect_r"],
            "baseline": {"version": reg["baseline_version"], "devices": reg["n_base"], "center": reg["baseline_value"]},
            "candidate": {"version": reg["version"], "devices": reg["n_cand"], "center": reg["candidate_value"]},
        },
        "observations": observations,
        "attached_slices": children,
        "release_commits": commits,
        "links": {
            "compare_by_model": f"{s.public_api_url}/v1/releases/compare?release_id={reg['release_id']}"
            f"&metric={metric}&group_by=device_model",
            "compare_by_region": f"{s.public_api_url}/v1/releases/compare?release_id={reg['release_id']}"
            f"&metric={metric}&group_by=region",
            "timeseries": f"{s.public_api_url}/v1/metrics/timeseries?metric={metric}&{rel_filter}"
            + (f"&{filt}" if filt else ""),
        },
    }
