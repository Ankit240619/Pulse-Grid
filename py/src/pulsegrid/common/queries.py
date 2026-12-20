"""ClickHouse queries shared by the analytics API and the regression engine.

Column and table names are never taken from user input directly: metrics
and dimensions are validated enums, and every value is bound server-side
with {name:Type} parameters.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import numpy as np
from clickhouse_connect.driver.client import Client as CHClient

from pulsegrid.common.metrics import Dimension, Metric

BUCKET = timedelta(minutes=5)


def floor_bucket(t: datetime) -> datetime:
    t = t.astimezone(UTC)
    return t.replace(minute=t.minute - t.minute % 5, second=0, microsecond=0)


def sealed_window(now: datetime, minutes: int, lateness_minutes: int) -> tuple[datetime, datetime]:
    """Latest analysis window that the event-time watermark has passed.

    Events up to `lateness_minutes` old still flow in through the main path,
    so only windows ending at least that far behind `now` are complete. The
    end is aligned to 5-minute buckets, which also keeps cache keys stable.
    """
    end = floor_bucket(now - timedelta(minutes=lateness_minutes))
    return end - timedelta(minutes=minutes), end


def _where(
    filters: dict[Dimension, str], params: dict[str, object], exclude: dict[Dimension, str] | None = None
) -> str:
    clauses = ["bucket >= {start:DateTime('UTC')}", "bucket < {end:DateTime('UTC')}"]
    for i, (dim, value) in enumerate(sorted(filters.items())):
        name = f"f{i}"
        clauses.append(f"{Dimension(dim).value} = {{{name}:String}}")
        params[name] = value
    if exclude:
        # Exclude the devices of one slice (all its conditions together).
        conds = []
        for i, (dim, value) in enumerate(sorted(exclude.items())):
            name = f"x{i}"
            conds.append(f"{Dimension(dim).value} = {{{name}:String}}")
            params[name] = value
        clauses.append("NOT (" + " AND ".join(conds) + ")")
    return " AND ".join(clauses)


def _naive_utc(t: datetime) -> datetime:
    return t.astimezone(UTC).replace(tzinfo=None)


def device_means(
    ch: CHClient,
    metric: Metric,
    filters: dict[Dimension, str],
    start: datetime,
    end: datetime,
    group_by: Dimension | None = None,
    exclude: dict[Dimension, str] | None = None,
) -> dict[str, np.ndarray]:
    """Per-device mean of `metric` over [start, end), grouped by a dimension.

    Returns {group value: array of device means}; the key is "" when not grouped.
    """
    params: dict[str, object] = {"start": _naive_utc(start), "end": _naive_utc(end)}
    group_col = Dimension(group_by).value if group_by else "''"
    sql = f"""
        SELECT {group_col} AS g, device_id, sum({Metric(metric).value}_sum) / sum(n) AS v
        FROM pulsegrid.device_metrics_5m
        WHERE {_where(filters, params, exclude)}
        GROUP BY g, device_id
    """
    cols = ch.query(sql, parameters=params).result_columns
    out: dict[str, list[float]] = defaultdict(list)
    if cols:
        for g, v in zip(cols[0], cols[2], strict=True):
            out[g].append(v)
    return {g: np.asarray(v, dtype=float) for g, v in out.items()}


@dataclass(frozen=True)
class Quantiles:
    p50: float
    p95: float
    p99: float
    events: int
    devices: int


def event_quantiles(
    ch: CHClient,
    metric: Metric,
    filters: dict[Dimension, str],
    start: datetime,
    end: datetime,
    group_by: Dimension | None = None,
    exclude: dict[Dimension, str] | None = None,
) -> dict[str, Quantiles]:
    """Event-level P50/P95/P99 from the t-digest rollup, grouped by a dimension."""
    params: dict[str, object] = {"start": _naive_utc(start), "end": _naive_utc(end)}
    group_col = Dimension(group_by).value if group_by else "''"
    sql = f"""
        SELECT {group_col} AS g,
               quantilesTDigestMerge(0.5, 0.95, 0.99)({Metric(metric).value}_q) AS q,
               sum(events) AS events,
               uniqMerge(devices) AS devices
        FROM pulsegrid.metrics_5m
        WHERE {_where(filters, params, exclude)}
        GROUP BY g
    """
    out = {}
    for g, q, events, devices in ch.query(sql, parameters=params).result_rows:
        out[g] = Quantiles(float(q[0]), float(q[1]), float(q[2]), int(events), int(devices))
    return out


def timeseries(
    ch: CHClient,
    metric: Metric,
    filters: dict[Dimension, str],
    start: datetime,
    end: datetime,
    step_seconds: int,
    group_by: Dimension | None = None,
) -> list[tuple[datetime, str, Quantiles]]:
    params: dict[str, object] = {"start": _naive_utc(start), "end": _naive_utc(end), "step": step_seconds}
    group_col = Dimension(group_by).value if group_by else "''"
    sql = f"""
        SELECT toStartOfInterval(bucket, toIntervalSecond({{step:UInt32}})) AS t,
               {group_col} AS g,
               quantilesTDigestMerge(0.5, 0.95, 0.99)({Metric(metric).value}_q) AS q,
               sum(events) AS events,
               uniqMerge(devices) AS devices
        FROM pulsegrid.metrics_5m
        WHERE {_where(filters, params)}
        GROUP BY t, g
        ORDER BY t, g
    """
    rows = ch.query(sql, parameters=params).result_rows
    return [
        (t.replace(tzinfo=UTC), g, Quantiles(float(q[0]), float(q[1]), float(q[2]), int(e), int(d)))
        for t, g, q, e, d in rows
    ]


@dataclass(frozen=True)
class DeviceFrame:
    """Per-device means of every metric for one cohort over one window."""

    device_model: np.ndarray  # dtype=object
    region: np.ndarray  # dtype=object
    values: dict[Metric, np.ndarray]

    def __len__(self) -> int:
        return int(self.device_model.size)

    def _mask(self, slice_: dict[str, str]) -> np.ndarray:
        mask = np.ones(len(self), dtype=bool)
        for dim, value in slice_.items():
            col = self.device_model if dim == Dimension.device_model else self.region
            mask &= col == value
        return mask

    def select(self, metric: Metric, slice_: dict[str, str], exclude: dict[str, str] | None = None) -> np.ndarray:
        """Device means in `slice_`, optionally without the devices of the `exclude` slice."""
        mask = self._mask(slice_)
        if exclude:
            mask &= ~self._mask(exclude)
        return self.values[metric][mask]


def device_frame(ch: CHClient, filters: dict[Dimension, str], start: datetime, end: datetime) -> DeviceFrame:
    """One query: per-device means of all metrics, with the device's model and region."""
    params: dict[str, object] = {"start": _naive_utc(start), "end": _naive_utc(end)}
    means = ", ".join(f"sum({m.value}_sum) / sum(n) AS {m.value}" for m in Metric)
    sql = f"""
        SELECT device_id, any(device_model) AS device_model, any(region) AS region, {means}
        FROM pulsegrid.device_metrics_5m
        WHERE {_where(filters, params)}
        GROUP BY device_id
    """
    cols = ch.query(sql, parameters=params).result_columns
    if not cols:
        empty = np.empty(0, dtype=object)
        return DeviceFrame(empty, empty, {m: np.empty(0) for m in Metric})
    return DeviceFrame(
        device_model=np.asarray(cols[1], dtype=object),
        region=np.asarray(cols[2], dtype=object),
        values={m: np.asarray(cols[3 + i], dtype=float) for i, m in enumerate(Metric)},
    )
