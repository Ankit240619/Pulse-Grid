#!/usr/bin/env python3
"""Generate PulseGrid's provisioned Grafana dashboards.

Usage: python3 scripts/gen_dashboards.py   (writes deploy/grafana/dashboards/*.json)
"""

import json
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "deploy" / "grafana" / "dashboards"
CH = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
PROM = {"type": "prometheus", "uid": "prometheus"}
PG = {"type": "grafana-postgresql-datasource", "uid": "postgres"}
METRICS = ["battery_drain_pct_hr", "cpu_wakeups_min", "cold_launch_ms", "ui_hang_count", "thermal_state"]


class Layout:
    def __init__(self) -> None:
        self.x = self.y = 0
        self.row_h = 0
        self.next_id = 1

    def place(self, w: int, h: int) -> dict:
        if self.x + w > 24:
            self.x, self.y = 0, self.y + self.row_h
            self.row_h = 0
        pos = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.x += w
        self.row_h = max(self.row_h, h)
        return pos


def panel(layout: Layout, title: str, ds: dict, targets: list[dict], kind: str = "timeseries", w: int = 12,
          h: int = 8, unit: str | None = None, description: str = "", options: dict | None = None) -> dict:
    p = {
        "id": layout.next_id, "type": kind, "title": title, "description": description, "datasource": ds,
        "gridPos": layout.place(w, h), "targets": [{**t, "datasource": ds, "refId": chr(65 + i)}
                                                    for i, t in enumerate(targets)],
        "fieldConfig": {"defaults": {"unit": unit} if unit else {}, "overrides": []},
        "options": options or {},
    }
    layout.next_id += 1
    return p


def ch(sql: str, fmt: int = 0) -> dict:
    # format: 0 = time series, 1 = table
    return {"rawSql": " ".join(sql.split()), "format": fmt, "queryType": "sql", "editorType": "sql"}


def prom(expr: str, legend: str = "") -> dict:
    return {"expr": expr, "legendFormat": legend}


def pg(sql: str, fmt: str = "table") -> dict:
    return {"rawSql": " ".join(sql.split()), "format": fmt, "rawQuery": True, "editorMode": "code"}


def dashboard(uid: str, title: str, panels: list[dict], variables: list[dict] | None = None,
              refresh: str = "30s", time_from: str = "now-3h") -> dict:
    return {
        "uid": uid, "title": title, "tags": ["pulsegrid"], "timezone": "utc", "schemaVersion": 39,
        "refresh": refresh, "time": {"from": time_from, "to": "now"},
        "templating": {"list": variables or []}, "panels": panels, "editable": True,
    }


def fleet() -> dict:
    L = Layout()
    metric_var = {
        "name": "metric", "label": "Metric", "type": "custom", "query": ",".join(METRICS),
        "current": {"text": METRICS[0], "value": METRICS[0]},
        "options": [{"text": m, "value": m, "selected": i == 0} for i, m in enumerate(METRICS)],
    }
    q = "quantilesTDigestMerge(0.5, 0.95, 0.99)(${metric}_q)"
    panels = [
        panel(L, "Fleet P50 / P95 / P99 of $metric", CH, [ch(f"""
            SELECT $__timeInterval(bucket) AS time, {q}[1] AS p50, {q}[2] AS p95, {q}[3] AS p99
            FROM pulsegrid.metrics_5m WHERE $__timeFilter(bucket) GROUP BY time ORDER BY time""")], w=24),
        panel(L, "P95 of $metric by OS version", CH, [ch(f"""
            SELECT $__timeInterval(bucket) AS time, os_version, {q}[2] AS p95
            FROM pulsegrid.metrics_5m WHERE $__timeFilter(bucket) GROUP BY time, os_version ORDER BY time""")]),
        panel(L, "P95 of $metric by device model (OS 18.2.0 candidate)", CH, [ch(f"""
            SELECT $__timeInterval(bucket) AS time, device_model, {q}[2] AS p95
            FROM pulsegrid.metrics_5m WHERE $__timeFilter(bucket) AND os_version = '18.2.0'
            GROUP BY time, device_model ORDER BY time""")]),
        panel(L, "P95 of $metric by app version", CH, [ch(f"""
            SELECT $__timeInterval(bucket) AS time, app_version, {q}[2] AS p95
            FROM pulsegrid.metrics_5m WHERE $__timeFilter(bucket) GROUP BY time, app_version ORDER BY time""")]),
        panel(L, "Reporting devices and events per 5 min", CH, [ch("""
            SELECT bucket AS time, uniqMerge(devices) AS devices, sum(events) AS events
            FROM pulsegrid.metrics_5m WHERE $__timeFilter(bucket) GROUP BY time ORDER BY time""")]),
        panel(L, "Late events backfilled (share of rows, by event-time hour)", CH, [ch("""
            SELECT toStartOfHour(event_time) AS time, avg(is_late) AS late_share
            FROM pulsegrid.telemetry_raw WHERE $__timeFilter(event_time) GROUP BY time ORDER BY time""")],
              unit="percentunit", w=24, h=6),
    ]
    return dashboard("pulsegrid-fleet", "PulseGrid / Fleet Health", panels, [metric_var])


def pipeline() -> dict:
    L = Layout()
    panels = [
        panel(L, "Ingest requests/s by status", PROM, [prom(
            "sum by (code) (rate(pulsegrid_gateway_request_duration_seconds_count[1m]))", "{{code}}")], unit="reqps"),
        panel(L, "Gateway latency", PROM, [
            prom("histogram_quantile(0.50, sum by (le) (rate(pulsegrid_gateway_request_duration_seconds_bucket[5m])))",
                 "p50"),
            prom("histogram_quantile(0.99, sum by (le) (rate(pulsegrid_gateway_request_duration_seconds_bucket[5m])))",
                 "p99")], unit="s"),
        panel(L, "Events/s accepted vs rejected", PROM, [prom(
            "sum by (result) (rate(pulsegrid_gateway_events_total[1m]))", "{{result}}")], unit="ops", w=8),
        panel(L, "DLQ records/s by failing field", PROM, [prom(
            "sum by (field) (rate(pulsegrid_gateway_dlq_total[5m]))", "{{field}}")], unit="ops", w=8),
        panel(L, "Rate-limited (429) requests/s", PROM, [prom(
            "rate(pulsegrid_gateway_rate_limited_total[1m])", "429/s")], unit="reqps", w=8),
        panel(L, "Stream processor outcomes/s", PROM, [prom(
            "sum by (result) (rate(pulsegrid_streamproc_records_total[1m]))", "{{result}}")], unit="ops"),
        panel(L, "Consumer lag (records)", PROM, [prom(
            "sum by (topic) (pulsegrid_streamproc_consumer_lag)", "{{topic}}")]),
        panel(L, "Rows per ClickHouse insert (avg)", PROM, [prom(
            "rate(pulsegrid_streamproc_flush_rows_sum[5m]) / rate(pulsegrid_streamproc_flush_rows_count[5m])",
            "rows/insert")], w=8),
        panel(L, "Flush protocol duration p95", PROM, [prom(
            "histogram_quantile(0.95, sum by (le) (rate(pulsegrid_streamproc_flush_duration_seconds_bucket[5m])))",
            "p95")], unit="s", w=8),
        panel(L, "Engine tests (last run)", PROM, [prom("pulsegrid_engine_tests", "{{kind}}")], w=8),
        panel(L, "Triage outcomes", PROM, [prom("sum by (outcome) (increase(pulsegrid_triage_events_total[15m]))",
                                                "{{outcome}}")], w=12),
        panel(L, "Simulator: events sent/s by kind", PROM, [prom(
            "sum by (kind) (rate(pulsegrid_sim_events_total[1m]))", "{{kind}}")], unit="ops", w=12),
    ]
    return dashboard("pulsegrid-pipeline", "PulseGrid / Pipeline Health", panels, refresh="10s", time_from="now-1h")


def regressions() -> dict:
    L = Layout()
    panels = [
        panel(L, "Open regressions", PG, [pg("""
            SELECT r.name AS release, g.metric,
                   COALESCE(NULLIF((SELECT string_agg(key || '=' || value, ', ') FROM jsonb_each_text(g.slice)), ''),
                            'fleet') AS slice,
                   round((100 * g.effect_pct)::numeric, 1) AS "effect %", g.q_value AS q,
                   g.n_cand AS "candidate devices", g.blast_radius->>'classification' AS blast_radius,
                   g.suspects->0->>'title' AS top_suspect, g.triage_mode, g.detection_count AS detections,
                   g.issue_url, g.last_detected_at
            FROM regressions g JOIN releases r ON r.id = g.release_id
            WHERE g.status = 'open' AND g.parent_id IS NULL ORDER BY g.last_detected_at DESC""")],
              kind="table", w=24, h=9),
        panel(L, "Engine runs: tests and breaches per window", PG, [pg("""
            SELECT window_end AS time, tests, skipped AS gated, breaches, emitted
            FROM engine_runs WHERE $__timeFilter(window_end) ORDER BY 1""", fmt="time_series")], w=24),
        panel(L, "Effect size history of open regressions", PG, [pg("""
            SELECT o.window_end AS time, g.metric || ' ' || COALESCE(g.slice->>'device_model', g.slice->>'region',
                   'fleet') AS metric, 100 * o.effect_pct AS value
            FROM regression_observations o JOIN regressions g ON g.id = o.regression_id
            WHERE $__timeFilter(o.window_end) AND g.status = 'open' ORDER BY 1""", fmt="time_series")],
              unit="percent", w=24),
    ]
    return dashboard("pulsegrid-regressions", "PulseGrid / Regressions", panels, time_from="now-6h")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for name, d in {"fleet-health": fleet(), "pipeline": pipeline(), "regressions": regressions()}.items():
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
        print("wrote", OUT / f"{name}.json")
