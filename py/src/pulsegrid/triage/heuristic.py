"""Deterministic commit scorer: the fallback when Claude is unavailable.

Scores each commit by how well its text, components, and files match the
symptoms of the regressed metric and the affected slice. Reproducible and
free, but it only sees keywords; it cannot reason about what a change does.
"""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pulsegrid.common.metrics import Metric

SIGNALS: dict[Metric, dict[str, list[str]]] = {
    Metric.battery_drain_pct_hr: {
        "keywords": [
            "wakelock",
            "wake lock",
            "poll",
            "polling",
            "background",
            "location",
            "gps",
            "sync",
            "power",
            "battery",
            "interval",
            "timer",
            "sensor",
            "radio",
        ],
        "components": ["location", "background-sync", "power", "scheduler", "networking"],
    },
    Metric.cpu_wakeups_min: {
        "keywords": [
            "wakelock",
            "wake lock",
            "alarm",
            "timer",
            "poll",
            "polling",
            "background",
            "sync",
            "scheduler",
            "interval",
            "job",
        ],
        "components": ["background-sync", "scheduler", "location", "kernel"],
    },
    Metric.cold_launch_ms: {
        "keywords": [
            "startup",
            "launch",
            "init",
            "initialise",
            "initialize",
            "oncreate",
            "main thread",
            "eager",
            "bootstrap",
            "splash",
            "cold start",
        ],
        "components": ["startup", "analytics"],
    },
    Metric.ui_hang_count: {
        "keywords": ["main thread", "ui", "render", "layout", "lock", "synchronous", "blocking", "jank"],
        "components": ["ui", "feed"],
    },
    Metric.thermal_state: {
        "keywords": ["thermal", "cpu", "gpu", "power", "performance", "boost", "polling", "wakelock"],
        "components": ["power", "kernel", "camera", "location"],
    },
}


@dataclass(frozen=True)
class Suspect:
    sha: str
    title: str
    confidence: float
    rationale: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "sha": self.sha,
            "title": self.title,
            "confidence": round(self.confidence, 3),
            "rationale": self.rationale,
        }


def _words(text: str) -> str:
    return " " + re.sub(r"[^a-z0-9]+", " ", text.lower()) + " "


def score_commits(
    commits: list[dict[str, Any]], metric: Metric, slice_: dict[str, str], now: datetime | None = None, top: int = 3
) -> list[Suspect]:
    now = now or datetime.now(UTC)
    sig = SIGNALS[metric]
    scored: list[tuple[float, dict[str, Any], list[str]]] = []
    for c in commits:
        title, body = _words(c["title"]), _words(c.get("body", ""))
        files = _words(" ".join(c.get("files_changed", [])))
        reasons, score = [], 0.0

        hits = [k for k in sig["keywords"] if _words(k) in title + body + files]
        if hits:
            score += sum(2.0 if _words(k) in title else 1.0 for k in hits)
            reasons.append("symptom keywords: " + ", ".join(hits))
        comp = sorted(set(c.get("components", [])) & set(sig["components"]))
        if comp:
            score += 3.0 * len(comp)
            reasons.append("components: " + ", ".join(comp))
        for value in slice_.values():
            variants = {value.lower(), value.lower().split("-")[-1]}
            if any(_words(v) in title + body for v in variants if len(v) > 2):
                score += 4.0
                reasons.append(f"mentions affected slice '{value}'")
        if score > 0:
            age_days = max((now - c["committed_at"]).total_seconds() / 86400, 0.0)
            score += 1.0 / (1.0 + age_days)  # tie-break toward recent changes
            scored.append((score, c, reasons))

    scored.sort(key=lambda x: x[0], reverse=True)
    total = sum(s for s, _, _ in scored) or 1.0
    return [Suspect(c["sha"].strip(), c["title"], s / total, "; ".join(r)) for s, c, r in scored[:top]]
