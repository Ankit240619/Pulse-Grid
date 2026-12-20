"""Pydantic models shared across services (API responses, Kafka events)."""

from datetime import datetime

from pydantic import BaseModel, Field

from pulsegrid.common.metrics import Metric


class Release(BaseModel):
    id: int
    name: str
    dimension: str
    version: str
    baseline_version: str
    status: str
    rollout_started_at: datetime


class SliceStats(BaseModel):
    """Statistics for one candidate-vs-baseline test on one slice."""

    slice: dict[str, str] = Field(description="Extra filters beyond the release, e.g. {'device_model': 'X'}")
    n_base: int
    n_cand: int
    baseline_value: float
    candidate_value: float
    effect_pct: float
    effect_r: float
    p_value: float
    q_value: float


class RegressionDetected(BaseModel):
    """Payload of the regressions.detected Kafka topic (key = fingerprint)."""

    fingerprint: str
    release_id: int
    release_dimension: str
    candidate_version: str
    baseline_version: str
    metric: Metric
    stats: SliceStats
    window_start: datetime
    window_end: datetime
    consecutive_breaches: int
    detected_at: datetime
