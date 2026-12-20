"""Telemetry metrics and how each one is compared.

Every metric here is "higher is worse", so regressions are tested one-sided.
Count-like metrics have a median near zero, which makes a relative change in
medians meaningless; they are compared on means with a floor on the baseline.
"""

from dataclasses import dataclass
from enum import StrEnum


class Metric(StrEnum):
    battery_drain_pct_hr = "battery_drain_pct_hr"
    cpu_wakeups_min = "cpu_wakeups_min"
    cold_launch_ms = "cold_launch_ms"
    ui_hang_count = "ui_hang_count"
    thermal_state = "thermal_state"


@dataclass(frozen=True)
class MetricSpec:
    unit: str
    center: str  # "median" or "mean" of per-device means
    floor: float  # minimum baseline used as the denominator of the relative effect


SPECS: dict[Metric, MetricSpec] = {
    Metric.battery_drain_pct_hr: MetricSpec("%/hr", "median", 0.01),
    Metric.cpu_wakeups_min: MetricSpec("wakeups/min", "median", 0.5),
    Metric.cold_launch_ms: MetricSpec("ms", "median", 1.0),
    Metric.ui_hang_count: MetricSpec("hangs/sample", "mean", 0.05),
    Metric.thermal_state: MetricSpec("level (0-3)", "mean", 0.05),
}


class Dimension(StrEnum):
    device_model = "device_model"
    region = "region"
    app_version = "app_version"
    os_version = "os_version"


# Dimensions the engine slices candidate releases by.
SLICE_DIMENSIONS = (Dimension.device_model, Dimension.region)
