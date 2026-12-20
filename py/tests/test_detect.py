from datetime import UTC, datetime

import numpy as np

from pulsegrid.common.metrics import Metric
from pulsegrid.common.models import Release
from pulsegrid.common.queries import DeviceFrame
from pulsegrid.engine.detect import apply_fdr, build_tests, explain_away

RNG = np.random.default_rng(11)
MODELS = ["Phone16-Pro", "Phone16", "PhoneSE"]
REGIONS = ["us-east", "eu-west"]

RELEASE = Release(
    id=1,
    name="OS 18.2.0",
    dimension="os_version",
    version="18.2.0",
    baseline_version="18.1.0",
    status="rolling_out",
    rollout_started_at=datetime(2026, 12, 1, tzinfo=UTC),
)


def frame(n: int, faulty_model: str | None = None, mult: float = 1.0) -> DeviceFrame:
    model = RNG.choice(MODELS, n).astype(object)
    region = RNG.choice(REGIONS, n).astype(object)
    values = {m: 4.0 * RNG.lognormal(0, 0.25, n) for m in Metric}
    if faulty_model:
        values[Metric.battery_drain_pct_hr] = np.where(
            model == faulty_model, values[Metric.battery_drain_pct_hr] * mult, values[Metric.battery_drain_pct_hr]
        )
    return DeviceFrame(model, region, values)


def test_slice_specific_fault_is_found_in_its_slice_only():
    base, cand = frame(12000), frame(6000, faulty_model="Phone16-Pro", mult=1.25)
    tests = build_tests(RELEASE, base, cand, 500)
    # 1 overall + 3 models + 2 regions = 6 slices, x 5 metrics
    assert len(tests) == 30
    apply_fdr(tests, 0.01, 0.10)
    breaches = [(t.metric, t.slice) for t in tests if t.breach]
    # The fault is diluted fleet-wide (~1/3 of devices x 25% < 10%), so only the slice breaches.
    assert breaches == [(Metric.battery_drain_pct_hr, {"device_model": "Phone16-Pro"})]


def test_no_fault_no_breach():
    tests = build_tests(RELEASE, frame(12000), frame(6000), 500)
    apply_fdr(tests, 0.01, 0.10)
    assert not any(t.breach for t in tests)


def test_gated_tests_are_excluded_from_fdr():
    tests = build_tests(RELEASE, frame(800), frame(300), 500)
    assert all(t.result.gated for t in tests)
    apply_fdr(tests, 0.01, 0.10)
    assert all(t.q_value == 1.0 and not t.breach for t in tests)


def test_confounded_region_breach_is_explained_away():
    """Phone16-Pro devices all sit in us-west, so a Phone16-Pro fault also
    breaches us-west marginally. The residual test must attribute it."""

    def skewed(n: int, mult: float) -> DeviceFrame:
        model = RNG.choice(MODELS, n).astype(object)
        region = np.where(model == "Phone16-Pro", "us-west", RNG.choice(REGIONS, n)).astype(object)
        values = {m: 4.0 * RNG.lognormal(0, 0.25, n) for m in Metric}
        values[Metric.battery_drain_pct_hr] = np.where(
            model == "Phone16-Pro", values[Metric.battery_drain_pct_hr] * mult, values[Metric.battery_drain_pct_hr]
        )
        return DeviceFrame(model, region, values)

    base, cand = skewed(15000, 1.0), skewed(7500, 1.4)
    tests = build_tests(RELEASE, base, cand, 500)
    apply_fdr(tests, 0.01, 0.10)
    assert {"region": "us-west"} in [t.slice for t in tests if t.breach]  # the echo exists marginally

    explain_away(tests, base, cand, 0.01, 0.10, 500)
    kept = [t for t in tests if t.breach]  # fleet-level echo is explained too
    assert [(t.metric, t.slice) for t in kept] == [(Metric.battery_drain_pct_hr, {"device_model": "Phone16-Pro"})]
    echo = next(t for t in tests if t.slice == {"region": "us-west"} and t.metric == Metric.battery_drain_pct_hr)
    assert echo.explained_by == kept[0].fingerprint


def test_independent_slices_are_both_kept():
    """Two unrelated faults (PhoneSE, and eu-west on other models) each get their own breach."""
    models = ["Phone16-Pro", "Phone16", "Phone15-Pro", "Phone15", "Phone14", "PhoneSE"]
    regions = ["us-east", "us-west", "eu-west", "ap-south"]

    def frame2(n: int, fault: bool) -> DeviceFrame:
        model = RNG.choice(models, n, p=[0.2, 0.2, 0.15, 0.2, 0.15, 0.1]).astype(object)
        region = RNG.choice(regions, n, p=[0.3, 0.2, 0.25, 0.25]).astype(object)
        v = 4.0 * RNG.lognormal(0, 0.25, n)
        if fault:
            v = np.where(model == "PhoneSE", v * 1.5, v)
            v = np.where((region == "eu-west") & (model != "PhoneSE"), v * 1.3, v)
        values = {m: 4.0 * RNG.lognormal(0, 0.25, n) for m in Metric}
        values[Metric.battery_drain_pct_hr] = v
        return DeviceFrame(model, region, values)

    base, cand = frame2(30000, False), frame2(15000, True)
    tests = build_tests(RELEASE, base, cand, 500)
    apply_fdr(tests, 0.01, 0.10)
    explain_away(tests, base, cand, 0.01, 0.10, 500)
    kept = [t.slice for t in tests if t.breach]
    assert {"device_model": "PhoneSE"} in kept
    assert {"region": "eu-west"} in kept
    assert {} not in kept  # the fleet breach (if any) is an echo of these slices


def test_fleet_wide_fault_is_kept_and_explains_its_slices():
    base, cand = frame(12000), frame(6000)
    cand.values[Metric.cold_launch_ms] *= 1.3  # every device regresses
    tests = build_tests(RELEASE, base, cand, 500)
    apply_fdr(tests, 0.01, 0.10)
    explain_away(tests, base, cand, 0.01, 0.10, 500)
    kept = [(t.metric, t.slice) for t in tests if t.breach]
    assert kept == [(Metric.cold_launch_ms, {})]
    fleet_fp = next(t.fingerprint for t in tests if t.breach)
    assert all(t.explained_by == fleet_fp for t in tests if t.metric == Metric.cold_launch_ms and t.slice)
