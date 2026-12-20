import numpy as np
import pytest

from pulsegrid.common.fingerprint import canonical_slice, fingerprint
from pulsegrid.common.metrics import Metric
from pulsegrid.common.stats import bh_adjust, compare, is_breach

RNG = np.random.default_rng(7)


def devices(n: int, scale: float = 1.0) -> np.ndarray:
    """Per-device means: lognormal spread across devices, like the simulator."""
    return 4.0 * scale * RNG.lognormal(0, 0.25, n)


def test_detects_25pct_battery_regression():
    r = compare(devices(3000), devices(1500, 1.25), Metric.battery_drain_pct_hr, 500)
    assert not r.gated
    assert r.p_value < 1e-10
    assert 0.20 < r.effect_pct < 0.30
    assert r.effect_r > 0.2  # candidate clearly worse
    assert is_breach(r.p_value, r.effect_pct, 0.01, 0.10)


def test_improvement_is_not_a_regression():
    r = compare(devices(3000), devices(1500, 0.8), Metric.battery_drain_pct_hr, 500)
    assert r.p_value > 0.5
    assert r.effect_pct < 0
    assert r.effect_r < 0


def test_small_but_significant_shift_is_not_practical():
    # +4% with big samples: statistically significant, practically irrelevant.
    r = compare(devices(20000), devices(20000, 1.04), Metric.battery_drain_pct_hr, 500)
    assert r.p_value < 0.01
    assert not is_breach(r.p_value, r.effect_pct, 0.01, 0.10)


def test_sample_gate():
    r = compare(devices(3000), devices(499, 2.0), Metric.battery_drain_pct_hr, 500)
    assert r.gated and r.p_value == 1.0
    assert not compare(devices(3000), devices(500, 2.0), Metric.battery_drain_pct_hr, 500).gated


def test_zero_baseline_guard_for_count_metrics():
    base = np.zeros(1000)
    cand = np.full(1000, 0.02)
    r = compare(base, cand, Metric.ui_hang_count, 500)
    # Relative to the 0.05 floor, not to zero: +40%, not infinity.
    assert r.effect_pct == pytest.approx(0.4)


def test_false_alarm_rate_under_null_with_bh():
    """Under the global null, P(any breach in a run) must stay near or below alpha."""
    runs, tests_per_run, alarms = 300, 30, 0
    for _ in range(runs):
        ps, effects = [], []
        for _ in range(tests_per_run):
            r = compare(devices(800), devices(600), Metric.battery_drain_pct_hr, 500)
            ps.append(r.p_value)
            effects.append(r.effect_pct)
        qs = bh_adjust(ps)
        # Statistical significance alone (ignoring the effect-size guard).
        alarms += any(q < 0.01 for q in qs)
    assert alarms / runs <= 0.03


def test_bh_matches_known_values():
    qs = bh_adjust([0.01, 0.04, 0.03, 0.005])
    assert qs == pytest.approx([0.02, 0.04, 0.04, 0.02])
    assert bh_adjust([]) == []


def test_fingerprint_is_stable_and_specific():
    a = fingerprint("os_version", "18.2.0", "battery_drain_pct_hr", {"device_model": "X", "region": "r"})
    b = fingerprint("os_version", "18.2.0", "battery_drain_pct_hr", {"region": "r", "device_model": "X"})
    assert a == b and len(a) == 64
    assert a != fingerprint("os_version", "18.2.0", "cpu_wakeups_min", {"device_model": "X", "region": "r"})
    assert a != fingerprint("app_version", "18.2.0", "battery_drain_pct_hr", {"device_model": "X", "region": "r"})
    assert canonical_slice({"b": "2", "a": "1"}) == '{"a":"1","b":"2"}'
