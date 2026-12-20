"""Statistics for release regression detection.

The unit of analysis is the device, not the event. A device emits hundreds of
samples per window; treating them as independent would shrink p-values far
below their true value (pseudo-replication). Each device contributes one
value: its mean over the window.
"""

from dataclasses import dataclass

import numpy as np
from scipy import stats

from pulsegrid.common.metrics import SPECS, Metric


@dataclass(frozen=True)
class TestResult:
    n_base: int
    n_cand: int
    gated: bool  # True if either cohort is below the minimum sample gate
    p_value: float  # one-sided Mann-Whitney U (candidate > baseline); 1.0 if gated
    effect_pct: float  # relative change of the metric's center, candidate vs baseline
    effect_r: float  # rank-biserial correlation in [-1, 1]; > 0 means candidate is worse
    baseline_value: float
    candidate_value: float


def center(values: np.ndarray, metric: Metric) -> float:
    if values.size == 0:
        return float("nan")
    return float(np.median(values) if SPECS[metric].center == "median" else np.mean(values))


def relative_effect(base_center: float, cand_center: float, metric: Metric) -> float:
    return (cand_center - base_center) / max(base_center, SPECS[metric].floor)


def compare(base: np.ndarray, cand: np.ndarray, metric: Metric, min_devices: int) -> TestResult:
    """Test whether candidate devices are worse than baseline devices."""
    base = np.asarray(base, dtype=float).ravel()
    cand = np.asarray(cand, dtype=float).ravel()
    n_b, n_c = int(base.size), int(cand.size)
    b_c, c_c = center(base, metric), center(cand, metric)
    effect = relative_effect(b_c, c_c, metric) if n_b and n_c else float("nan")

    if n_b < min_devices or n_c < min_devices:
        return TestResult(n_b, n_c, True, 1.0, effect, float("nan"), b_c, c_c)

    res = stats.mannwhitneyu(cand, base, alternative="greater", method="asymptotic")
    # U counts (candidate, baseline) pairs where the candidate is larger
    # (ties count half), so U / (n_c * n_b) is P(candidate > baseline).
    r = 2.0 * float(res.statistic) / (n_c * n_b) - 1.0
    return TestResult(n_b, n_c, False, float(res.pvalue), effect, r, b_c, c_c)


def bh_adjust(p_values: list[float]) -> list[float]:
    """Benjamini-Hochberg adjusted p-values (q-values)."""
    if not p_values:
        return []
    return [float(q) for q in stats.false_discovery_control(np.asarray(p_values), method="bh")]


def is_breach(q_value: float, effect_pct: float, alpha: float, min_effect: float) -> bool:
    """Statistically AND practically significant degradation."""
    return q_value < alpha and effect_pct >= min_effect
