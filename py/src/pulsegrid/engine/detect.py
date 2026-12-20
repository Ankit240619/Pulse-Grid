"""Pure detection logic: build tests, apply FDR, decide breaches. No I/O."""

from dataclasses import dataclass, field

from pulsegrid.common.fingerprint import fingerprint
from pulsegrid.common.metrics import SLICE_DIMENSIONS, Dimension, Metric
from pulsegrid.common.models import Release
from pulsegrid.common.queries import DeviceFrame
from pulsegrid.common.stats import TestResult, bh_adjust, compare, is_breach


@dataclass
class Test:
    release: Release
    metric: Metric
    slice: dict[str, str]
    result: TestResult
    fingerprint: str
    q_value: float = 1.0
    breach: bool = False
    consecutive: int = field(default=0)
    explained_by: str | None = None  # fingerprint of the slice that explains this breach


def slices_for(base: DeviceFrame, cand: DeviceFrame) -> list[dict[str, str]]:
    """The whole cohort, plus one slice per device_model and per region value."""
    out: list[dict[str, str]] = [{}]
    for dim in SLICE_DIMENSIONS:
        col = "device_model" if dim == Dimension.device_model else "region"
        values = set(getattr(base, col)) | set(getattr(cand, col))
        out.extend({dim.value: v} for v in sorted(values))
    return out


def build_tests(release: Release, base: DeviceFrame, cand: DeviceFrame, min_devices: int) -> list[Test]:
    tests = []
    for sl in slices_for(base, cand):
        for metric in Metric:
            res = compare(base.select(metric, sl), cand.select(metric, sl), metric, min_devices)
            fp = fingerprint(release.dimension, release.version, metric.value, sl)
            tests.append(Test(release, metric, sl, res, fp))
    return tests


def apply_fdr(tests: list[Test], alpha: float, min_effect: float) -> None:
    """Benjamini-Hochberg across every non-gated test in the run, then flag breaches."""
    tested = [t for t in tests if not t.result.gated]
    for t, q in zip(tested, bh_adjust([t.result.p_value for t in tested]), strict=True):
        t.q_value = q
        t.breach = is_breach(q, t.result.effect_pct, alpha, min_effect)


FLEET_WIDE_SHARE = 0.8  # same rule the triage blast-radius classification uses


def _still_breaches(
    t: Test, k: Test, base: DeviceFrame, cand: DeviceFrame, alpha: float, min_effect: float, min_devices: int
) -> bool:
    """Does `t` still breach once the devices of slice `k` are removed?"""
    r = compare(
        base.select(t.metric, t.slice, exclude=k.slice),
        cand.select(t.metric, t.slice, exclude=k.slice),
        t.metric,
        min_devices,
    )
    return not r.gated and r.p_value < alpha and r.effect_pct >= min_effect


def _is_fleet_wide(fleet: Test, slices: list[Test]) -> bool:
    """Breaching groups cover most candidate devices in every slice dimension."""
    total = fleet.result.n_cand or 1
    return all(
        sum(t.result.n_cand for t in slices if dim.value in t.slice) / total >= FLEET_WIDE_SHARE
        for dim in SLICE_DIMENSIONS
    )


def explain_away(
    tests: list[Test], base: DeviceFrame, cand: DeviceFrame, alpha: float, min_effect: float, min_devices: int
) -> None:
    """Drop breaches that are only an echo of another breach.

    A fault on one device model also shifts every region that model ships in,
    and the fleet as a whole, by a diluted amount. Testing each slice on its
    own (marginally) would file those echoes as separate regressions.
    Attribution works per release and metric:

    - Fleet level: if breaching groups cover >= 80% of candidate devices in
      every slice dimension, the fault is fleet-wide. The fleet breach is
      kept and explains every slice. Triage would attach them to the fleet
      ticket anyway; suppressing them here avoids racing it. Otherwise the
      fleet breach is an echo of its strongest slice.
    - Slices: taken strongest first (by rank-biserial r), each re-tested
      without the devices of every already-kept slice. A breach that
      disappears is explained by that slice, e.g. a region whose only
      problem is the faulty model shipping there.
    """
    by_metric: dict[Metric, list[Test]] = {}
    for t in tests:
        if t.breach:
            by_metric.setdefault(t.metric, []).append(t)
    args = (base, cand, alpha, min_effect, min_devices)
    for ts in by_metric.values():
        fleet = next((t for t in ts if not t.slice), None)
        slices = sorted((t for t in ts if t.slice), key=lambda t: (-t.result.effect_r, t.q_value))
        if fleet is not None and slices:
            if _is_fleet_wide(fleet, slices):
                for t in slices:
                    t.breach, t.explained_by = False, fleet.fingerprint
                continue
            fleet.breach, fleet.explained_by = False, slices[0].fingerprint
        kept: list[Test] = []
        for t in slices:
            k = next((k for k in kept if not _still_breaches(t, k, *args)), None)
            if k is not None:
                t.breach, t.explained_by = False, k.fingerprint
            else:
                kept.append(t)
