"""Deterministic blast-radius classification via the analytics compare API.

For each dimension other than the release's own:
- The marginal comparison says which groups look worse. Its share of
  candidate devices decides fleet-wide vs slice-specific.
- A residual comparison with the regressed slice's devices left out says
  which of those groups are independently affected. A group that is only
  worse because it contains devices of the regressed slice (for example a
  region where the faulty model ships) is an echo, labelled "explained".
"""

from typing import Any

import httpx

from pulsegrid.common.metrics import Dimension, Metric

FLEET_WIDE_SHARE = 0.8


def dimensions_for(release_dimension: str) -> list[Dimension]:
    return [
        d
        for d in (Dimension.device_model, Dimension.region, Dimension.app_version, Dimension.os_version)
        if d.value != release_dimension
    ]


def classify(dimensions: dict[str, dict[str, Any]]) -> str:
    if not dimensions:
        return "unknown"
    shares = [d["marginal_share"] for d in dimensions.values()]
    if min(shares) >= FLEET_WIDE_SHARE:
        return "fleet-wide"
    if max(shares) == 0:
        return "not-reproduced"  # the compare window no longer shows the breach
    return "slice-specific"


def summarize_dimension(marginal: dict[str, Any], residual: dict[str, Any] | None = None) -> dict[str, Any]:
    groups = marginal["groups"]
    total = sum(g["candidate"]["devices"] for g in groups) or 1
    independent = (
        {g["group"] for g in residual["groups"] if g["significant"]}
        if residual is not None
        else {g["group"] for g in groups if g["significant"]}
    )
    rows, affected, explained = [], [], []
    for g in groups:
        status = ""
        if g["significant"] and g["group"] in independent:
            status = "yes"
            affected.append(g)
        elif g["significant"]:
            status = "explained"
            explained.append(g)
        rows.append(
            {
                "group": g["group"],
                "delta_pct": g["delta_pct"],
                "q_value": g["q_value"],
                "candidate_devices": g["candidate"]["devices"],
                "baseline_devices": g["baseline"]["devices"],
                "significant": g["significant"],
                "gated": g["gated"],
                "status": status,
            }
        )
    share = lambda gs: round(sum(g["candidate"]["devices"] for g in gs) / total, 4)  # noqa: E731
    return {
        "affected_groups": [g["group"] for g in affected],
        "explained_groups": [g["group"] for g in explained],
        "affected_share": share(affected),
        "marginal_share": share(affected + explained),
        "groups": rows,
    }


def assess(
    api: httpx.Client, release_id: int, release_dimension: str, metric: Metric, slice_: dict[str, str] | None = None
) -> dict[str, Any]:
    slice_ = slice_ or {}
    exclude = [f"{k}:{v}" for k, v in sorted(slice_.items())]
    dims: dict[str, dict[str, Any]] = {}
    window: dict[str, Any] | None = None

    def get(group_by: str, excl: list[str]) -> dict[str, Any]:
        resp = api.get(
            "/v1/releases/compare",
            params={"release_id": release_id, "metric": metric.value, "group_by": group_by, "exclude": excl},
        )
        resp.raise_for_status()
        return resp.json()

    for dim in dimensions_for(release_dimension):
        marginal = get(dim.value, [])
        window = marginal["window"]
        # The slice's own dimension needs no residual: its groups are disjoint.
        residual = get(dim.value, exclude) if exclude and dim.value not in slice_ else None
        dims[dim.value] = summarize_dimension(marginal, residual)
    return {"classification": classify(dims), "window": window, "slice": slice_, "dimensions": dims}
