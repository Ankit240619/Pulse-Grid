"""Render and file the GitHub issue (or write it to disk in dry-run mode)."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from jinja2 import Environment, FileSystemLoader, StrictUndefined
from prometheus_client import Counter

from pulsegrid.common.fingerprint import slice_label
from pulsegrid.common.metrics import SPECS
from pulsegrid.common.models import RegressionDetected
from pulsegrid.common.settings import Settings
from pulsegrid.triage.heuristic import Suspect

ISSUES = Counter("pulsegrid_triage_issues_total", "Issues filed", ["target"])

_env = Environment(
    loader=FileSystemLoader(Path(__file__).parent / "templates"),
    undefined=StrictUndefined,
    trim_blocks=True,
    lstrip_blocks=True,
    autoescape=False,
)  # markdown, not HTML


@dataclass(frozen=True)
class FiledIssue:
    number: int | None
    url: str


def title(event: RegressionDetected, release_name: str) -> str:
    return (
        f"[PulseGrid] {event.metric.value} {100 * event.stats.effect_pct:+.1f}% in {release_name} "
        f"({slice_label(event.stats.slice)})"
    )


def render(
    s: Settings,
    event: RegressionDetected,
    release_name: str,
    regression_id: str,
    summary: str,
    suspects: list[Suspect],
    blast: dict[str, Any],
    mode: str,
) -> str:
    affected = "; ".join(
        f"{dim}: {', '.join(d['affected_groups'])}"
        for dim, d in blast.get("dimensions", {}).items()
        if d["affected_groups"]
    )
    rid, metric = event.release_id, event.metric.value
    rel_filter = f"{event.release_dimension}={event.candidate_version}"
    slice_q = "".join(f"&{k}={v}" for k, v in sorted(event.stats.slice.items()))
    links = {
        "compare_by_model": f"{s.public_api_url}/v1/releases/compare?release_id={rid}&metric={metric}"
        "&group_by=device_model",
        "compare_by_region": f"{s.public_api_url}/v1/releases/compare?release_id={rid}&metric={metric}&group_by=region",
        "timeseries": f"{s.public_api_url}/v1/metrics/timeseries?metric={metric}&{rel_filter}{slice_q}",
        "evidence": f"{s.public_api_url}/v1/regressions/{regression_id}/evidence",
        "grafana": f"{s.grafana_url}/d/pulsegrid-fleet",
    }
    return _env.get_template("issue.md.j2").render(
        event=event,
        st=event.stats,
        metric=metric,
        release_name=release_name,
        slice_label=slice_label(event.stats.slice),
        summary=summary,
        suspects=suspects,
        blast=blast,
        blast_affected=affected,
        unit=SPECS[event.metric].unit,
        center=SPECS[event.metric].center,
        alpha=s.alpha,
        min_effect=s.min_effect,
        links=links,
        mode=mode,
    )


def file_issue(s: Settings, gh: httpx.Client | None, event: RegressionDetected, title_: str, body: str) -> FiledIssue:
    if s.dry_run or not (s.github_token and s.github_repo) or gh is None:
        out = Path(s.out_dir)
        out.mkdir(parents=True, exist_ok=True)
        path = out / f"{event.fingerprint}.md"
        path.write_text(f"# {title_}\n\n{body}")
        ISSUES.labels("dry_run").inc()
        return FiledIssue(None, f"dry-run://{path}")

    labels = ["regression", "pulsegrid", f"metric:{event.metric.value}"]
    resp = gh.post(f"/repos/{s.github_repo}/issues", json={"title": title_, "body": body, "labels": labels})
    resp.raise_for_status()
    data = resp.json()
    ISSUES.labels("github").inc()
    return FiledIssue(data["number"], data["html_url"])


def github_client(s: Settings) -> httpx.Client | None:
    if not s.github_token:
        return None
    return httpx.Client(
        base_url="https://api.github.com",
        timeout=30,
        headers={
            "Authorization": f"Bearer {s.github_token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "pulsegrid-triage",
        },
    )


def attach_note(event: RegressionDetected) -> str:
    st = event.stats
    return (
        f"**Also detected:** `{event.metric.value}` {100 * st.effect_pct:+.1f}% on "
        f"{slice_label(st.slice)} ({st.n_cand:,} candidate vs {st.n_base:,} baseline devices, "
        f"q = {st.q_value:.1e}), window {event.window_start:%H:%M}-{event.window_end:%H:%M} UTC. "
        f"Attached to this issue as the same root cause (fingerprint `{event.fingerprint[:12]}`)."
    )


def comment(s: Settings, gh: httpx.Client | None, issue_url: str, issue_number: int | None, text: str) -> None:
    """Add a note to an already-filed issue (GitHub comment, or append in dry-run)."""
    if issue_url.startswith("dry-run://"):
        path = Path(issue_url.removeprefix("dry-run://"))
        if path.exists():
            with path.open("a") as f:
                f.write(f"\n\n---\n{text}\n")
        ISSUES.labels("dry_run_comment").inc()
        return
    if gh is None or issue_number is None:
        return
    resp = gh.post(f"/repos/{s.github_repo}/issues/{issue_number}/comments", json={"body": text})
    resp.raise_for_status()
    ISSUES.labels("github_comment").inc()
