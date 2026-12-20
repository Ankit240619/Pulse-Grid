import concurrent.futures as cf
import itertools
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from pulsegrid.common.fingerprint import fingerprint
from pulsegrid.common.metrics import Metric
from pulsegrid.common.models import RegressionDetected, SliceStats
from pulsegrid.common.settings import Settings
from pulsegrid.triage import blast_radius, issue
from pulsegrid.triage.agent import AgentResult
from pulsegrid.triage.heuristic import Suspect, score_commits
from pulsegrid.triage.service import Triage

NOW = datetime(2026, 12, 20, 12, tzinfo=UTC)

COMMITS = [
    {
        "sha": "a" * 40,
        "author": "j",
        "title": "BackgroundSync: poll location every 15s on Pro thermal profile",
        "body": "Tighten polling for Phone16-Pro; holds a partial wakelock while GPS resolves.",
        "files_changed": ["platform/location/FusedPoller.kt"],
        "components": ["location", "background-sync", "power"],
        "committed_at": NOW - timedelta(days=3),
    },
    {
        "sha": "b" * 40,
        "author": "m",
        "title": "Camera: refactor HDR merge pipeline onto the ISP",
        "body": "Moves HDR merging to the ISP.",
        "files_changed": ["camera/hdr/MergePipeline.cpp"],
        "components": ["camera"],
        "committed_at": NOW - timedelta(days=1),
    },
    {
        "sha": "c" * 40,
        "author": "a",
        "title": "Scheduler: prefer efficiency cores for short background tasks",
        "body": "Reduce power draw slightly.",
        "files_changed": ["kernel/sched/core_affinity.c"],
        "components": ["kernel", "scheduler"],
        "committed_at": NOW - timedelta(days=5),
    },
    {
        "sha": "d" * 40,
        "author": "l",
        "title": "Startup: eagerly initialise analytics SDK on main thread",
        "body": "Moves init into Application.onCreate.",
        "files_changed": ["app/startup/AppInitializer.kt"],
        "components": ["startup", "analytics"],
        "committed_at": NOW - timedelta(days=2),
    },
]


def event(
    slice_: dict[str, str] | None = None,
    metric: Metric = Metric.battery_drain_pct_hr,
    version: str = "18.2.0",
    release_id: int = 1,
) -> RegressionDetected:
    slice_ = {"device_model": "Phone16-Pro"} if slice_ is None else slice_
    return RegressionDetected(
        fingerprint=fingerprint("os_version", version, metric.value, slice_),
        release_id=release_id,
        release_dimension="os_version",
        candidate_version=version,
        baseline_version="18.1.0",
        metric=metric,
        stats=SliceStats(
            slice=slice_,
            n_base=3600,
            n_cand=1800,
            baseline_value=4.2,
            candidate_value=5.25,
            effect_pct=0.25,
            effect_r=0.41,
            p_value=1e-80,
            q_value=1e-78,
        ),
        window_start=NOW - timedelta(minutes=75),
        window_end=NOW - timedelta(minutes=15),
        consecutive_breaches=2,
        detected_at=NOW,
    )


# ------------------------------------------------------------------ unit


def test_heuristic_ranks_planted_commit_first():
    s = score_commits(COMMITS, Metric.battery_drain_pct_hr, {"device_model": "Phone16-Pro"}, now=NOW)
    assert s[0].sha == "a" * 40
    assert "Phone16-Pro" in s[0].rationale
    assert s[0].confidence > 0.5


def test_heuristic_follows_the_metric():
    s = score_commits(COMMITS, Metric.cold_launch_ms, {}, now=NOW)
    assert s[0].sha == "d" * 40


def test_blast_radius_classification():
    assert (
        blast_radius.classify({"device_model": {"marginal_share": 0.2}, "region": {"marginal_share": 0.45}})
        == "slice-specific"
    )
    assert (
        blast_radius.classify({"device_model": {"marginal_share": 1.0}, "region": {"marginal_share": 0.9}})
        == "fleet-wide"
    )
    assert blast_radius.classify({"device_model": {"marginal_share": 0.0}}) == "not-reproduced"
    assert [d.value for d in blast_radius.dimensions_for("os_version")] == ["device_model", "region", "app_version"]


def _cmp(groups: list[tuple[str, bool, int]]) -> dict[str, Any]:
    return {
        "groups": [
            {
                "group": g,
                "significant": sig,
                "gated": False,
                "delta_pct": 1.0,
                "q_value": 0.1,
                "candidate": {"devices": n},
                "baseline": {"devices": n},
            }
            for g, sig, n in groups
        ]
    }


def test_residual_marks_echo_groups_as_explained():
    marginal = _cmp([("us-west", True, 300), ("eu-west", True, 300), ("us-east", False, 400)])
    residual = _cmp([("us-west", False, 240), ("eu-west", True, 240), ("us-east", False, 320)])
    d = blast_radius.summarize_dimension(marginal, residual)
    assert d["affected_groups"] == ["eu-west"]
    assert d["explained_groups"] == ["us-west"]
    assert d["marginal_share"] == 0.6 and d["affected_share"] == 0.3
    assert [g["status"] for g in d["groups"]] == ["explained", "yes", ""]


def _group(name: str, delta: float | None, q: float | None, n: int, status: str) -> dict[str, Any]:
    return {
        "group": name,
        "delta_pct": delta,
        "q_value": q,
        "candidate_devices": n,
        "baseline_devices": 2 * n,
        "significant": status != "",
        "gated": q is None,
        "status": status,
    }


BLAST = {
    "classification": "slice-specific",
    "window": {},
    "dimensions": {
        "device_model": {
            "affected_groups": ["Phone16-Pro"],
            "explained_groups": [],
            "affected_share": 0.2,
            "marginal_share": 0.2,
            "groups": [_group("Phone16-Pro", 25.1, 1e-60, 1800, "yes"), _group("PhoneSE", None, None, 400, "")],
        },
        "region": {
            "affected_groups": [],
            "explained_groups": ["us-west"],
            "affected_share": 0.0,
            "marginal_share": 0.3,
            "groups": [_group("us-west", 14.4, 1e-5, 3000, "explained"), _group("us-east", 1.2, 0.5, 4000, "")],
        },
    },
}


def test_issue_renders_all_sections():
    body = issue.render(
        Settings(),
        event(),
        "OS 18.2.0",
        "rid",
        "Summary text.",
        [Suspect("a" * 40, "BackgroundSync: poll", 0.8, "wakelock")],
        BLAST,
        "llm",
    )
    for needle in [
        "+25.0%",
        "Mann-Whitney",
        "q = 1.00e-78",
        "Phone16-Pro",
        "| 1 | `aaaaaaaaaa`",
        "80%",
        "Fingerprint",
        "/v1/regressions/rid/evidence",
        "gated",
        "echo",
        "us-west only worse because of device_model=Phone16-Pro devices",
    ]:
        assert needle in body, needle
    # A table must be followed by a blank line, or GitHub renders the next line as a row.
    lines = body.splitlines()
    for a, b in itertools.pairwise(lines):
        assert not (a.startswith("|") and b and not b.startswith("|")), (a, b)


def test_attach_note_and_dry_run_comment(tmp_path: Path):
    f = tmp_path / "x.md"
    f.write_text("# issue")
    issue.comment(Settings(), None, f"dry-run://{f}", None, issue.attach_note(event(metric=Metric.cpu_wakeups_min)))
    assert "Also detected:** `cpu_wakeups_min` +25.0%" in f.read_text()


class FakeAgent:
    def __init__(self, result: AgentResult | None = None, exc: Exception | None = None):
        self.result, self.exc = result, exc

    def run(self, *_: Any) -> AgentResult | None:
        if self.exc:
            raise self.exc
        return self.result


@pytest.mark.parametrize(
    "agent,mode",
    [
        (FakeAgent(AgentResult([Suspect("a" * 40, "t", 0.9, "r")], "LLM summary")), "llm"),
        (FakeAgent(None), "heuristic"),  # refusal / no submit
        (FakeAgent(exc=RuntimeError("api down")), "heuristic"),
        (None, "heuristic"),
    ],
)
def test_correlate_falls_back(agent, mode):
    t = Triage(Settings(), pg=None, api=None, gh=None, agent=agent)  # type: ignore[arg-type]
    suspects, summary, got = t._correlate(event(), COMMITS, BLAST)
    assert got == mode
    assert suspects[0].sha == "a" * 40
    assert summary


# ------------------------------------------------------------------ integration (compose Postgres)


@pytest.fixture
def pg_settings(tmp_path: Path) -> Settings:
    s = Settings(out_dir=str(tmp_path), dry_run=True)
    try:
        psycopg.connect(s.postgres_dsn, connect_timeout=2).close()
    except psycopg.OperationalError:
        pytest.skip("postgres not reachable")
    return s


@pytest.fixture
def test_release(pg_settings: Settings):
    """A private release, so tests never touch (or attach to) live regressions."""
    version = f"test-{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_settings.postgres_dsn, autocommit=True) as conn:
        rid = conn.execute(
            "INSERT INTO releases (name, dimension, version, baseline_version, status) "
            "VALUES (%s, 'os_version', %s, '18.1.0', 'retired') RETURNING id",
            (f"Test {version}", version),
        ).fetchone()[0]
    yield rid, version
    with psycopg.connect(pg_settings.postgres_dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM regressions WHERE release_id = %s AND parent_id IS NOT NULL", (rid,))
        conn.execute("DELETE FROM regressions WHERE release_id = %s", (rid,))
        conn.execute("DELETE FROM releases WHERE id = %s", (rid,))


def fake_api() -> httpx.Client:
    """Compare API stub: Phone16-Pro regressed; region 'x' only looks worse until Phone16-Pro is excluded."""

    def handler(request: httpx.Request) -> httpx.Response:
        dim = request.url.params["group_by"]
        residual = bool(request.url.params.get_list("exclude"))
        first = {
            "group": "Phone16-Pro" if dim == "device_model" else "x",
            "delta_pct": 25.0,
            "q_value": 1e-9,
            "gated": False,
            "significant": dim == "device_model" or (dim == "region" and not residual),
            "baseline": {"devices": 3600},
            "candidate": {"devices": 1800},
        }
        other = {
            "group": "Phone16",
            "delta_pct": 0.5,
            "q_value": 0.9,
            "gated": False,
            "significant": False,
            "baseline": {"devices": 3600},
            "candidate": {"devices": 7200},
        }
        return httpx.Response(200, json={"window": {"start": "s", "end": "e"}, "groups": [first, other]})

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://api")


@pytest.mark.integration
def test_idempotent_filing_attach_and_cosymptoms(pg_settings: Settings, test_release):
    from pulsegrid.common import clients

    pool = clients.postgres_pool(pg_settings, max_size=8)
    rid, version = test_release
    ev = event(version=version, release_id=rid)
    try:
        triage = Triage(pg_settings, pool, fake_api(), None, None)
        with cf.ThreadPoolExecutor(4) as ex:
            outcomes = list(ex.map(lambda _: triage.handle(ev), range(4)))
        # Exactly one worker triages and files; the rest update or skip.
        assert sum(o.outcome in ("new", "resumed") for o in outcomes) == 1, outcomes
        assert len(list(Path(pg_settings.out_dir).glob("*.md"))) == 1

        with pool.connection() as conn:
            rows = conn.execute("SELECT * FROM regressions WHERE fingerprint = %s", (ev.fingerprint,)).fetchall()
        assert len(rows) == 1
        row = rows[0]
        assert row["detection_count"] == 4
        assert row["triage_mode"] == "heuristic"
        assert row["blast_radius"]["classification"] == "slice-specific"
        assert row["blast_radius"]["dimensions"]["region"]["explained_groups"] == ["x"]
        issue_file = Path(row["issue_url"].removeprefix("dry-run://"))
        assert issue_file.exists()

        assert triage.handle(ev).outcome == "updated"

        # Another metric on the same slice is a co-symptom: attached and noted on the issue.
        co = event(metric=Metric.cpu_wakeups_min, version=version, release_id=rid)
        assert triage.handle(co).outcome == "attached"
        assert "Also detected:** `cpu_wakeups_min`" in issue_file.read_text()
        assert len(list(Path(pg_settings.out_dir).glob("*.md"))) == 1  # still one issue

        # A fleet-level ticket for (release, metric) absorbs later narrower slices of that metric.
        assert triage.handle(event(slice_={}, version=version, release_id=rid)).outcome == "new"
        assert triage.handle(event(slice_={"region": "eu-west"}, version=version, release_id=rid)).outcome == "attached"

        # Suppressing a regression mutes its fingerprint: no new ticket on later detections.
        with pool.connection() as conn:
            conn.execute("UPDATE regressions SET status = 'suppressed' WHERE fingerprint = %s", (ev.fingerprint,))
        assert triage.handle(ev).outcome == "suppressed"
    finally:
        pool.close()
