"""Triage pipeline for one regressions.detected event.

1. Idempotency. A slice event under an open fleet-level ticket for the same
   release and metric is attached to it. Otherwise one atomic
   INSERT ... ON CONFLICT on the partial unique index (fingerprint WHERE
   status='open') either opens a new regression or updates the open one.
   Concurrent consumers can never both win.
2. Blast radius (deterministic): compare API across the other dimensions.
3. Commit correlation: Claude agent, falling back to the heuristic scorer.
4. Issue: rendered from structured data and filed by code, never by the model.

A regression row whose issue was never filed (the process crashed mid-triage)
is picked up again on its next detection.
"""

import logging
import time
from dataclasses import dataclass
from typing import Any

import httpx
from prometheus_client import Counter, Histogram
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from pulsegrid.common.models import RegressionDetected
from pulsegrid.common.settings import Settings
from pulsegrid.triage import blast_radius, issue
from pulsegrid.triage.heuristic import Suspect, score_commits

log = logging.getLogger("pulsegrid.triage")

OUTCOMES = Counter("pulsegrid_triage_events_total", "Triage outcomes", ["outcome"])
MODES = Counter("pulsegrid_triage_mode_total", "Commit correlation path used", ["mode"])
SECONDS = Histogram(
    "pulsegrid_triage_seconds", "Time to triage one new regression", buckets=(0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300)
)

UPSERT = """
INSERT INTO regressions (fingerprint, parent_id, release_id, metric, slice, p_value, q_value, effect_pct,
                         effect_r, baseline_value, candidate_value, n_base, n_cand)
VALUES (%(fp)s, %(parent_id)s, %(release_id)s, %(metric)s, %(slice)s, %(p)s, %(q)s, %(effect)s, %(r)s,
        %(base)s, %(cand)s, %(n_base)s, %(n_cand)s)
ON CONFLICT (fingerprint) WHERE status = 'open' DO UPDATE SET
    p_value = EXCLUDED.p_value, q_value = EXCLUDED.q_value, effect_pct = EXCLUDED.effect_pct,
    effect_r = EXCLUDED.effect_r, baseline_value = EXCLUDED.baseline_value,
    candidate_value = EXCLUDED.candidate_value, n_base = EXCLUDED.n_base, n_cand = EXCLUDED.n_cand,
    last_detected_at = now(), detection_count = regressions.detection_count + 1
RETURNING id, (xmax = 0) AS inserted, parent_id, issue_url
"""

# A new regression is attached to an open top-level one when it is either
#  - the same metric in a narrower slice under a fleet-level ticket, or
#  - a co-symptom: another metric of the same release and slice (one fault
#    usually moves several metrics, e.g. wakeups, battery and thermal).
PARENT = """
SELECT id, issue_url, issue_number FROM regressions
WHERE release_id = %(release_id)s AND status = 'open' AND parent_id IS NULL AND fingerprint <> %(fp)s
  AND ((slice = '{}'::jsonb AND metric = %(metric)s AND %(slice)s <> '{}'::jsonb)
       OR (slice = %(slice)s AND metric <> %(metric)s))
ORDER BY (metric = %(metric)s) DESC, first_detected_at
LIMIT 1
"""

SUPPRESSED = """
SELECT id FROM regressions WHERE fingerprint = %s AND status = 'suppressed' ORDER BY first_detected_at DESC LIMIT 1
"""

OBSERVE = """
INSERT INTO regression_observations (regression_id, window_start, window_end, p_value, q_value, effect_pct,
                                     n_base, n_cand)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
"""


@dataclass
class Outcome:
    regression_id: str
    outcome: str  # new | updated | attached | resumed
    issue_url: str | None = None
    mode: str | None = None


class Triage:
    def __init__(
        self, s: Settings, pg: ConnectionPool, api: httpx.Client, gh: httpx.Client | None, agent: Any | None
    ) -> None:
        self.s, self.pg, self.api, self.gh, self.agent = s, pg, api, gh, agent

    def handle(self, event: RegressionDetected) -> Outcome:
        st = event.stats
        with self.pg.connection() as conn, conn.transaction():
            # A human suppressed this fingerprint (known false positive or accepted change): stay quiet.
            muted = conn.execute(SUPPRESSED, (event.fingerprint,)).fetchone()
            if muted:
                OUTCOMES.labels("suppressed").inc()
                return Outcome(str(muted["id"]), "suppressed")
            parent_row = conn.execute(
                PARENT,
                {
                    "release_id": event.release_id,
                    "fp": event.fingerprint,
                    "metric": event.metric.value,
                    "slice": Jsonb(st.slice),
                },
            ).fetchone()
            parent = parent_row["id"] if parent_row else None
            row = conn.execute(
                UPSERT,
                {
                    "fp": event.fingerprint,
                    "parent_id": parent,
                    "release_id": event.release_id,
                    "metric": event.metric.value,
                    "slice": Jsonb(st.slice),
                    "p": st.p_value,
                    "q": st.q_value,
                    "effect": st.effect_pct,
                    "r": st.effect_r,
                    "base": st.baseline_value,
                    "cand": st.candidate_value,
                    "n_base": st.n_base,
                    "n_cand": st.n_cand,
                },
            ).fetchone()
            assert row is not None
            reg_id = str(row["id"])
            conn.execute(
                OBSERVE,
                (
                    reg_id,
                    event.window_start,
                    event.window_end,
                    st.p_value,
                    st.q_value,
                    st.effect_pct,
                    st.n_base,
                    st.n_cand,
                ),
            )

        if row["parent_id"] is not None:
            OUTCOMES.labels("attached").inc()
            if row["inserted"] and parent_row and parent_row["issue_url"]:
                issue.comment(
                    self.s, self.gh, parent_row["issue_url"], parent_row["issue_number"], issue.attach_note(event)
                )
            log.info("regression %s attached to parent %s", reg_id, row["parent_id"])
            return Outcome(reg_id, "attached", parent_row["issue_url"] if parent_row else None)
        if not row["inserted"] and row["issue_url"]:
            OUTCOMES.labels("updated").inc()
            log.info("regression %s already open (%s); impact updated", reg_id, row["issue_url"])
            return Outcome(reg_id, "updated", row["issue_url"])

        outcome = "new" if row["inserted"] else "resumed"
        with SECONDS.time():
            result = self._triage(event, reg_id)
        if result is None:
            OUTCOMES.labels("in_progress").inc()
            log.info("regression %s is being triaged by another worker", reg_id)
            return Outcome(reg_id, "in_progress")
        OUTCOMES.labels(outcome).inc()
        return Outcome(reg_id, outcome, *result)

    def _triage(self, event: RegressionDetected, reg_id: str) -> tuple[str, str] | None:
        """Triage and file the issue while holding the regression row's lock.

        The lock (FOR UPDATE SKIP LOCKED) makes filing exactly-once even when
        several workers see the same unfiled regression: losers skip instead
        of filing a duplicate. Their upserts wait until the winner commits,
        then see the issue URL. A crash rolls back and releases the lock, so
        the next detection resumes the triage.
        """
        with self.pg.connection() as claim, claim.transaction():
            owned = claim.execute(
                "SELECT id FROM regressions WHERE id = %s AND issue_url IS NULL FOR UPDATE SKIP LOCKED", (reg_id,)
            ).fetchone()
            if owned is None:
                return None
            return self._triage_locked(event, reg_id, claim)

    def _triage_locked(self, event: RegressionDetected, reg_id: str, claim: Any) -> tuple[str, str]:
        t0 = time.monotonic()
        blast = blast_radius.assess(
            self.api, event.release_id, event.release_dimension, event.metric, event.stats.slice
        )

        with self.pg.connection() as conn:
            rel = conn.execute("SELECT name FROM releases WHERE id = %s", (event.release_id,)).fetchone()
            commits = conn.execute(
                """SELECT sha, author, title, body, files_changed, components, committed_at
                   FROM commits WHERE release_id = %s ORDER BY committed_at DESC""",
                (event.release_id,),
            ).fetchall()
        release_name = rel["name"] if rel else f"release {event.release_id}"

        suspects, summary, mode = self._correlate(event, commits, blast)
        MODES.labels(mode).inc()

        body = issue.render(self.s, event, release_name, reg_id, summary, suspects, blast, mode)
        filed = issue.file_issue(self.s, self.gh, event, issue.title(event, release_name), body)

        claim.execute(
            """UPDATE regressions SET blast_radius = %s, suspects = %s, triage_mode = %s,
                          triage_summary = %s, issue_number = %s, issue_url = %s
                   WHERE id = %s""",
            (Jsonb(blast), Jsonb([s.to_dict() for s in suspects]), mode, summary, filed.number, filed.url, reg_id),
        )
        log.info(
            "triaged %s in %.1fs: %s, mode=%s, top suspect=%s, issue=%s",
            reg_id,
            time.monotonic() - t0,
            blast["classification"],
            mode,
            suspects[0].sha[:10] if suspects else None,
            filed.url,
        )
        return filed.url, mode

    def _correlate(
        self, event: RegressionDetected, commits: list[dict[str, Any]], blast: dict[str, Any]
    ) -> tuple[list[Suspect], str, str]:
        if self.agent is not None:
            try:
                result = self.agent.run(event, commits, blast)
                if result is not None:
                    return result.suspects, result.summary, "llm"
            except Exception:
                log.exception("Claude triage failed; falling back to heuristic scorer")
        suspects = score_commits(commits, event.metric, event.stats.slice)
        st = event.stats
        where = ", ".join(f"{k}={v}" for k, v in sorted(st.slice.items())) or "the whole candidate cohort"
        summary = (
            f"{event.metric.value} is {100 * st.effect_pct:+.1f}% worse on {event.release_dimension} "
            f"{event.candidate_version} than on {event.baseline_version} for {where} "
            f"({st.n_cand:,} vs {st.n_base:,} devices). Blast radius: {blast['classification']}. "
            + (
                f'Top heuristic suspect: {suspects[0].sha[:10]} "{suspects[0].title}".'
                if suspects
                else "No commit matched the symptoms."
            )
        )
        return suspects, summary, "heuristic"
