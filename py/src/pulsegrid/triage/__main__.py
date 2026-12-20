"""Triage consumer: regressions.detected -> GitHub issues.

Offsets are committed only after an event is fully handled. A crash
re-delivers the event, and the idempotent upsert absorbs the repeat.
"""

import logging
import os
import signal
import threading
from pathlib import Path

import httpx
from confluent_kafka import Consumer, KafkaError
from prometheus_client import Counter, start_http_server
from pydantic import ValidationError

from pulsegrid.common import clients
from pulsegrid.common.models import RegressionDetected
from pulsegrid.common.settings import get_settings
from pulsegrid.triage.issue import github_client
from pulsegrid.triage.service import Triage

log = logging.getLogger("pulsegrid.triage")
ERRORS = Counter("pulsegrid_triage_errors_total", "Events that failed triage", ["kind"])
MAX_ATTEMPTS = 3


def has_anthropic_credentials() -> bool:
    """API key, auth token, or an `ant auth login` profile on disk."""
    if os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN"):
        return True
    return (Path.home() / ".config" / "anthropic").is_dir()


def build_agent(s, api):  # type: ignore[no-untyped-def]
    if s.triage_llm == "off":
        log.info("LLM triage disabled; using heuristic scorer")
        return None
    if s.triage_llm == "auto" and not has_anthropic_credentials():
        log.info("no Anthropic credentials found; using heuristic scorer (set ANTHROPIC_API_KEY to enable Claude)")
        return None
    try:
        from pulsegrid.triage.agent import TriageAgent

        agent = TriageAgent(s, api)
        log.info("Claude triage enabled (model=%s, effort=%s)", s.anthropic_model, s.triage_effort)
        return agent
    except Exception as e:  # missing credentials raise at construction
        log.warning("Claude unavailable (%s); using heuristic scorer", e)
        return None


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    s = get_settings()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    start_http_server(9100)

    api = httpx.Client(base_url=s.triage_api_url, timeout=60)
    triage = Triage(s, clients.postgres_pool(s, max_size=4), api, github_client(s), build_agent(s, api))
    consumer = Consumer(
        {
            "bootstrap.servers": s.kafka_brokers,
            "group.id": "triage",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(["regressions.detected"])
    log.info("triage consumer started (dry_run=%s)", s.dry_run or not (s.github_token and s.github_repo))

    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.warning("kafka error: %s", msg.error())
                continue
            try:
                event = RegressionDetected.model_validate_json(msg.value())
            except ValidationError:
                ERRORS.labels("invalid_event").inc()
                log.exception("skipping malformed event at offset %s", msg.offset())
                consumer.commit(message=msg, asynchronous=False)
                continue

            for attempt in range(1, MAX_ATTEMPTS + 1):
                try:
                    out = triage.handle(event)
                    log.info("event %s -> %s (%s)", event.fingerprint[:12], out.outcome, out.regression_id)
                    break
                except Exception:
                    log.exception("triage attempt %d/%d failed", attempt, MAX_ATTEMPTS)
                    if attempt == MAX_ATTEMPTS:
                        ERRORS.labels("triage_failed").inc()  # a later detection will resume it
                    elif stop.wait(5 * attempt):
                        break
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
