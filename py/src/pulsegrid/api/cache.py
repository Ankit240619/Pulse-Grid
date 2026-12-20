"""Read-through Redis cache with single-flight recomputation.

When a hot key expires, only the request that wins a short `SET NX` lock
recomputes it. Concurrent requests briefly poll for the fresh value instead
of all hitting ClickHouse at once (cache stampede).
"""

import hashlib
import json
import time
from collections.abc import Callable
from typing import Any

import redis
from fastapi.encoders import jsonable_encoder
from prometheus_client import Counter

CACHE_EVENTS = Counter("pulsegrid_api_cache_total", "Compare cache lookups", ["result"])


def cache_key(namespace: str, params: dict[str, Any]) -> str:
    digest = hashlib.sha256(json.dumps(params, sort_keys=True, default=str).encode()).hexdigest()
    return f"cache:{namespace}:{digest}"


def get_or_compute(
    r: redis.Redis,
    key: str,
    ttl_s: int,
    compute: Callable[[], dict[str, Any]],
    lock_ttl_s: int = 15,
    wait_s: float = 5.0,
) -> tuple[dict[str, Any], bool]:
    """Return (value, cache_hit).

    Values are JSON-encoded the way FastAPI encodes responses (ISO-8601
    datetimes etc.) before they are cached or returned, so a hit and a miss
    produce byte-identical responses.
    """

    def fresh() -> dict[str, Any]:
        return jsonable_encoder(compute())

    try:
        if (raw := r.get(key)) is not None:
            CACHE_EVENTS.labels("hit").inc()
            return json.loads(raw), True

        lock = f"{key}:lock"
        if not r.set(lock, "1", nx=True, ex=lock_ttl_s):
            # Someone else is computing: wait briefly for their result.
            deadline = time.monotonic() + wait_s
            while time.monotonic() < deadline:
                time.sleep(0.05)
                if (raw := r.get(key)) is not None:
                    CACHE_EVENTS.labels("hit_after_wait").inc()
                    return json.loads(raw), True
            CACHE_EVENTS.labels("wait_timeout").inc()
            return fresh(), False

        try:
            CACHE_EVENTS.labels("miss").inc()
            value = fresh()
            r.set(key, json.dumps(value), ex=ttl_s)
            return value, False
        finally:
            r.delete(lock)
    except redis.RedisError:
        # Cache is an optimization: serve uncached rather than fail.
        CACHE_EVENTS.labels("error").inc()
        return fresh(), False
