"""Deterministic regression fingerprints.

The fingerprint identifies "this metric regressed for this cohort in this
release". It is a superset of the spec's hash(os_version, metric,
affected_cohort): it also includes the release dimension, so OS and app
releases never collide. Slice keys are sorted, so the same slice always
produces the same fingerprint.
"""

import hashlib
import json


def canonical_slice(slice_: dict[str, str]) -> str:
    return json.dumps(dict(sorted(slice_.items())), separators=(",", ":"))


def fingerprint(release_dimension: str, candidate_version: str, metric: str, slice_: dict[str, str]) -> str:
    key = "|".join([release_dimension, candidate_version, metric, canonical_slice(slice_)])
    return hashlib.sha256(key.encode()).hexdigest()


def slice_label(slice_: dict[str, str]) -> str:
    return ", ".join(f"{k}={v}" for k, v in sorted(slice_.items())) or "fleet"
