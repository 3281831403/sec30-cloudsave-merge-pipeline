"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary carries.
``build(answers, truth=None, metrics=None, index=None, snapshot=None,
reasons=None) -> dict``
    Build the full 18-name summary for ``answers``.
"""

from __future__ import annotations

import hashlib

FIELDS = ('saves', 'merged', 'dropped', 'dropped_by_reason', 'merges', 'answered', 'rejected', 'matched', 'match_share', 'parse_cost', 'index_cost', 'scan_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _matched(answers, truth):
    if not truth:
        return 0
    matched = 0
    for answer in answers:
        wanted = truth.get(answer.get("rid"))
        if wanted is None:
            continue
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            matched += 1
    return matched


def build(answers, truth=None, metrics=None, index=None, snapshot=None,
          reasons=None):
    """Build the complete operational summary for ``answers``."""
    metrics = metrics or {}
    answers = list(answers or [])
    snapshot = snapshot or b""
    matched = _matched(answers, truth)
    answered = len(answers)
    cells = index.entries() if index is not None else int(metrics.get("cells", 0))
    return {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(metrics.get("dropped", 0)),
        REASONS: dict(reasons or {}),
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: answered,
        REFUSED: int(metrics.get("refused", 0)),
        MATCHED: matched,
        SHARE: (float(matched) / answered) if answered else 0.0,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: cells,
        DIGEST: hashlib.sha256(snapshot).hexdigest(),
        BYTES: len(snapshot),
    }
