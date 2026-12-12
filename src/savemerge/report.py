"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The eighteen names a summary carries, no more and no fewer.
``build(answers, truth=None, metrics=None) -> dict``
    Build the operational summary for one answering pass.
"""

from __future__ import annotations

import hashlib
import json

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


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    truth = truth or {}

    matched = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer.get("rid"))
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            matched += 1
    share = (matched / seen) if seen else 0.0

    reasons = dict(metrics.get("reject_reasons", {}))
    digest_input = metrics.get("snapshot")
    if digest_input is None:
        digest_input = json.dumps(
            [list(item) for item in sorted(
                (a["rid"], a["total"], tuple(a["head"])) for a in answers)],
            separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(digest_input).hexdigest()[:16]

    return {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(metrics.get("rejected", 0)),
        REASONS: reasons,
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: len(answers),
        REFUSED: int(metrics.get("requests_rejected", 0)),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(metrics.get("cells", 0)),
        DIGEST: digest,
        BYTES: int(metrics.get("bytes", 0)),
    }
