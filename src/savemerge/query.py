"""Probe answering: turn canonical probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one canonical probe.
``answer_all(index, cache, requests, meter=None) -> {"answers": [...],
"rejected": [...]}``
    One answer per readable probe, plus the refusals with their reasons.

Cost model
----------
Every probe costs one ``query_ops``; a cache miss additionally reads one
index cell (one ``query_ops`` and one ``index_reads``).
"""

from __future__ import annotations

from .ingest import bump, request_batch


def answer(index, cache, request, meter=None):
    """Answer one canonical probe from the counters, refreshing the store."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    else:
        stat = None
        bump(meter, "query_ops")
    if stat is None:
        stat = index.examine(kind, value, meter)
        bump(meter, "query_ops")
        bump(meter, "index_reads")
        if cache is not None:
            cache.store(kind, value, stat, meter)
    total = int(stat["n"])
    heads = list(stat["top"])
    return {"rid": request["rid"], "total": total, "head": heads[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every readable probe; malformed probes are refused in place."""
    batch = request_batch(requests, meter)
    answers = [answer(index, cache, request, meter)
               for request in batch["accepted"]]
    return {"answers": answers, "rejected": batch["rejected"]}
