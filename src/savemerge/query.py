"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Cost model
----------
A cache lookup costs one ``query_ops`` unit; a miss costs one more unit for the
counter read.  A repeated probe is therefore strictly cheaper than the first
pass over the same probes.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one probe from the counters, through the store when possible."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]
    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "query_ops")
        bump(meter, "index_reads")
        stat = index.examine(kind, value, meter)
        if cache is not None:
            cache.store(kind, value, stat, meter)
    heads = list(stat["top"])
    return {"rid": request.get("rid"), "total": int(stat["n"]),
            "head": heads[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
