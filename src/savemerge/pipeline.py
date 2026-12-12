"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model; malformed rows are refused.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per readable probe, in input order.
``Pipeline.snapshot() -> bytes``
    One compact, order-independent byte string for the whole model state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {"reject_reasons": {}}
        self._answers = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        reasons = self._meter["reject_reasons"]
        for refusal in batch["rejected"]:
            reason = refusal["reason"]
            reasons[reason] = reasons.get(reason, 0) + 1
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(batch["rejected"]))
        return {"accepted": len(batch["accepted"]),
                "rejected": len(batch["rejected"])}

    def query(self, requests):
        requests = list(requests)
        result = query_module.answer_all(
            self._index, self._cache, requests, self._meter)
        self._answers = result["answers"]
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "requests_rejected", len(result["rejected"]))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        return self._index.dump()

    def report(self, truth=None):
        snapshot = self.snapshot()
        metrics = dict(self._meter)
        metrics["cells"] = self._index.entries()
        metrics["bytes"] = len(snapshot)
        metrics["snapshot"] = snapshot
        return report_module.build(self._answers, truth, metrics)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
