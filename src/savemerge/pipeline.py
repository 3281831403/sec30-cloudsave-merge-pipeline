"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model.  A save identifier seen before is folded
    once: the first version wins, later ones are merges, not new saves.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per admissible probe, in input order.
``Pipeline.snapshot() -> bytes``
    One deterministic byte string for the whole counter state.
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

HEADER = b"CSP1"


def _fingerprint(record):
    """Order-free numeric signature of one canonical record's content."""
    return ((((ingest.WORDS.index(record['device']) * len(ingest.CODES)
              + ingest.CODES.index(record['state'])) * 10 + record['slots']) * 10
            + record['items']) * 64 + (record['drift'] - 1))


def _rebuild(fingerprint):
    """The band-bearing fields encoded in a fingerprint."""
    fingerprint, drift = divmod(fingerprint, 64)
    fingerprint, items = divmod(fingerprint, 10)
    fingerprint, slots = divmod(fingerprint, 10)
    device, state = divmod(fingerprint, len(ingest.CODES))
    return {'save': None, 'device': ingest.WORDS[device],
            'state': ingest.CODES[state], 'slots': slots,
            'items': items, 'drift': drift + 1}


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._reasons = {}
        self._saves = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        # Stream the rows; only a compact (save -> fingerprint) map is kept, so
        # a large batch is neither copied nor expanded into full records.
        total = 0
        dropped = 0
        pending = {}
        for raw in rows:
            total += 1
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected as exc:
                reason = str(exc)
                self._reasons[reason] = self._reasons.get(reason, 0) + 1
                dropped += 1
                continue
            save = record['save']
            fingerprint = _fingerprint(record)
            if save in self._saves:
                ingest.bump(self._meter, "merged", 1)
                continue
            current = pending.get(save)
            if current is None:
                pending[save] = fingerprint
            else:
                ingest.bump(self._meter, "merged", 1)
                if fingerprint < current:
                    pending[save] = fingerprint
        ingest.bump(self._meter, "rows_seen", total)
        ingest.bump(self._meter, "dropped", dropped)
        # Fold in save order: the counters never depend on arrival order.
        for save in sorted(pending):
            fingerprint = pending[save]
            record = _rebuild(fingerprint)
            record['save'] = save
            self._saves[save] = fingerprint
            self._index.add(record, self._meter)
        ingest.bump(self._meter, "accepted", total - dropped)
        # The counters moved, so any stored copy is stale.
        self._cache.clear()
        return {"accepted": total - dropped, "rejected": dropped}

    def query(self, requests):
        requests = list(requests)
        ingest.bump(self._meter, "requests_seen", len(requests))
        answers = []
        for raw in requests:
            try:
                probe = ingest.normalize_request(raw)
            except ingest.Rejected:
                ingest.bump(self._meter, "refused", 1)
                continue
            answers.append(query_module.answer(
                self._index, self._cache, probe, self._meter))
        self._answers = answers
        ingest.bump(self._meter, "answered", len(answers))
        return answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        return HEADER + self._index.dump()

    def report(self, truth=None):
        return report_module.build(self._answers, truth, self.metrics(),
                                   index=self._index, snapshot=self.snapshot(),
                                   reasons=self._reasons)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(answers, truth, pipe.metrics(),
                                  index=pipe.index, snapshot=snapshot,
                                  reasons=pipe._reasons)
    return {"answers": answers, "report": summary, "snapshot": snapshot,
            "bytes": len(snapshot)}
