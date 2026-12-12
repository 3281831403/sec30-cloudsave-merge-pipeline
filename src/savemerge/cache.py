"""Store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Bounded least-recently-used store of per-key counter copies.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``; the store never holds more than ``capacity`` entries.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries, in least-to-most recently used order.
``dump() -> bytes``
    Canonical encoding of :meth:`entries`.

The cache is a view of the counters, never a second truth: every entry must
equal ``Index.examine`` for its key, and every key is the pair ``(kind,
value)`` so two families cannot overwrite each other.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"CSC1"


class Cache:
    """Bounded front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, min(int(capacity), DEFAULT_CAPACITY))
        self._items = OrderedDict()

    def lookup(self, kind, value, meter=None):
        bump(meter, "cache_reads")
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        self._items.move_to_end(key)
        return {"n": slot["n"], "top": list(slot["top"])}

    def store(self, kind, value, stat, meter=None):
        key = (kind, value)
        self._items[key] = {"kind": kind, "n": int(stat["n"]),
                            "top": list(stat["top"])}
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None:
            return None
        return {"n": slot["n"], "top": list(slot["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], value, slot["n"], list(slot["top"]))
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top]
                   for kind, value, n, top in sorted(self.entries())]
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")
