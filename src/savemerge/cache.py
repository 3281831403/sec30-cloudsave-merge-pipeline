"""Bounded LRU store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``, evicting the least recently used entry past capacity.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries.
``dump() -> bytes``
    Encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"CSC1"


class Cache:
    """Front store of per-(family, value) counters with an LRU bound."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = OrderedDict()

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        slot = self._items.get((kind, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end((kind, value))
        bump(meter, "cache_hits")
        return slot

    def store(self, kind, value, stat, meter=None):
        key = (kind, value)
        slot = {"n": int(stat["n"]), "top": list(stat["top"])}
        if key in self._items:
            self._items[key] = slot
            self._items.move_to_end(key)
        else:
            self._items[key] = slot
            if len(self._items) > self._capacity:
                self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None:
            return None
        return dict(slot)

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top]
                   for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")
