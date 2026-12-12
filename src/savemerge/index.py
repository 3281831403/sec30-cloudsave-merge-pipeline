"""Counters per family and value, plus a compact deterministic encoding.

Contract
--------
``KINDS``
    The five families this index counts.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one record into the counters; duplicate save ids are folded once.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Order-independent binary encoding of the whole stored state.
"""

from __future__ import annotations

from .ingest import (FACET_POOLS, ID_FIELD, bump)

KINDS = ('device', 'state', 'slotb', 'itemb', 'gapb')
TOP = 6
HEADER = b"CSI1"

# Fixed canonical cell order: (kind, value) pairs, sorted.  The encoding is
# independent of ingest order because every cell has a reserved slot.
CELL_ORDER = tuple((kind, value)
                   for kind in KINDS
                   for value in FACET_POOLS[kind])


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    from .ingest import BANDS, band_value
    if kind in BANDS:
        return band_value(kind, record)
    return record[kind]


def _uvarint(num):
    out = bytearray()
    while num >= 0x80:
        out.append((num & 0x7F) | 0x80)
        num >>= 7
    out.append(num)
    return bytes(out)


def _read_uvarint(buf, pos):
    num = 0
    shift = 0
    while True:
        byte = buf[pos]
        pos += 1
        num |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return num, pos
        shift += 7


def _encode_table(strings):
    """Length-prefixed delta table over lexicographically sorted strings."""
    ordered = sorted(strings)
    out = bytearray(_uvarint(len(ordered)))
    previous = ""
    for text in ordered:
        prefix = 0
        limit = min(len(previous), len(text))
        while prefix < limit and previous[prefix] == text[prefix]:
            prefix += 1
        tail = text[prefix:].encode("utf-8")
        out += _uvarint(prefix)
        out += _uvarint(len(tail))
        out += tail
        previous = text
    return bytes(out), {text: i for i, text in enumerate(ordered)}


def _decode_table(buf, pos):
    count, pos = _read_uvarint(buf, pos)
    strings = []
    previous = ""
    for _ in range(count):
        prefix, pos = _read_uvarint(buf, pos)
        length, pos = _read_uvarint(buf, pos)
        tail = bytes(buf[pos:pos + length]).decode("utf-8")
        pos += length
        text = previous[:prefix] + tail
        strings.append(text)
        previous = text
    return strings, pos


class Index:
    """Counters keyed by ``(family, value)`` over a fixed cell layout."""

    def __init__(self):
        self._stats = {cell: [0, []] for cell in CELL_ORDER}
        self._ids = set()

    def add(self, record, meter=None):
        rid = record[ID_FIELD]
        if rid in self._ids:
            return
        self._ids.add(rid)
        for kind in KINDS:
            bump(meter, "index_ops", 1)
            value = key_of(kind, record)
            cell = self._stats[(kind, value)]
            cell[0] += 1
            heads = cell[1]
            if rid not in heads:
                heads.append(rid)
                if len(heads) > TOP:
                    heads.sort()
                    del heads[TOP:]

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None or cell[0] == 0:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": sorted(cell[1])}

    def entries(self):
        return sum(1 for cell in self._stats.values() if cell[0] > 0)

    def keys(self):
        return [cell for cell, stat in self._stats.items() if stat[0] > 0]

    def dump(self, meter=None):
        table = set()
        for cell in CELL_ORDER:
            table.update(self._stats[cell][1])
        blob, offsets = _encode_table(table)
        out = bytearray(HEADER)
        out += _uvarint(len(CELL_ORDER))
        out += blob
        for cell in CELL_ORDER:
            n, heads = self._stats[cell]
            out += _uvarint(n)
            out += _uvarint(len(heads))
            for rid in sorted(heads):
                out += _uvarint(offsets[rid])
        return bytes(out)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        buf = memoryview(data)[len(HEADER):]
        instance = cls()
        cells_n, pos = _read_uvarint(buf, 0)
        if cells_n != len(CELL_ORDER):
            raise ValueError("bad cell layout")
        strings, pos = _decode_table(buf, pos)
        for cell in CELL_ORDER:
            n, pos = _read_uvarint(buf, pos)
            head_n, pos = _read_uvarint(buf, pos)
            heads = []
            for _ in range(head_n):
                offset, pos = _read_uvarint(buf, pos)
                heads.append(strings[offset])
            instance._stats[cell] = [n, sorted(heads)]
            if n:
                instance._ids.update(heads)
        return instance
