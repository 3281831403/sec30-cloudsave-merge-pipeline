"""A few counters per family and value.

Contract
--------
``KINDS``
    The families the index counts.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the whole stored state.  The encoding is canonical: it depends
    only on the counter contents, never on arrival order.

Cost model
----------
Folding one record costs one ``index_ops`` unit per counted family.
"""

from __future__ import annotations

import json

from .ingest import FACETS, FACET_VALUES, ID_FIELD, bump, key_of  # noqa: F401

KINDS = FACETS
TOP = 6
HEADER = b"CSI1"

#: Canonical cell order, used for deterministic encoding.
CELLS = tuple((kind, value) for kind in FACETS for value in FACET_VALUES[kind])
_CODE = {cell: position for position, cell in enumerate(CELLS)}


def _put_int(out, value):
    """Append ``value`` as an unsigned LEB128 varint."""
    value = int(value)
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            return


def _get_int(data, position):
    value = 0
    shift = 0
    while True:
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7


def _common_prefix(left, right):
    limit = min(len(left), len(right))
    index = 0
    while index < limit and left[index] == right[index]:
        index += 1
    return index


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self.records = []

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            rid = record[ID_FIELD]
            if len(cell[1]) < TOP or rid < cell[1][-1]:
                cell[1].append(rid)
                cell[1].sort()
                del cell[1][TOP:]

    def remove(self, record, meter=None):
        """Take one canonical record back out of the counters."""
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                continue
            cell[0] -= 1
            rid = record[ID_FIELD]
            if rid in cell[1]:
                cell[1].remove(rid)
            if cell[0] <= 0:
                del self._stats[(kind, value)]

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def dump(self, meter=None):
        """Canonical encoding.

        Layout: a front-coded table of every identifier that appears in a cell,
        then the present cells in canonical order, each carrying its count and
        bit-packed indices into that table.  Everything is sorted before
        encoding, so the bytes never depend on arrival order.
        """
        cells = [(code, self._stats[cell]) for cell, code in sorted(_CODE.items(),
                                                                   key=lambda item: item[1])
                 if cell in self._stats]
        names = sorted({rid for _code, (_n, top) in cells for rid in top})
        index_of = {rid: position for position, rid in enumerate(names)}

        out = bytearray(HEADER)
        _put_int(out, len(names))
        table = bytearray()
        previous = b""
        for rid in names:
            raw = rid.encode("utf-8")
            shared = _common_prefix(previous, raw)
            table.append(shared)
            suffix = raw[shared:]
            _put_int(table, len(suffix))
            table.extend(suffix)
            previous = raw
        _put_int(out, len(table))
        out.extend(table)

        width = max(1, (len(names) - 1).bit_length()) if names else 1
        out.append(width)
        _put_int(out, len(cells))
        for code, (count, top) in cells:
            out.append(code)
            _put_int(out, count)
            _put_int(out, len(top))
            bits = 0
            spare = 0
            for rid in top:
                value = index_of[rid]
                for shift in range(width):
                    bits = (bits << 1) | ((value >> (width - 1 - shift)) & 1)
                    spare += 1
                    if spare == 8:
                        out.append(bits)
                        bits = 0
                        spare = 0
            if spare:
                out.append(bits << (8 - spare))
        return bytes(out)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        position = len(HEADER)
        total_names, position = _get_int(data, position)
        table_size, position = _get_int(data, position)
        table = data[position:position + table_size]
        position += table_size
        names = []
        previous = b""
        spot = 0
        for _ in range(total_names):
            shared = table[spot]
            spot += 1
            size, spot = _get_int(table, spot)
            raw = previous[:shared] + table[spot:spot + size]
            spot += size
            previous = raw
            names.append(raw.decode("utf-8"))

        width = data[position]
        position += 1
        total_cells, position = _get_int(data, position)
        instance = cls()
        for _ in range(total_cells):
            code = data[position]
            position += 1
            count, position = _get_int(data, position)
            refs, position = _get_int(data, position)
            bits = int.from_bytes(data[position:position + (refs * width + 7) // 8],
                                  "big")
            position += (refs * width + 7) // 8
            padding = (refs * width + 7) // 8 * 8 - refs * width
            bits >>= padding
            top = []
            for step in range(refs - 1, -1, -1):
                top.append(names[(bits >> (step * width)) & ((1 << width) - 1)])
            kind, value = CELLS[code]
            instance._stats[(kind, value)] = [count, top]
        return instance

    def dump_json(self, meter=None):  # pragma: no cover - debugging helper
        return json.dumps(self.dump(meter).hex())
