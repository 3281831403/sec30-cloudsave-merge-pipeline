"""Intake for the sec30-cloudsave-merge-pipeline pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (save, device, state, slots, items, drift).
``FACETS``
    The queryable families: (device, state, slotb, itemb, gapb).
``normalize_record(raw, meter=None) -> dict``
    Canonical record: textual fields stripped and lowered, numeric fields
    checked against their ranges.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the items that carry every field and the ones that do
    not, keeping the position of every refusal.

Cost model
----------
One schema field read costs one ``ingest_ops`` unit; a batch therefore costs at
most ``len(SCHEMA)`` units per raw row, accepted or refused.
"""

from __future__ import annotations

SCHEMA = ('save', 'device', 'state', 'slots', 'items', 'drift')
FACETS = ('device', 'state', 'slotb', 'itemb', 'gapb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'save'
WORDS = ('handset', 'console', 'tablet', 'laptop', 'arcade', 'kiosk')
CODES = ('merged', 'stale', 'conflict')
NUMBERS = ('slots', 'items', 'drift')

RANGES = {'slots': (0, 9), 'items': (0, 9), 'drift': (1, 64)}

#: Values each family can take.  A record contributes one value per family.
FACET_VALUES = {
    'device': WORDS,
    'state': CODES,
    'slotb': ('u0', 'u1', 'u2', 'u3'),
    'itemb': ('v0', 'v1', 'v2', 'v3'),
    'gapb': ('w0', 'w1', 'w2', 'w3'),
}

#: Banded families: source expression, ascending edges, bucket codes.
BAND_RULES = {
    'slotb': ('slots', (2, 5, 8), ('u0', 'u1', 'u2', 'u3')),
    'itemb': ('items+drift', (10, 30, 55), ('v0', 'v1', 'v2', 'v3')),
    'gapb': ('|slots-items|', (2, 4, 7), ('w0', 'w1', 'w2', 'w3')),
}


class Rejected(ValueError):
    """Raised when a raw save record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _source_value(source, record):
    if source.startswith('|'):
        left, right = source.strip('|').split('-')
        return abs(int(record[left]) - int(record[right]))
    if '+' in source:
        left, right = source.split('+')
        return int(record[left]) + int(record[right])
    return int(record[source])


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(facet, record):
    """Value a canonical record contributes to ``facet``."""
    rule = BAND_RULES.get(facet)
    if rule is None:
        return record[facet]
    source, edges, codes = rule
    return _band(_source_value(source, record), edges, codes)


def _text(raw, name, allowed=None):
    value = raw[name]
    if not isinstance(value, str):
        raise Rejected('bad:' + name)
    value = value.strip().lower()
    if not value:
        raise Rejected('bad:' + name)
    if allowed is not None and value not in allowed:
        raise Rejected('bad:' + name)
    return value


def _identifier(raw):
    value = raw[ID_FIELD]
    if not isinstance(value, str):
        raise Rejected('bad:' + ID_FIELD)
    value = value.strip()
    if not value or len(value) > MAX_ID:
        raise Rejected('bad:' + ID_FIELD)
    if any(ch.isspace() for ch in value):
        raise Rejected('bad:' + ID_FIELD)
    return value


def _number(raw, name):
    value = raw[name]
    if type(value) is not int:  # bool is not a count
        raise Rejected('bad:' + name)
    low, high = RANGES[name]
    if value < low or value > high:
        raise Rejected('bad:' + name)
    return value


def normalize_record(raw, meter=None):
    """Copy one raw record into canonical form, or refuse it."""
    if not isinstance(raw, dict):
        bump(meter, 'ingest_ops', len(SCHEMA))
        raise Rejected('not-a-mapping')
    out = {}
    for name in SCHEMA:
        bump(meter, 'ingest_ops')
        if name not in raw:
            raise Rejected('missing:' + name)
        if name == ID_FIELD:
            out[name] = _identifier(raw)
        elif name in ('device', 'state'):
            out[name] = _text(raw, name, FACET_VALUES[name])
        else:
            out[name] = _number(raw, name)
    return out


def normalize_request(raw, meter=None):
    """Copy one raw probe into canonical form, or refuse it."""
    if not isinstance(raw, dict):
        raise Rejected('not-a-mapping')
    rid = raw.get('rid')
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected('bad:rid')
    facet = raw.get('facet')
    if not isinstance(facet, str):
        raise Rejected('bad:facet')
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected('bad:facet')
    key = raw.get('key')
    if not isinstance(key, str):
        raise Rejected('bad:key')
    key = key.strip().lower()
    if key not in FACET_VALUES[facet]:
        raise Rejected('bad:key')
    want = raw.get('want')
    if type(want) is not int or want < 1 or want > MAX_HEAD:
        raise Rejected('bad:want')
    return {'rid': rid.strip(), 'facet': facet, 'key': key, 'want': want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}
