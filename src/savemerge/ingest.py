"""Intake for the sec30-cloudsave-merge-pipeline pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (save, device, state, slots, items, drift).
``FACETS``
    The queryable families: (device, state, slotb, itemb, gapb).
``normalize_record(raw, meter=None) -> dict``
    Canonical record with the keys in :data:`SCHEMA`, or raises :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the readable items and the refusals, keeping the
    position and reason of every refusal.

Cost model
----------
A field costs one ``ingest_ops`` unit; a refusal pays for the fields read up
to the one that failed.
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
FACET_POOLS = {
    'device': WORDS,
    'state': CODES,
    'slotb': ('u0', 'u1', 'u2', 'u3'),
    'itemb': ('v0', 'v1', 'v2', 'v3'),
    'gapb': ('w0', 'w1', 'w2', 'w3'),
}
MAX_WANT = 6

# Band rules shared with the index: (source, edges, codes).
BANDS = {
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


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def band_value(facet, record):
    """Canonical key of one banded family for a canonical record."""
    source, edges, codes = BANDS[facet]
    if source.startswith("|"):
        left, right = source.strip("|").split("-")
        value = abs(int(record[left]) - int(record[right]))
    elif "+" in source:
        left, right = source.split("+")
        value = int(record[left]) + int(record[right])
    else:
        value = int(record[source])
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def normalize_record(raw, meter=None):
    """Copy one raw record into its canonical form or refuse it."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}

    bump(meter, "ingest_ops")
    rid = raw.get(ID_FIELD)
    if not isinstance(rid, str) or ID_FIELD not in raw:
        raise Rejected("missing:" + ID_FIELD)
    rid = rid.strip()
    if not rid or len(rid) > MAX_ID or any(ch.isspace() for ch in rid):
        raise Rejected("bad:" + ID_FIELD)
    out[ID_FIELD] = rid

    bump(meter, "ingest_ops")
    if 'device' not in raw:
        raise Rejected("missing:device")
    device = raw['device']
    if not isinstance(device, str):
        raise Rejected("bad:device")
    device = device.strip().lower()
    if device not in WORDS:
        raise Rejected("bad:device")
    out['device'] = device

    bump(meter, "ingest_ops")
    if 'state' not in raw:
        raise Rejected("missing:state")
    state = raw['state']
    if not isinstance(state, str):
        raise Rejected("bad:state")
    state = state.strip().lower()
    if state not in CODES:
        raise Rejected("bad:state")
    out['state'] = state

    for name in NUMBERS:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if not _is_int(value):
            raise Rejected("type:" + name)
        low, high = RANGES[name]
        if value < low or value > high:
            raise Rejected("range:" + name)
        out[name] = value

    return out


def normalize_request(raw, meter=None):
    """Copy one raw probe into its canonical form or refuse it."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("rid", "facet", "key", "want"):
        if name not in raw:
            raise Rejected("missing:" + name)

    rid = raw["rid"]
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected("bad:rid")
    rid = rid.strip()

    facet = raw["facet"]
    if not isinstance(facet, str):
        raise Rejected("bad:facet")
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected("bad:facet")

    key = raw["key"]
    if not isinstance(key, str):
        raise Rejected("bad:key")
    key = key.strip().lower()
    if key not in FACET_POOLS[facet]:
        raise Rejected("bad:key")

    want = raw["want"]
    if not _is_int(want) or want < 1 or want > MAX_WANT:
        raise Rejected("bad:want")

    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the ones that carry every valid field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the ones that pass the strict reader."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
