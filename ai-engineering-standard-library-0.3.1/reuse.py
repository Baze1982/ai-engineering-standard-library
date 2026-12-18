"""IO-04 local exact-match cache and bounded, atomic byte deltas."""
from base64 import b64encode, b64decode
from collections import OrderedDict
from dataclasses import dataclass
import json
from math import isfinite
from threading import Lock

from slcore import ContractError, check, digest, natural, validate


def _text(s):
    validate(s, 'string')
    check(s.strip(), 'empty identity')


@dataclass(frozen=True, slots=True)
class Key:
    """Authorized view of a target. Use an ACL generation identifier, never a token."""
    target: str
    schema: str
    selection: str
    access: str

    def __post_init__(self):
        for item in (self.target, self.schema, self.selection, self.access):
            _text(item)


def _identity(key, rev):
    check(type(key) is Key, 'cache key', 'TYPE_MISMATCH')
    _text(rev)
    return key, rev


def _seconds(value):
    check(type(value) is int or (type(value) is float and isfinite(value)), 'time')


class Cache:
    """Process-local, thread-safe LRU for validated immutable byte snapshots."""
    def __init__(self, max_bytes=8 * 1024 * 1024, max_entries=128):
        self._capacity = natural(max_bytes)
        self._limit = natural(max_entries)
        self._items = OrderedDict()
        self._size = 0
        self._lock = Lock()

    def _drop(self, ident):
        data = self._items.pop(ident)[0]
        self._size -= len(data)

    def get(self, key, rev, *, now, max_age=None, with_origin=False):
        ident = _identity(key, rev)
        _seconds(now)
        with self._lock:
            if ident not in self._items:
                return None
            data, expiry, created, origin = self._items[ident]
            if now >= expiry:
                self._drop(ident)
                return None
            if now < created or (max_age is not None and now-created >= max_age):
                return None
            self._items.move_to_end(ident)
            return (data,origin) if with_origin else data

    def put(self, key, rev, data, *, expires, now, origin=None):
        ident = _identity(key, rev)
        check(type(data) is bytes, 'snapshot', 'TYPE_MISMATCH')
        _seconds(now)
        _seconds(expires)
        with self._lock:
            for old in [k for k, (_, end, _, _) in self._items.items() if end <= now]:
                self._drop(old)
            if expires <= now:
                if ident in self._items:
                    self._drop(ident)
                return False
            if ident in self._items:
                check(self._items[ident][0] == data, 'revision reused', 'CONFLICT')
                self._drop(ident)
            if not self._limit or not self._capacity or len(data) > self._capacity:
                return False
            while len(self._items) >= self._limit or self._size + len(data) > self._capacity:
                self._drop(next(iter(self._items)))
            self._items[ident] = data, expires, now, origin
            self._size += len(data)
            return True

    def invalidate(self, key, rev=None):
        """Remove a single revision, or all revisions of this exact view."""
        check(type(key) is Key, 'cache key', 'TYPE_MISMATCH')
        if rev is not None:
            _text(rev)
        with self._lock:
            ids = [i for i in self._items if i[0] == key and (rev is None or rev == i[1])]
            for ident in ids:
                self._drop(ident)
            return len(ids)

    def clear(self):
        with self._lock:
            self._items.clear()
            self._size = 0


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode('utf-8')


def _binding(key):
    return digest(_json([key.target, key.schema, key.selection, key.access]))


_BLOCK = 4096
_MAX_EDITS = 1024


def _trim(old, new, start, end, stop):
    """Skip common ends without copying the entire input."""
    while start + _BLOCK <= min(end, stop) and old[start:start+_BLOCK] == new[start:start+_BLOCK]:
        start += _BLOCK
    while start < min(end, stop) and old[start] == new[start]:
        start += 1
    while start + _BLOCK <= min(end, stop) and old[end-_BLOCK:end] == new[stop-_BLOCK:stop]:
        end -= _BLOCK
        stop -= _BLOCK
    while start < min(end, stop) and old[end-1] == new[stop-1]:
        end -= 1
        stop -= 1
    return start, end, stop


def _edits(base, data):
    if base == data:
        return []
    n = len(base)
    if n != len(data):
        return [_trim(base, data, 0, n, len(data))]
    # Separate sparse changes by unchanged blocks, bounding metadata for noisy inputs.
    spans = []
    start = None
    for i in range(0, n, _BLOCK):
        if base[i:i+_BLOCK] != data[i:i+_BLOCK]:
            if start is None:
                start = i
        elif start is not None:
            spans.append(_trim(base, data, start, i, i))
            start = None
            if len(spans) >= _MAX_EDITS:
                return [_trim(base, data, 0, n, n)]
    if start is not None:
        spans.append(_trim(base, data, start, n, n))
    return spans


def make_delta(key, base_rev, base, rev, data):
    """Generate sorted non-overlapping edits in the original byte coordinates."""
    _identity(key, base_rev)
    _text(rev)
    check(type(base) is bytes and type(data) is bytes, 'snapshot', 'TYPE_MISMATCH')
    check(base_rev != rev or base == data, 'revision reused', 'CONFLICT')
    edits = [[i, j, b64encode(data[i:k]).decode('ascii')] for i, j, k in _edits(base, data)]
    return _json(dict(version='1', binding=_binding(key), base_rev=base_rev, rev=rev,
                      base_sha256=digest(base), sha256=digest(data), edits=edits))


def _require(ok):
    check(ok, 'delta', 'INTEGRITY_ERROR')


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs))
    return obj


def _parse(raw):
    try:
        obj = json.loads(raw.decode('utf-8'), object_pairs_hook=_unique)
    except (ValueError, RecursionError) as err:
        raise ContractError('INTEGRITY_ERROR', 'delta JSON') from err
    _require(type(obj) is dict and obj.keys() == {
        'version', 'binding', 'base_rev', 'rev', 'base_sha256', 'sha256', 'edits'})
    check(obj['version'] == '1', 'delta version', 'UNSUPPORTED')
    _require(type(obj['edits']) is list and len(obj['edits']) <= _MAX_EDITS)
    return obj


def apply_delta(key, base_rev, base, rev, patch, *, max_result_bytes):
    """Produce a new snapshot only after full validation. No retrieval or writes."""
    _identity(key, base_rev)
    _text(rev)
    check(type(base) is bytes and type(patch) is bytes, 'snapshot', 'TYPE_MISMATCH')
    cap = natural(max_result_bytes)
    obj = _parse(patch)
    check(obj['binding'] == _binding(key) and obj['base_rev'] == base_rev and obj['rev'] == rev,
          'view or revision', 'STALE_REFERENCE')
    _require(digest(base) == obj['base_sha256'])
    # Check final byte count before decoding or allocating replacement content.
    result_size = len(base)
    pos = 0
    for change in obj['edits']:
        _require(type(change) is list and len(change) == 3)
        i, j, text = change
        _require(type(i) is type(j) is int and pos <= i <= j <= len(base))
        _require(type(text) is str and text.isascii() and len(text) % 4 == 0)
        padding = 2 if text.endswith('==') else int(text.endswith('='))
        result_size += len(text) // 4 * 3 - padding - (j - i)
        pos = j
    check(result_size <= cap, 'max_result_bytes', 'LIMIT_EXCEEDED')
    pos = 0
    view = memoryview(base)
    parts = []
    for i, j, text in obj['edits']:
        try:
            value = b64decode(text, validate=True)
        except ValueError as err:
            raise ContractError('INTEGRITY_ERROR', 'delta bytes') from err
        _require(b64encode(value).decode('ascii') == text)
        parts.extend((view[pos:i], value))
        pos = j
    parts.append(view[pos:])
    result = b''.join(parts) if obj['edits'] else base
    _require(len(result) == result_size and digest(result) == obj['sha256'])
    check(base_rev != rev or result == base, 'revision reused', 'CONFLICT')
    return result
