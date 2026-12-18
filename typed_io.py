"""Schema-directed IO-04 codec. The schema is a local, trusted contract."""
import base64
import json
import math
import re
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal, DecimalException

from slcore import ContractError, check, keys, validate

SAFE = (1 << 53) - 1
SCALARS = dict(bool=bool, int=int, float=float, string=str, bytes=bytes,
               decimal=Decimal, date=date, datetime=datetime, null=type(None))
CONTAINERS = {'array', 'record', 'reference', 'table'}
META = {'type', 'id', 'version', 'required', 'nullable', 'constraints', 'unit',
        'precision', 'default', 'extensions'}
LIMIT = 64


def _integer(s):
    check(len(s) <= 17 and abs(int(s)) <= SAFE, 'unsafe JSON integer')
    return int(s)


def _float(s):
    n = float(s)
    check(math.isfinite(n) and (n != 0 or Decimal(s).is_zero()), 'binary64')
    return n


def _unique(pairs):
    d = dict(pairs)
    check(len(d) == len(pairs), 'duplicate key')
    return d


def _unicode(value, depth=0):
    check(depth <= LIMIT, 'JSON depth', 'LIMIT_EXCEEDED')
    if type(value) is str:
        validate(value, 'string')
    elif type(value) is dict:
        for k, v in value.items():
            validate(k, 'string')
            _unicode(v, depth+1)
    elif type(value) is list:
        for v in value:
            _unicode(v, depth+1)


def loads(raw):
    """Strict, untyped transport JSON. Only bytes encoded as UTF-8 are valid."""
    check(type(raw) is bytes, 'bytes', 'TYPE_MISMATCH')
    try:
        data = json.loads(raw.decode('utf-8'), object_pairs_hook=_unique,
                          parse_int=_integer, parse_float=_float,
                          parse_constant=lambda _: check(False, 'non-finite'))
        _unicode(data)
        return data
    except ContractError:
        raise
    except (ValueError, RecursionError, OverflowError, DecimalException):
        raise ContractError('INVALID_REQUEST', 'JSON') from None


def _read(x, t):
    if t == 'int' and type(x) is str:
        check(len(x) <= 20 and re.fullmatch(r'-?[1-9][0-9]*', x), 'integer')
        n = int(x)
        check(abs(n) > SAFE, 'non-canonical integer')
        return n
    if t in ('date', 'datetime', 'decimal', 'bytes'):
        validate(x, 'string')
        if t == 'decimal':
            check(re.fullmatch(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]+)?', x), 'decimal')
            return Decimal(x)
        if t == 'bytes':
            b = base64.b64decode(x, validate=True)
            check(base64.b64encode(b).decode('ascii') == x, 'Base64')
            return b
        if t == 'date':
            d = date.fromisoformat(x)
            check(d.isoformat() == x, 'date')
            return d
        check(re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'
                           r'(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-5][0-9])', x), 'datetime')
        return datetime.fromisoformat(x)
    return x


def _scalar(x, spec, mode):
    t = spec['type']
    if mode == 'read':
        x = _read(x, t)
    check(type(x) is SCALARS[t], t, 'TYPE_MISMATCH')
    if t in ('string', 'int'):
        validate(x, t)
    elif t == 'float':
        check(math.isfinite(x), t)
    elif t == 'decimal':
        check(x.is_finite(), t)
        if 'precision' in spec:
            check(len(x.as_tuple().digits) <= spec['precision'], 'precision')
    elif t == 'datetime':
        offset = x.utcoffset()
        check(offset is not None and offset.total_seconds() % 60 == 0, 'timezone')
    c = spec.get('constraints', {})
    if 'min' in c:
        check(x >= c['min'], 'min')
    if 'max' in c:
        check(x <= c['max'], 'max')
    if 'enum' in c:
        check(x in c['enum'], 'enum')
    if t in ('string', 'bytes'):
        _length(len(x), c)
    if mode == 'write':
        if t == 'bytes':
            return base64.b64encode(x).decode('ascii')
        if t in ('date', 'datetime'):
            return x.isoformat()
        if t == 'decimal' or (t == 'int' and abs(x) > SAFE):
            return str(x)
    return x


def _length(size, c):
    check(c.get('min_length', 0) <= size <= c.get('max_length', size), 'length')


def _map(items, convert):
    # Keep identity on the DIRECT path when no defaults are applied.
    check(type(items) is list, 'array', 'TYPE_MISMATCH')
    result = items
    for i, item in enumerate(items):
        out = convert(item)
        if out is not item:
            if result is items:
                result = items.copy()
            result[i] = out
    return result


def _record(obj, fields, mode, columns=False):
    check(type(obj) is dict, 'record', 'TYPE_MISMATCH')
    check(obj.keys() <= fields.keys(), 'unknown field', 'UNSUPPORTED')
    result = obj
    for k, spec in fields.items():
        if k not in obj:
            check(not spec.get('required', True), 'required')
            if 'default' not in spec:
                continue
            if result is obj:
                result = obj.copy()
            # Defaults are native values, including when a JSON key is absent.
            result[k] = _visit(deepcopy(spec['default']), spec,
                               'write' if mode == 'write' else 'native')
            continue
        old = obj[k]
        new = (_map(old, lambda v: _visit(v, spec, mode)) if columns
               else _visit(old, spec, mode))
        if new is not old:
            if result is obj:
                result = obj.copy()
            result[k] = new
    return result


def _visit(value, spec, mode):
    if value is None and spec.get('nullable', False):
        return None
    t = spec['type']
    if t in SCALARS:
        return _scalar(value, spec, mode)
    if t in ('record', 'reference'):
        return _record(value, spec['fields'], mode)
    constraints = spec.get('constraints', {})
    if t == 'table' and spec.get('layout') == 'columns':
        result = _record(value, spec['fields'], mode, True)
        sizes = {len(column) for column in result.values()}
        check(len(sizes) == 1, 'column lengths')
        _length(sizes.pop(), constraints)
        return result
    check(type(value) is list, 'array', 'TYPE_MISMATCH')
    _length(len(value), constraints)
    if t == 'array':
        return _map(value, lambda v: _visit(v, spec['items'], mode))
    return _map(value, lambda row: _record(row, spec['fields'], mode))


def _name(name):
    validate(name, 'string')
    check(name.strip(), 'empty name')


def _schema(spec, depth=0, field=False):
    check(depth < LIMIT // 2, 'schema depth', 'LIMIT_EXCEEDED')
    check(type(spec) is dict, 'schema', 'TYPE_MISMATCH')
    t = spec.get('type')
    check(type(t) is str and (t in SCALARS or t in CONTAINERS), 'type', 'UNSUPPORTED')
    extra = {'array': {'items'}, 'record': {'fields'}, 'reference': {'fields'},
             'table': {'fields', 'layout'}}.get(t, set())
    keys(spec, META | extra, ('type',))
    for k in ('id', 'version', 'unit'):
        if k in spec:
            _name(spec[k])
    for k in ('required', 'nullable'):
        if k in spec:
            validate(spec[k], 'bool')
    if 'extensions' in spec:
        ext = spec['extensions']
        check(type(ext) is dict, 'extensions')
        for k in ext:
            _name(k)
            check('.' in k or ':' in k, 'extension namespace')
    if 'precision' in spec:
        p = spec['precision']
        check(t == 'decimal' and type(p) is int and p > 0, 'precision')
    if t == 'array':
        _schema(spec.get('items'), depth+1)
    if t in ('record', 'reference', 'table'):
        fields = spec.get('fields')
        check(type(fields) is dict and (fields or t == 'record'), 'fields')
        layout = spec.get('layout', 'rows')
        check(layout in ('rows', 'columns'), 'layout', 'UNSUPPORTED')
        for name, child in fields.items():
            _name(name)
            _schema(child, depth+1, field=True)
            if layout == 'columns':
                check(child.get('required', True), 'optional column', 'UNSUPPORTED')
    c = spec.get('constraints', {})
    supported = {'enum'} if t in SCALARS else set()
    if t in ('int', 'float', 'decimal', 'date', 'datetime'):
        supported.update(('min', 'max'))
    if t in ('string', 'bytes', 'array', 'table'):
        supported.update(('min_length', 'max_length'))
    keys(c, supported)
    base = dict(spec, constraints={})
    for k in ('min', 'max'):
        if k in c:
            _scalar(c[k], base, 'native')
    for k in ('min_length', 'max_length'):
        if k in c:
            check(type(c[k]) is int and c[k] >= 0, k)
    for lo, hi in [('min', 'max'), ('min_length', 'max_length')]:
        if lo in c and hi in c:
            check(c[lo] <= c[hi], 'constraint range')
    if 'enum' in c:
        check(type(c['enum']) is list and c['enum'], 'enum')
        for v in c['enum']:
            _scalar(v, base, 'native')
    if 'default' in spec:
        check(field and not spec.get('required', True), 'default needs optional field')
        _visit(spec['default'], spec, 'native')


def _convert(value, schema, mode):
    try:
        _schema(schema)
        return _visit(value, schema, mode)
    except ContractError:
        raise
    except (ValueError, TypeError, OverflowError, RecursionError, DecimalException):
        raise ContractError('INVALID_REQUEST', 'typed value') from None


def validate_native(value, schema):
    return _convert(value, schema, 'native')


def encode(value, schema):
    obj = _convert(value, schema, 'write')
    return json.dumps(obj, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def decode(raw, schema):
    return _convert(loads(raw), schema, 'read')


def check_schema(schema):
    """Validate declarations before reading a source."""
    try:
        _schema(schema)
    except ContractError:
        raise
    except (ValueError, TypeError, OverflowError, RecursionError, DecimalException):
        raise ContractError('INVALID_REQUEST', 'schema') from None
