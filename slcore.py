"""Read-only subset of Common IO R0.2 and Bus R0.8."""
import json
from itertools import islice
from heapq import nsmallest
from operator import eq, ne, lt, le, gt, ge

TYPES = {"int": int, "string": str, "bool": bool}
OPS = dict(eq=eq, ne=ne, lt=lt, le=le, gt=gt, ge=ge)


class ContractError(ValueError):
    def __init__(self, code, field):
        super().__init__(field)
        self.code = code


def check(ok, field, code="INVALID_REQUEST"):
    if not ok:
        raise ContractError(code, field)


def keys(obj, allowed, required=()):
    check(type(obj) is dict, "object", "TYPE_MISMATCH")
    check(set(required) <= obj.keys(), "required")
    check(obj.keys() <= set(allowed), "unknown field", "UNSUPPORTED")


def validate(value, kind, nullable=False):
    check(type(kind) is str and kind in TYPES, "type", "UNSUPPORTED")
    if value is None and nullable:
        return
    check(type(value) is TYPES[kind], kind, "TYPE_MISMATCH")
    if kind == "int":
        check(-(2**63) <= value < 2**63, "int64")
    if kind == "string":
        check(value.isascii() or not any(0xd800 <= ord(c) <= 0xdfff for c in value), "unicode")


def resolve(rules, facts):
    """Return the unique matching rule ID. No implicit priorities."""
    keys(facts, facts)
    found = []
    for rule in rules:
        keys(rule, ("id", "when"), ("id", "when"))
        validate(rule["id"], "string")
        when = rule["when"]
        check(type(when) is dict, "when")
        check(when.keys() <= facts.keys(), "missing fact")
        for k, v in when.items():
            check(type(v) in (str, bool, int), "fact", "UNSUPPORTED")
            kind={str:'string',int:'int',bool:'bool'}[type(v)]
            validate(v,kind)
            validate(facts[k],kind)
        if all(facts[k] == v for k, v in when.items()):
            found.append(rule["id"])
    check(found, "rule", "NOT_FOUND")
    check(len(found) == 1, "rule", "CONFLICT")
    return found[0]


def _integer(value, encoded):
    """A JSON number is exact only inside the interoperable integer range."""
    if encoded and type(value) is str:
        check(1 <= len(value) <= 20, "int encoding")
        try:
            n = int(value)
        except ValueError:
            raise ContractError("INVALID_REQUEST", "int encoding") from None
        check(str(n) == value and abs(n) > 2**53 - 1, "int encoding")
        return n
    if encoded and type(value) is int:
        check(abs(value) <= 2**53 - 1, "int encoding")
    return value


def predicate(expr, schema, depth=0, *, encoded=False):
    check(depth < 32, "depth", "LIMIT_EXCEEDED")
    if type(expr) is dict and len(expr) == 1 and "not" in expr:
        child = predicate(expr["not"], schema, depth+1, encoded=encoded)
        return lambda row: not child(row)
    if type(expr) is dict and len(expr) == 1 and ("and" in expr or "or" in expr):
        op, items = next(iter(expr.items()))
        check(type(items) is list and items, op)
        tests = [predicate(x, schema, depth+1, encoded=encoded) for x in items]
        combine = all if op == "and" else any
        return lambda row: combine(test(row) for test in tests)
    keys(expr, ("field", "operator", "value"), ("field", "operator"))
    k, op = expr["field"], expr["operator"]
    check(type(k) is str and k in schema, "field")
    check(type(op) is str, "operator")
    if op == "is_null":
        check("value" not in expr, "value")
        return lambda row: row[k] is None
    check(op in OPS or op == "in", "operator", "UNSUPPORTED")
    check("value" in expr, "value")
    def literal(value):
        kind = schema[k][0]
        v = _integer(value, encoded) if kind == "int" else value
        validate(v, kind)
        return v

    if op == "in":
        items = expr["value"]
        check(type(items) is list, "in", "TYPE_MISMATCH")
        choices = frozenset(literal(v) for v in items)
        return lambda row: row[k] in choices
    v = literal(expr["value"])
    compare = OPS[op]
    return lambda row: row[k] is not None and compare(row[k], v)


def natural(n):
    validate(n, "int")
    check(n >= 0, "negative")
    return n


class _Desc:
    """Reverse one field while keeping the other fields and source order stable."""
    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value

    def __eq__(self, other):
        return self.value == other.value

    def __lt__(self, other):
        return self.value > other.value


def _order_key(order, schema):
    check(type(order) is list and order, "order", "UNSUPPORTED")
    specs = []
    seen = set()
    for spec in order:
        keys(spec, ("field", "direction", "nulls"), ("field",))
        name = spec["field"]
        check(type(name) is str and name in schema and name not in seen, "order field")
        seen.add(name)
        direction = spec.get("direction", "asc")
        nulls = spec.get("nulls", "last")
        check(direction in ("asc", "desc") and nulls in ("first", "last"), "order")
        specs.append((name, direction == "desc", -1 if nulls == "first" else 1))

    def key(row):
        values = []
        for field, desc, null_order in specs:
            v = row[field]
            values.append((null_order, None) if v is None else (0, _Desc(v) if desc else v))
        return tuple(values)
    return key


def run(request, rows, schema, *, _encoded=False, _page=None):
    """Schema maps authorized columns to (kind, nullable). Rows are lazy."""
    keys(request, ("op","target","select","constraints","payload","id"), ("op","target"))
    if "id" in request:
        validate(request["id"], "string")
    agg = request["op"] == "CALL" and request["target"] == "table.stats"
    check(agg or (request["op"] == "GET" and request["target"] == "table.rows"),
          "operation", "UNSUPPORTED")
    check(type(schema) is dict and schema, "schema")
    for k, spec in schema.items():
        check(type(k) is str and type(spec) is tuple and len(spec)==2, "schema")
        validate(k, "string")
        check(type(spec[0]) is str and spec[0] in TYPES and type(spec[1]) is bool, "schema")
    sel = request.get("select", {})
    keys(sel, ("fields","filter","range","limit","order"))
    order = _order_key(sel["order"], schema) if "order" in sel else None
    fields = sel.get("fields", list(schema))
    check(type(fields) is list and fields and all(type(k) is str and k in schema for k in fields), "fields")
    check(len(set(fields)) == len(fields), "duplicate fields")
    if agg:
        keys(request.get("payload"), ("sum",), ("sum",))
        col = request["payload"]["sum"]
        check(type(col) is str and col in fields and schema[col][0]=="int", "sum")
    else:
        check("payload" not in request, "payload")
    limits = request.get("constraints", {})
    keys(limits, ("max_rows",))
    def count_arg(n):
        return natural(_integer(n, _encoded))
    cap = count_arg(limits["max_rows"]) if "max_rows" in limits else 2**63-1
    test = predicate(sel["filter"], schema, encoded=_encoded) if "filter" in sel else lambda r: True
    bounds = sel.get("range", [0, 2**63-1])
    check(type(bounds) is list and len(bounds)==2, "range")
    start, end = map(count_arg, bounds) if "range" in sel else bounds
    check(start <= end, "range")
    if "limit" in sel:
        end = min(end, start + count_arg(sel["limit"]))
    if _page is not None:
        check(not agg, "paging", "UNSUPPORTED")
        start += _page["offset"]
        end = min(end, start + _page["size"] + 1)

    def matches():
        for row in rows:
            keys(row, schema, schema)
            for key, spec in schema.items():
                validate(row[key], *spec)
            if test(row):
                yield row

    count = total = valid = 0
    result = []
    if end > start:
        selected = matches()
        if order is not None:
            # nsmallest preserves original row order on ties. A producer may
            # reuse its dict, so detach only the values required past this step.
            def candidates(source):
                for ordinal, item in enumerate(source):
                    yield order(item), ordinal, (item[col] if agg else {k:item[k] for k in fields})
            best = nsmallest(min(end, start + cap + 1), candidates(selected))
            selected = ({col: value} if agg else value for _,_,value in best)
        for row in islice(selected, start, end):
            if _page is not None and count == _page["size"]:
                _page["more"] = True
                break
            count += 1
            check(count <= cap, "max_rows", "LIMIT_EXCEEDED")
            if agg:
                if row[col] is not None:
                    valid += 1
                    total += row[col]
            else:
                result.append(row if order is not None else {k:row[k] for k in fields})
    if agg:
        validate(total, "int")
        return dict(count=count, valid=valid, sum=total if valid else None)
    return result


def execute(request, rows, schema, *, _encoded=False):
    try:
        response = dict(status="OK", payload=run(request, rows, schema, _encoded=_encoded))
    except ContractError as e:
        response = dict(status="ERROR", error=dict(code=e.code, message=str(e), retryable=False))
    if type(request) is dict and type(request.get("id")) is str and not any(0xd800 <= ord(c) <= 0xdfff for c in request["id"]):
        response["id"] = request["id"]
    return response


def wire(obj):
    from decimal import Decimal
    if type(obj) is Decimal:
        check(obj.is_finite(), "decimal")
        return str(obj)
    if type(obj) is bytes:
        import base64
        return base64.b64encode(obj).decode("ascii")
    if type(obj) is int:
        validate(obj,'int')
        return str(obj) if abs(obj)>2**53-1 else obj
    if type(obj) is dict:
        check(all(type(k) is str for k in obj),"JSON keys")
        return {k:wire(v) for k,v in obj.items()}
    if type(obj) in (list,tuple):
        return [wire(v) for v in obj]
    return obj


def inline(raw, rows, schema):
    """UTF-8 request. Large integers use schema-directed strings."""
    def unique(pairs):
        obj = dict(pairs)
        check(len(obj)==len(pairs), "duplicate key")
        return obj

    try:
        check(type(raw) is bytes, "utf8", "TYPE_MISMATCH")
        req = json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                         parse_constant=lambda _: check(False,"number"))
    except ContractError as exc:
        return json.dumps(dict(status="ERROR",error=dict(code=exc.code,message=str(exc),retryable=False))).encode()
    except (ValueError, RecursionError):
        return b'{"status":"ERROR","error":{"code":"INVALID_REQUEST","message":"invalid JSON","retryable":false}}'
    return json.dumps(wire(execute(req, rows, schema, _encoded=True)),ensure_ascii=False,
                      separators=(",",":")).encode("utf-8")

def digest(data):
    from hashlib import sha256
    return sha256(data).hexdigest()

def milli(value):
    from decimal import Decimal, localcontext
    validate(value,'int')
    with localcontext() as ctx:
        ctx.prec=25
        return Decimal(value)/1000
