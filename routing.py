"""IO-04 local response contract. Trusted configuration, untrusted payloads."""
from __future__ import annotations
import json
import secrets
import hmac
import math
import time
from copy import deepcopy
from dataclasses import dataclass

from typing import Callable

import adapter
from slcore import natural, validate, keys, check, ContractError, digest

_LOCAL_REF_KEY = secrets.token_bytes(32)
RUNTIME = '0.3.0'
MAX = (1 << 63) - 1
CAPABILITIES = {
    'bus': RUNTIME,
    'extensions': ('Core','Select','Ref','Cache','Delta','Stream','Monitor'),
    'modes': ('DIRECT','INLINE','REF'),
    'contracts': ('native-owned','json','binary','local-fd'),
    'versions': 'exact',
    'defaults': ('DIRECT','SINGLE','FULL'),
}
# These are actual combinations, not an unconditional Cartesian product.
ROUTES = {
    'direct': ('DIRECT','native','SINGLE','FULL'),
    'json': ('INLINE','json','SINGLE','FULL'),
    'binary': ('INLINE','binary','SINGLE','FULL'),
    'reference': ('REF','json','SINGLE','FULL'),
    'patch': ('INLINE','json','SINGLE','DELTA'),
    'stream': ('INLINE','binary','STREAM','FULL'),
    'patch_stream': ('INLINE','json','STREAM','DELTA'),
}
ATTRS = ('mode','encoding','unit','scope')



def _text(s):
    validate(s, 'string')
    check(s.strip(), 'identifier')
    return s


def _number(n):
    check(type(n) in (float,int) and 0 <= n <= MAX and math.isfinite(n), 'time/cost')
    return n


def _schema_repr(obj):
    # Preserve scalar type distinctions in native defaults and constraints.
    from datetime import date, datetime
    from decimal import Decimal
    if type(obj) is dict:
        check(all(type(k) is str for k in obj),'schema keys')
        return ['map',[[k,_schema_repr(v)] for k,v in sorted(obj.items())]]
    if type(obj) is list:
        return ['list',[_schema_repr(v) for v in obj]]
    check(type(obj) in (str,int,float,bool,type(None),bytes,date,datetime,Decimal),'schema value')
    return [type(obj).__name__,obj.hex() if type(obj) is bytes else str(obj)]


def _canonical(value):
    try:
        return json.dumps(value,sort_keys=True,allow_nan=False,ensure_ascii=False,
                          separators=(',',':')).encode()
    except (RecursionError,ValueError,TypeError):
        raise ContractError('INVALID_REQUEST','metadata') from None


class Budget:
    """Shared end-to-end expiry. Seconds on the monotonic clock."""
    def __init__(self, limits=None, *, cancelled=None, clock=time.monotonic):
        limits={} if limits is None else limits
        keys(limits,('max_result_bytes','max_payload_bytes','max_rows','timeout','deadline'))
        self.result=natural(limits.get('max_result_bytes',MAX))
        self.payload=natural(limits.get('max_payload_bytes',MAX))
        self.rows=natural(limits['max_rows']) if 'max_rows' in limits else None
        self.bounded='max_result_bytes' in limits or 'max_payload_bytes' in limits
        self.clock=clock
        check(cancelled is None or callable(cancelled),'cancelled')
        self.stop=cancelled
        self.end=min(_number(limits.get('deadline',MAX)),
                     clock()+_number(limits.get('timeout',MAX)))
        self.poll()

    def poll(self):
        check(not self.stop or not self.stop(), 'cancelled','CANCELLED')
        check(self.clock()<self.end,'deadline','TIMEOUT')

    def size(self,wire,result):
        check(wire<=self.payload and result<=self.result,'capacity','LIMIT_EXCEEDED')
        self.poll()


def compatible(accept, *, schema, contract, allowed):
    """Intersect complete route tuples. Never pair a mode with a foreign codec."""
    keys(accept, ATTRS+('bus','schema','contract'))
    for k,values in accept.items():
        check(type(values) is list and all(type(v) is str for v in values),k)
    for k,v in (('bus',RUNTIME),('schema',schema),('contract',contract)):
        check(k not in accept or v in accept[k],k,'UNSUPPORTED')
    result=[]
    for r in allowed:
        check(r in ROUTES,'capability','UNSUPPORTED')
        if all(k not in accept or v in accept[k] for k,v in zip(ATTRS,ROUTES[r])):
            result.append(r)
    check(result,'routes','UNSUPPORTED')
    return result


@dataclass(frozen=True)
class Costs:
    """Comparative cost, in caller-calibrated units per byte plus setup per route."""
    wire: float=1
    tx_read: float=0
    rx_read: float=1
    encode: float=0
    decode: float=0
    patch_per_byte: float=0
    ref_setup: float=0

    def __post_init__(self):
        for v in vars(self).values():
            _number(v)

    def estimate(self,*,wire,source=0,extra=0,encoded=0,decoded=0):
        return sum(_number(x)*n for x,n in zip(
            (self.wire,self.tx_read,self.rx_read,self.encode,self.decode),
            (wire,source,extra,encoded,decoded)))


def _scope(key):
    return digest(_canonical([key.target,key.schema,key.selection,key.access]))


def _row_count(value,schema):
    if value is None:
        return 0
    if schema['type']=='array':
        return len(value)
    if schema['type']=='table':
        if schema.get('layout','rows')=='columns':
            return len(next(iter(value.values()),()))
        return len(value)
    raise ContractError('UNSUPPORTED','max_rows')


def _range(bounds):
    check(type(bounds) in (tuple,list) and len(bounds)==2,'range')
    a,b=map(natural,bounds)
    check(a<=b,'range')
    return a,b


def _grant(grants,asset):
    check(grants is not None and (asset,'file.bytes') in grants,'grant','ACCESS_DENIED')
    try:
        return adapter.observe(grants[asset,'file.bytes'][0].fileno())
    except (OSError,ValueError):
        raise ContractError('TRANSPORT_ERROR','source unavailable') from None


def _ok(r):
    if r['status']!='OK':
        code=r['error']['code']
        raise ContractError('STALE_REFERENCE' if code=='CONFLICT' else code,'source')
    return r['payload']


class Channel:
    """One authorized, version-pinned result. Methods are synchronous, single owner."""
    def __init__(self, *, target, rev, access, authorize: Callable, schema=None,
                 selection='*', contract='1.0.0', accept=None, limits=None,
                 allowed=tuple(ROUTES), fixed=None, cache=None, ttl=0,
                 cancelled=None, clock=time.monotonic, wall=time.time,
                 chunk_size=65536, costs=None, monitor=False, expected_sha256=None):
        from reuse import Key
        self.budget=Budget(limits,cancelled=cancelled,clock=clock)
        self.wall=wall
        self.ttl=_number(ttl)
        self.cache=cache
        self.schema=deepcopy({'type':'bytes'} if schema is None else schema)
        check(type(self.schema) is dict and 'type' in self.schema,'schema')
        from typed_io import check_schema
        check_schema(self.schema)
        self.blob=self.schema['type']=='bytes' and not self.schema.get('nullable',False)
        if self.budget.rows is not None:
            check(self.schema['type'] in ('array','table'),'max_rows','UNSUPPORTED')
        self.expected_sha256=expected_sha256
        if expected_sha256 is not None:
            check(self.blob and type(expected_sha256) is str and len(expected_sha256)==64
                  and all(c in '0123456789abcdef' for c in expected_sha256),'expected_sha256')
        self.rev=_text(rev)
        self.contract=_text(contract)
        self.schema_id=_text(self.schema.get('id',self.schema['type']))+'@'+_text(self.schema.get('version','1.0.0'))
        schema_key=digest(_canonical([RUNTIME,contract,_schema_repr(self.schema)]))
        self.key=Key(_text(target),schema_key,_text(selection),_text(access))
        self.binding=_scope(self.key)
        self.authorize=authorize
        check(callable(authorize),'authorization')
        routes=compatible({} if accept is None else accept,schema=self.schema_id,
                          contract=contract,allowed=allowed)
        if fixed is not None:
            check(fixed in routes,'fixed route','UNSUPPORTED')
            routes=[fixed]
        if not self.blob:
            routes=[r for r in routes if r=='json' or (r=='direct' and not self.budget.bounded)]
        check(routes,'routes','UNSUPPORTED')
        self.routes=tuple(routes)
        self.chunk=natural(chunk_size)
        check(self.chunk,'chunk_size')
        self.costs=costs if costs is not None else Costs()
        check(isinstance(self.costs,Costs),'costs')
        self.stats={} if monitor else None

    def _guard(self):
        self.budget.poll()
        check(self.authorize(self.key,self.rev) is True,'authorization','ACCESS_DENIED')
        self.budget.poll()

    def _metric(self,k,n):
        if self.stats is not None:
            self.stats[k]=self.stats.get(k,0)+n

    def _wrap(self,route,payload,**extra):
        self._guard()
        if self.stats is not None:
            self.stats['route']=route
        return dict(bus=RUNTIME,contract=self.contract,schema=self.schema_id,
                    binding=self.binding,rev=self.rev,route=route,
                    **dict(zip(ATTRS,ROUTES[route])),payload=payload,**extra)

    def _typed(self,value):
        from typed_io import validate_native
        result=validate_native(value,self.schema)
        if self.budget.rows is not None:
            check(_row_count(result,self.schema)<=self.budget.rows,'rows','LIMIT_EXCEEDED')
        return result

    def _cached(self,rev,*,grants=None,full=False):
        if self.cache is None:
            return None
        if rev!=self.rev and self.authorize(self.key,rev) is not True:
            return None
        hit=self.cache.get(self.key,rev,now=self.wall(),max_age=self.ttl or None,with_origin=True)
        if hit is None:
            return None
        data,origin=hit
        if origin=='local-fd' or (full and self.routes==('reference',)):
            # File cache hits must still have a live grant to the same source revision.
            if not full:
                return None
            check(_grant(grants,self.key.target)['rev']==rev,'revision','STALE_REFERENCE')
        return data

    def _verify_expected(self,data):
        if self.expected_sha256 is not None:
            check(digest(data)==self.expected_sha256,'result digest','INTEGRITY_ERROR')
        return data

    def _base_guard(self,rev,base):
        if rev is not None:
            check(base is not None and self._cached(rev) is base,'base unavailable','STALE_REFERENCE')

    def _store(self,value,expiry):
        if self.cache is not None and self.ttl and self.blob:
            now=self.wall()
            self.cache.put(self.key,self.rev,value,now=now,
                           origin='local-fd' if expiry is not None else None,
                           expires=min(now+self.ttl,expiry) if expiry is not None else now+self.ttl)

    def _packet(self,route,payload,result_size,*,pinned=None,**extra):
        n=len(payload)
        self.budget.size(n,result_size)
        self._metric('payload_bytes',n)
        if ROUTES[route][2]=='STREAM':
            from streaming import stream_bytes
            extra['wire_rev']=digest(payload)
            chunks=stream_bytes(payload,chunk_size=self.chunk,_digest=extra['wire_rev'],
                                max_payload_bytes=self.budget.payload,
                                max_result_bytes=self.budget.payload)
            payload=self._checked(chunks,extra.get('base_rev'),pinned)
        self._base_guard(extra.get('base_rev'),pinned)
        return self._wrap(route,payload,**extra)

    def _checked(self,parts,base_rev=None,base=None):
        it=iter(parts)
        while True:
            self._guard()
            self._base_guard(base_rev,base)
            try:
                part=next(it)
            except StopIteration:
                break
            self._guard()
            self._base_guard(base_rev,base)
            check(type(part) is dict and type(part.get('data')) is bytes and
                  (part['data'] or part.get('final') is True),'stream frame','INTEGRITY_ERROR')
            yield part
        self._guard()
        self._base_guard(base_rev,base)

    def send(self,value,*,base_rev=None):
        """Choose a full or delta representation. No acquisition of extra resources."""
        from typed_io import encode
        from reuse import make_delta
        self._guard()
        routes=self.routes
        if not self.blob:
            if 'direct' in routes:
                return self._wrap('direct',self._typed(value))
            if self.budget.rows is not None:
                value=self._typed(value)
            raw=encode(value,self.schema)
            return self._packet('json',raw,len(raw))
        data=self._verify_expected(self._typed(value))
        n=len(data)
        check(n<=self.budget.result,'result','LIMIT_EXCEEDED')
        if 'direct' in routes and n<=self.budget.payload:
            return self._packet('direct',data,n)
        # Prefer binary for bytes. JSON expands Base64. STREAM is pull-driven.
        full=next((r for r in ('binary','stream','json') if r in routes),None)
        patch=next((r for r in ('patch','patch_stream') if r in routes),None)
        full_len=2+4*((n+2)//3) if full=='json' else n
        fits=full is not None and full_len<=self.budget.payload
        full_cost=self.costs.estimate(wire=full_len,encoded=n if full=='json' else 0,
                                      decoded=n if full=='json' else 0)
        patch_floor=n*self.costs.patch_per_byte
        if patch and base_rev is not None and (not fits or patch_floor<full_cost):
            base=self._cached(_text(base_rev))
            if base is not None:
                raw=make_delta(self.key,base_rev,base,self.rev,data)
                self.budget.poll()
                if len(raw)<=self.budget.payload and (not fits or
                    patch_floor+self.costs.estimate(wire=len(raw),encoded=len(raw),decoded=len(raw)) < full_cost):
                    return self._packet(patch,raw,n,base_rev=base_rev,pinned=base)
                check(fits,'payload','LIMIT_EXCEEDED')
            elif full is None:
                raise ContractError('STALE_REFERENCE','base')
        check(full is not None,'no permitted full route','UNSUPPORTED')
        check(fits,'payload','LIMIT_EXCEEDED')
        return self._packet(full,encode(data,self.schema) if full=='json' else data,n)

    def _bounds(self,meta,bounds):
        a,b=_range(bounds)
        check(meta['rev']==self.rev,'revision','STALE_REFERENCE')
        check(b<=meta['size'],'range')
        selection='*' if (a,b)==(0,meta['size']) else f'{a}:{b}'
        check(self.key.selection==selection,'scope','ACCESS_DENIED')
        check(b-a<=self.budget.result,'result','LIMIT_EXCEEDED')
        c=self.schema.get('constraints',{})
        check(c.get('min_length',0)<=b-a<=c.get('max_length',MAX),'length')
        return a,b

    def send_file(self,grants,bounds,*,expires,base_rev=None,expected_sha256=None):
        """Use descriptor only when allowed; no body read when REF wins."""
        self._guard()
        check(self.blob,'file contract','UNSUPPORTED')
        meta=_grant(grants,self.key.target)
        a,b=self._bounds(meta,bounds)
        n=b-a
        alts=[r for r in self.routes if r!='reference']
        full=any(r in alts for r in ('direct','binary','json','stream'))
        direct='direct' in alts
        json_only=not any(r in alts for r in ('direct','binary','stream'))
        size=2+4*((n+2)//3) if json_only else n
        fits=full and size<=self.budget.payload
        can_patch=(base_rev is not None and any(r in alts for r in ('patch','patch_stream'))
                   and self._cached(base_rev) is not None)
        if expected_sha256 is not None:
            check(type(expected_sha256) is str and len(expected_sha256)==64
                  and all(c in '0123456789abcdef' for c in expected_sha256),'sha256')
        if 'reference' in self.routes and not (direct and fits and self.costs.tx_read==0):
            check(_number(expires)>self.wall(),'expired','STALE_REFERENCE')
            check(max(b,expires)<2**53,'reference metadata','UNSUPPORTED')
            ref=dict(provider='local-fd',asset=self.key.target,rev=self.rev,
                     bounds=[a,b],expires=expires,sha256=expected_sha256)
            ref['mac']=self._sign(ref)
            raw=_canonical(ref)
            cost=self.costs
            if len(raw)<=self.budget.payload and (not fits or
                cost.ref_setup+cost.estimate(wire=len(raw),extra=n,encoded=len(raw),decoded=len(raw)) <
                cost.estimate(wire=0 if direct else size,source=n,
                              encoded=n if json_only else 0,decoded=n if json_only else 0)):
                return self._packet('reference',raw,n)
        if not full and 'reference' not in self.routes:
            check(can_patch,'base','STALE_REFERENCE')
        check(fits or can_patch,'payload','LIMIT_EXCEEDED')
        data=self._read(grants,a,b,'tx_source_read')
        if expected_sha256 is not None:
            check(digest(data)==expected_sha256,'digest','INTEGRITY_ERROR')
        return self.send(data,base_rev=base_rev)

    def _read(self,grants,a,b,metric):
        self._guard()
        req=dict(op='GET',target='file.bytes',asset=self.key.target,
                 expected_rev=self.rev,select={'range':[a,b]})
        response=adapter.execute(req,grants,budget=b-a)
        self._metric(metric,response['metrics']['bytes_read'])
        self.budget.poll()
        return _ok(response)

    def _sign(self,ref):
        return hmac.digest(_LOCAL_REF_KEY,_canonical([self.binding,ref]),'sha256').hex()

    def _resolve(self,raw,grants):
        from typed_io import loads
        ref=loads(raw)
        fields=('provider','asset','rev','bounds','expires','sha256','mac')
        keys(ref,fields,fields)
        mac=ref.pop('mac')
        check(type(mac) is str and mac.isascii() and hmac.compare_digest(mac,self._sign(ref)),
              'reference integrity','INTEGRITY_ERROR')
        check(ref['provider']=='local-fd','provider','UNSUPPORTED')
        check(ref['asset']==self.key.target and ref['rev']==self.rev,'reference','STALE_REFERENCE')
        expiry=_number(ref['expires'])
        check(self.wall()<expiry,'expired','STALE_REFERENCE')
        a,b=self._bounds(_grant(grants,self.key.target),ref['bounds'])
        data=self._read(grants,a,b,'rx_extra_read')
        if ref['sha256'] is not None:
            check(digest(data)==ref['sha256'],'digest','INTEGRITY_ERROR')
        check(self.wall()<expiry,'expired','STALE_REFERENCE')
        return data,expiry

    def receive(self,packet,*,grants=None):
        """Independent receiver-side permissions, revision, size and integrity checks."""
        from typed_io import decode
        from reuse import apply_delta
        from bus import assemble
        self._guard()
        check(type(packet) is dict,'packet')
        route=packet.get('route')
        check(type(route) is str and route in self.routes,'route','UNSUPPORTED')
        mode,encoding,unit,scope=ROUTES[route]
        fields=('bus','contract','schema','binding','rev','route','payload')+ATTRS
        if scope=='DELTA':
            fields+=('base_rev',)
        if unit=='STREAM':
            fields+=('wire_rev',)
        keys(packet,fields,fields)
        check((packet['bus'],packet['contract'],packet['schema'])==
              (RUNTIME,self.contract,self.schema_id),'version','UNSUPPORTED')
        check(packet['binding']==self.binding and packet['rev']==self.rev,
              'target, scope or revision','STALE_REFERENCE')
        check(tuple(packet[k] for k in ATTRS)==ROUTES[route],'attributes','INTEGRITY_ERROR')
        raw=packet['payload']
        expiry=None
        base_rev=base=None
        if scope=='DELTA':
            base_rev=_text(packet['base_rev'])
            base=self._cached(base_rev)
            check(base is not None,'base','STALE_REFERENCE')
        if unit=='STREAM':
            cap=self.budget.payload
            if scope=='FULL':
                cap=min(cap,self.budget.result)
            check(hasattr(raw,'__iter__'),'frames')
            raw=assemble(self._checked(raw,base_rev,base),packet['wire_rev'],max_result_bytes=cap)
        if mode!='DIRECT' or self.blob:
            check(type(raw) is bytes,'wire bytes','TYPE_MISMATCH')
            self.budget.size(len(raw),0)
        if route=='reference':
            result,expiry=self._resolve(raw,grants)
        elif scope=='DELTA':
            result=apply_delta(self.key,base_rev,base,self.rev,raw,
                               max_result_bytes=self.budget.result)
        elif route=='json':
            if self.blob:
                # Canonical Base64 string: reject oversized input before expansion.
                check(len(raw)<=2+4*((self.budget.result+2)//3),'result','LIMIT_EXCEEDED')
            result=decode(raw,self.schema)
            if not self.blob and self.budget.result<MAX:
                from typed_io import encode
                self.budget.size(len(raw),len(encode(result,self.schema)))
            if self.budget.rows is not None:
                check(_row_count(result,self.schema)<=self.budget.rows,'rows','LIMIT_EXCEEDED')
        else:
            result=self._typed(raw)
        if self.blob:
            self.budget.size(len(raw),len(result))
            if route not in ('direct','binary','stream','json'):
                self._typed(result)
            self._verify_expected(result)
            self._metric('result_bytes',len(result))
        self._guard()
        if expiry is not None:
            check(self.wall()<expiry,'expired','STALE_REFERENCE')
        self._base_guard(base_rev,base)
        self._store(result,expiry)
        return result

    def fetch(self,provider,*,grants=None):
        """Lazy read. Provider runs at most once; no implicit retry or full fallback."""
        self._guard()
        if self.blob and self.cache is not None and self.ttl:
            hit=self._cached(self.rev,grants=grants,full=True)
            if hit is not None:
                self.budget.size(0,len(hit))
                self._metric('hits',1)
                self._guard()
                return self._verify_expected(self._typed(hit))
        self._metric('calls',1)
        return self.receive(provider(),grants=grants)
