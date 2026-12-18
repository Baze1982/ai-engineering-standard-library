"""Response negotiation for typed, local callers. Lengths exclude envelope."""
import json,sqlite3
from slcore import check,keys,wire,natural,ContractError,digest
from communication import CommitUnknown

def invoke(fn,*args,**kwargs):
    try:
        return dict(status='OK',payload=fn(*args,**kwargs))
    except CommitUnknown:
        return dict(status='UNKNOWN',payload=dict(state='HOLD',reason='inspect durable record'))
    except ContractError as e:
        return dict(status='ERROR',error=dict(code=e.code,message=str(e),retryable=False))
    except sqlite3.Error:
        return dict(status='ERROR',error=dict(code='INTERNAL_ERROR',message='database',retryable=False))

def encode(value):
    try:
        return json.dumps(wire(value),ensure_ascii=False,allow_nan=False,
                          separators=(',',':')).encode()
    except (TypeError,ValueError,RecursionError) as e:
        if isinstance(e,ContractError):
            raise
        raise ContractError('INVALID_REQUEST','JSON') from e

def transfer(value,accept=None,limits=None):
    accept={} if accept is None else accept
    limits={} if limits is None else limits
    keys(accept,['mode','encoding'])
    keys(limits,['max_payload_bytes','max_result_bytes'])
    for n in limits.values():
        natural(n)
    for options in accept.values():
        check(type(options) is list and all(type(x) is str for x in options),'accept')
    def allows(m,e):
        return m in accept.get('mode',[m]) and e in accept.get('encoding',[e])
    if allows('DIRECT','native') and (not limits or type(value) is bytes):
        mode,encoding,out='DIRECT','native',value
    elif allows('INLINE','json'):
        mode,encoding,out='INLINE','json',encode(value)
    else:
        raise ContractError('UNSUPPORTED','transfer')
    if limits:
        result_size=len(value) if type(value) is bytes else len(out)
        check(len(out)<=limits.get('max_payload_bytes',2**63-1) and
              result_size<=limits.get('max_result_bytes',2**63-1),'capacity','LIMIT_EXCEEDED')
    return dict(mode=mode,encoding=encoding,payload=out)

def frames(data,size,*,max_payload_bytes):
    check(type(data) is bytes and natural(size)>0,'stream')
    check(len(data)<=natural(max_payload_bytes),'capacity','LIMIT_EXCEEDED')
    rev=digest(data)
    for seq,i in enumerate(range(0,max(1,len(data)),size)):
        yield dict(seq=seq,rev=rev,final=i+size>=len(data),data=data[i:i+size])

def assemble(parts,rev,*,max_result_bytes):
    cap=natural(max_result_bytes)
    buf=bytearray()
    done=False
    for i,f in enumerate(parts):
        keys(f,('seq','rev','data','final'),('seq','rev','data','final'))
        check(not done and natural(f['seq'])==i and f['rev']==rev and type(f['final']) is bool
              and type(f['data']) is bytes,'frame','INTEGRITY_ERROR')
        check(len(buf)+len(f['data'])<=cap,'capacity','LIMIT_EXCEEDED')
        buf.extend(f['data'])
        done=f['final']
    check(done and digest(buf)==rev,'stream','INTEGRITY_ERROR')
    return bytes(buf)

def delta(base,base_rev,rev,start,end,replacement,*,max_result_bytes):
    check(type(base) is bytes and type(replacement) is bytes,'bytes')
    check(digest(base)==base_rev,'base','STALE_REFERENCE')
    check(natural(start)<=natural(end)<=len(base),'range')
    check(len(base)-end+start+len(replacement)<=natural(max_result_bytes),'capacity','LIMIT_EXCEEDED')
    out=base[:start]+replacement+base[end:]
    check(digest(out)==rev,'delta','INTEGRITY_ERROR')
    return out

# R0.3 typed, versioned path. Legacy transfer/frames/assemble remain compatible.
from routing import Channel, Costs, Budget, CAPABILITIES, ROUTES
from streaming import FileStream
from reuse import Key, Cache, make_delta, apply_delta
from typed_io import encode as encode_typed, decode as decode_typed
