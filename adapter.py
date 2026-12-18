"""Read-only local adapter. Trusted caller supplies open binary files."""
import os, stat, json
from slcore import check, keys, natural, validate, ContractError, run, digest

CAP = dict(adapter_id='local-ro', version='0.3', category=['AD-DATA','AD-STORAGE'],
           provider='POSIX regular file / UTF-8 JSONL',
           contracts={'Common IO R0.2 / Bus R0.8':['GET file.metadata','GET file.bytes',
                      'GET table.rows','CALL table.stats']},
           select={'native':['byte range','metadata'],'emulated':['filter','fields','order','range','limit','sum','page'],
                   'unsupported':['source SQL']},
           transfer=['DIRECT','SINGLE','FULL'], limits='scan budget per call, max_result_bytes only for file.bytes, max_rows for tables',
           consistency={'stat comparison':'native','snapshot':'unsupported','atomic update':'unsupported'},
           effects='read only, no retries, no cancel or observe',auth='caller-granted file descriptor')

def observe(fd):
    s=os.fstat(fd)
    check(stat.S_ISREG(s.st_mode),'file','UNSUPPORTED')
    return dict(size=s.st_size,rev='/'.join(map(str,(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns))))

def unique(items):
    d=dict(items)
    check(len(d)==len(items),'duplicate','INTEGRITY_ERROR')
    return d

def lines(fd,size,budget,metrics):
    pos=0
    pending=bytearray()
    while pos<size:
        check(pos<budget,'scan','LIMIT_EXCEEDED')
        chunk=os.pread(fd,min(65536,size-pos,budget-pos),pos)
        check(chunk,'short read','INTEGRITY_ERROR')
        pos+=len(chunk)
        metrics['bytes_read']=pos
        start=0
        while (end:=chunk.find(b'\n',start))>=0:
            pending.extend(chunk[start:end])
            yield parse(pending)
            pending.clear()
            start=end+1
        pending.extend(chunk[start:])
    if pending:
        yield parse(pending)

def parse(line):
    try:
        return json.loads(line.decode('utf8'),object_pairs_hook=unique,
                          parse_constant=lambda x: check(False,'number'))
    except (ValueError,RecursionError):
        raise ContractError('INTEGRITY_ERROR','JSONL') from None

def page(req, grants, *, budget, page_size, cursor=None):
    """Return one complete page. Cursor is integrity metadata, never authorization."""
    return _execute(req, grants, budget=budget, paging=(page_size, cursor))


def _page_context(req, schema, rev, paging):
    size, cursor = paging
    check(req['target']=='table.rows', 'page target', 'UNSUPPORTED')
    check('expected_rev' in req, 'expected_rev')
    check(natural(size)>0, 'page_size')
    # Include column order, as fields may default to the schema's own order.
    try:
        signature = json.dumps([[(k,v) for k,v in schema.items()],
                                {k:v for k,v in req.items() if k!='id'}],
                               sort_keys=True, allow_nan=False).encode('ascii')
    except (AttributeError, TypeError, ValueError, RecursionError):
        raise ContractError('INVALID_REQUEST','page metadata') from None
    query = digest(signature)

    def make(offset):
        return dict(rev=rev, next=offset, binding=digest(f'{query}/{offset}'.encode()))

    offset = 0
    if cursor is not None:
        fields = ('rev','next','binding')
        keys(cursor, fields, fields)
        offset = natural(cursor['next'])
        check(offset>0 and cursor==make(offset), 'cursor', 'STALE_REFERENCE')
    return dict(offset=offset,size=size,more=False), make


def execute(req, grants, *, budget):
    return _execute(req, grants, budget=budget, paging=None)


def _execute(req, grants, *, budget, paging):
    """grants maps (asset,target) to (open binary file, authorized schema)."""
    out={'metrics':{'bytes_read':0}}
    try:
        natural(budget)
        keys(req,('id','asset','target','op','expected_rev','select','constraints','payload','accept'),
             ('asset','target','op'))
        q=req.copy()
        if 'id' in q:
            validate(q['id'],'string')
            out['id']=q['id']
        accept=q.pop('accept',{})
        keys(accept,('mode','encoding'))
        for k,v in [('mode','DIRECT'),('encoding','native')]:
            a=accept.get(k,[v])
            check(type(a) is list and all(type(x) is str for x in a),'accept')
            check(v in a,k,'UNSUPPORTED')
        asset=q.pop('asset')
        target=q['target']
        for x in (asset,target,q['op']):
            validate(x,'string')
        check((q['op'],target) in [('GET','file.metadata'),('GET','file.bytes'),
                                   ('GET','table.rows'),('CALL','table.stats')],'operation','UNSUPPORTED')
        check((asset,target) in grants,'asset','ACCESS_DENIED')
        f,schema=grants[asset,target]
        fd=f.fileno()
        before=observe(fd)
        size=before['size']
        check(q.pop('expected_rev',before['rev'])==before['rev'],'revision','CONFLICT')
        page_state = None
        if paging is not None:
            page_state, make_cursor = _page_context(req, schema, before['rev'], paging)
        if target.startswith('table.'):
            result=run(q,lines(fd,size,budget,out['metrics']),schema,_page=page_state)
        else:
            keys(q,('op','target','id','select','constraints'))
            sel=q.get('select',{})
            keys(sel,('range',) if target=='file.bytes' else ())
            limits=q.get('constraints',{})
            keys(limits,('max_result_bytes',) if target=='file.bytes' else ())
            result=before
            if target=='file.bytes':
                bounds=sel.get('range',[0,size])
                check(type(bounds) is list and len(bounds)==2,'range')
                a,b=map(natural,bounds)
                check(a<=b<=size,'range')
                check(b-a<=min(budget,natural(limits.get('max_result_bytes',budget))),'bytes','LIMIT_EXCEEDED')
                result=os.pread(fd,b-a,a) if b>a else b''
                out['metrics']['bytes_read']=len(result)
                check(len(result)==b-a,'short read','INTEGRITY_ERROR')
        check(observe(fd)==before,'revision','CONFLICT')
        if page_state and page_state['more']:
            out['cursor'] = make_cursor(page_state['offset'] + len(result))
        return dict(out,status='OK',payload=result,rev=before['rev'])
    except (ContractError,OSError,ValueError,OverflowError) as exc:
        if isinstance(exc,ContractError):
            code,msg=exc.code,str(exc)
        else:
            code='ACCESS_DENIED' if isinstance(exc,PermissionError) else 'TRANSPORT_ERROR'
            msg='source unavailable'
        return dict(out,status='ERROR',error=dict(code=code,message=msg,retryable=False))
