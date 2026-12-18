"""Trusted local bridge. No automatic dispatch or publication."""
import adapter, artifact
from slcore import ContractError,check,digest,keys,natural,validate
from bus import encode,transfer

def read_job(grants,asset,rev,budget,template):
    validate(rev,'string')
    check(rev and 'content' not in template and 'source_refs' not in template,'template')
    req=dict(op='GET',target='table.rows',asset=asset,expected_rev=rev,
             select={'fields':['hour','mV']},constraints={'max_rows':12})
    r=adapter.execute(req,grants,budget=budget)
    if r['status']!='OK':
        raise ContractError(r['error']['code'],r['error']['message'])
    title=template['title']
    q={k:v for k,v in template.items() if k!='title'}
    q.update(content=dict(title=title,rows=[[x['hour'],x['mV']] for x in r['payload']]),
             source_refs=[asset+' @ '+rev])
    artifact.plan(q)
    return q

def submit(queue,src,dst,q,current):
    artifact.plan(q)
    key=artifact.fingerprint(q)
    check(current()==key,'generation','CONFLICT')
    return queue.send(src,dst,q['request_id'],'artifact.generate',key)

def _fulfill(queue,dst,mid,token,q,current,*,accept,limits):
    from copy import deepcopy
    q=deepcopy(q)
    artifact.plan(q)
    m=queue.get(mid)
    check(m['state']=='IN_PROGRESS' and m['attempt']==token and m['dst']==dst and
          m['kind']=='REQUEST' and m['subject']=='artifact.generate' and
          m['rid']==q['request_id'] and m['body']==artifact.fingerprint(q),'binding','CONFLICT')
    out=artifact.generate(q,current())
    if out['status']!='OK':
        raise ContractError(out['error']['code'],out['error']['message'])
    delivery=None
    if out['artifact'] is not None:
        delivery=transfer(out['artifact'],accept,limits)
    evidence=out['evidence']
    check(current()==m['body'],'generation','CONFLICT')
    receipt=encode(dict(request_id=m['rid'],generation=q['generation'],
                        input_sha256=m['body'],artifact_id=evidence['artifact_id'],
                        state='GENERATED')).decode()
    reply=queue.finish(dst,mid,token,result=receipt)
    return dict(reply=reply,evidence=evidence,transfer=delivery)

def resolve_ref(grants,ref,*,now,budget):
    fields=('asset','rev','range','expires','sha256')
    keys(ref,fields,fields)
    check(natural(now)<natural(ref['expires']),'expired','STALE_REFERENCE')
    r=adapter.execute(dict(asset=ref['asset'],expected_rev=ref['rev'],op='GET',
                           target='file.bytes',select={'range':ref['range']}),grants,budget=budget)
    if r['status']!='OK':
        code=r['error']['code']
        raise ContractError('STALE_REFERENCE' if code=='CONFLICT' else code,'reference')
    check(digest(r['payload'])==ref['sha256'],'reference','INTEGRITY_ERROR')
    return r['payload']


def fulfill(queue,dst,mid,token,q,current,*,accept,limits):
    # Only the holder of the active attempt may quarantine it.
    try:
        return _fulfill(queue,dst,mid,token,q,current,accept=accept,limits=limits)
    except ContractError as err:
        m=queue.get(mid)
        if (m['state']=='IN_PROGRESS' and m['dst']==dst and m['attempt']==token
                and m['kind']=='REQUEST' and m['subject']=='artifact.generate'):
            queue.hold(dst,mid,token,reason=err.code)
        raise

def selected_table(req,grants,*,budget,access,authorize,cancelled=None):
    """Version-pinned, typed SELECT response. No file permission beyond table.rows."""
    from bus import Channel
    from slcore import keys,validate
    keys(req,('op','asset','target','expected_rev','select','accept','constraints','id'),
         ('op','asset','target','expected_rev'))
    check((req['op'],req['target'])==('GET','table.rows'),'operation','UNSUPPORTED')
    validate(req['asset'],'string')
    grant=(req['asset'],req['target'])
    check(grant in grants,'asset','ACCESS_DENIED')
    schema=grants[grant][1]
    sel=req.get('select',{})
    keys(sel,('filter','order','range','limit','fields'))
    fields=sel.get('fields',list(schema))
    check(type(fields) is list and fields and all(type(k) is str and k in schema for k in fields),'fields')
    result_schema={'type':'table','id':'table.rows','version':'1.0.0',
                   'fields':{k:{'type':schema[k][0],'nullable':schema[k][1]} for k in fields}}
    limits=req.get('constraints',{})
    check(type(limits) is dict and type(req.get('accept',{})) is dict,'negotiation')
    c=Channel(target=req['asset'],rev=req['expected_rev'],access=access,authorize=authorize,
              schema=result_schema,selection=digest(encode(sel)),limits=limits,
              accept=req.get('accept',{}),cancelled=cancelled)
    c._guard()
    local={k:v for k,v in req.items() if k not in ('accept','constraints')}
    if 'max_rows' in limits:
        local['constraints']={'max_rows':limits['max_rows']}
    r=adapter.execute(local,grants,budget=budget)
    if r['status']!='OK':
        raise ContractError(r['error']['code'],r['error']['message'])
    r['transfer']=c.send(r.pop('payload'))
    return c,r


def artifact_packet(result,*,current,access,authorize,accept,limits,cache=None,base_rev=None):
    """Forward generated, authorized bytes. Never mark a transfer as external delivery."""
    from bus import Channel
    ev=dict(result['evidence'])
    check(ev.get('structure')=='PASS','required check','INTEGRITY_ERROR')
    ready=result['transfer']
    check(ev['delivery'] in ('file','display') and ready is not None,'no output','ACCESS_DENIED')
    check(ready['mode']=='DIRECT' and type(ready['payload']) is bytes,'direct source','UNSUPPORTED')
    check(ev['input_sha256']==current(),'generation','CONFLICT')
    raw=ready['payload']
    def permitted(key,rev):
        check(ev['input_sha256']==current(),'generation','CONFLICT')
        return authorize(key,rev)
    c=Channel(target=ev['request_id'],rev=ev['artifact_id'],access=access,
              authorize=permitted,selection=digest(encode([ev['format'],ev['generation'],ev['input_sha256'],ev['delivery']])),
              expected_sha256=ev['artifact_id'],accept=accept,limits=limits,
              cache=cache,allowed=('direct','binary','json','stream','patch','patch_stream'))
    return c,c.send(raw,base_rev=base_rev)
