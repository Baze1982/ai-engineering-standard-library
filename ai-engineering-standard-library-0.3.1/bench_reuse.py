"""T04/T05. Time the whole local circuit. Validate identical decoded content."""
import json, tempfile
from bench_paths import profile,require
from bus import Channel,Cache,digest,ContractError
from adapter import observe

N=256*1024
DATA=bytes(range(256))*(N//256)
def channel(rev,**opts):
    return Channel(target='fixture',access='unit-v1',authorize=lambda k,r:k.target=='fixture' and r in (rev,'old'),
                   rev=rev,wall=lambda:100,**opts)

def verify(result):
    require(result==DATA)

def references():
    with tempfile.TemporaryFile() as f:
        f.write(DATA)
        f.flush()
        grants={('fixture','file.bytes'):(f,None)}
        rev=observe(f.fileno())['rev']
        info={}
        for route in ('binary','json','reference'):
            def send(c):
                return c.send_file(grants,[0,N],expires=200)
            tx=channel(rev,fixed=route)
            rx=channel(rev,fixed=route)
            stats=profile(lambda:send(tx),lambda p:rx.receive(p,grants=grants),verify)
            s=channel(rev,fixed=route,monitor=True)
            r=channel(rev,fixed=route,monitor=True)
            verify(r.receive(send(s),grants=grants))
            info[route]=dict(timing=stats,tx_source_B=s.stats.get('tx_source_read',0),
                payload_B=s.stats['payload_bytes'],rx_extra_B=r.stats.get('rx_extra_read',0),
                result_B=r.stats['result_bytes'])
        return info

def deltas():
    info={}
    for count in (1,N//4,N):
        old=bytes(v^1 for v in DATA[:count])+DATA[count:]
        tx=channel('now',allowed=['patch','binary'],cache=Cache())
        rx=channel('now',allowed=['patch','binary'],cache=Cache())
        for endpoint in (tx,rx):
            endpoint.cache.put(endpoint.key,'old',old,expires=200,now=100)
        send=lambda:tx.send(DATA,base_rev='old')
        msg=send()
        info[str(count)]=dict(changed_B=count,route=msg['route'],payload_B=len(msg['payload']),
                               timing=profile(send,rx.receive,verify))
        if msg['route']=='patch':
            rx.cache.clear()
            try:
                rx.receive(msg)
            except ContractError as e:
                require(e.code=='STALE_REFERENCE')
            else:
                raise AssertionError('accepted stale patch')
    return info

def hits():
    s=channel('now',fixed='json')
    r=channel('now',fixed='json',cache=Cache(),ttl=1)
    def warm():
        return r.fetch(lambda:require(False))
    def cold():
        r.cache.clear()
        return r.fetch(lambda:s.send(DATA))
    cold_stats=profile(cold,lambda x:x,verify)
    warm_stats=profile(warm,lambda x:x,verify)
    return dict(cold=dict(e2e=cold_stats['e2e'],provider_calls=1),
                warm=dict(e2e=warm_stats['e2e'],provider_calls=0))

if __name__=='__main__':
    print(json.dumps(dict(size_B=N,sha256=digest(DATA),T04=references(),
                          T05=dict(cache=hits(),delta=deltas())),indent=2))
