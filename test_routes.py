"""Integration and adversarial checks at both ends of a licensed local exchange."""
import tempfile,unittest,json
from unittest.mock import Mock,patch
from decimal import Decimal
import adapter
from bus import Channel, Cache, Costs, invoke, ContractError, digest

DATA=b'A'*8192
NEW=DATA[:-1]+b'B'

class Routes(unittest.TestCase):
    def setUp(self):
        self.now=100
        self.granted=True
        self.f=tempfile.TemporaryFile()
        self.addCleanup(self.f.close)
        self.f.write(DATA)
        self.f.flush()
        self.rev=adapter.observe(self.f.fileno())['rev']
        self.grants={('a','file.bytes'):(self.f,None)}

    def channel(self,**kw):
        opts=dict(target='a',rev=self.rev,access='acl-1',
                  authorize=lambda k,r:self.granted,wall=lambda:self.now)
        return Channel(**{**opts,**kw})

    def error(self,code,fn,*args,**kwargs):
        with self.assertRaises(ContractError) as exc:
            fn(*args,**kwargs)
        self.assertEqual(exc.exception.code,code)

    def file(self,ch):
        return ch.send_file(self.grants,[0,len(DATA)],expires=120)

    def test_native(self):
        schema={'type':'array','items':{'type':'int'}}
        c=self.channel(schema=schema,limits={'max_rows':2})
        value=[1,2]
        with patch.object(json,'dumps',side_effect=AssertionError):
            self.assertIs(c.receive(c.send(value)),value)
        self.error('LIMIT_EXCEEDED',c.send,[1,2,3])

    def test_schema(self):
        schema={'type':'decimal','constraints':{'min':Decimal('1.0')}}
        x=self.channel(schema=schema,accept={'encoding':['json']})
        raw=x.send(Decimal('1.5000'))
        self.assertEqual(str(x.receive(raw)),'1.5000')
        other=self.channel(schema={**schema,'precision':7})
        self.error('STALE_REFERENCE',other.receive,raw)

    def test_versions(self):
        for k in ('bus','schema','contract','mode','encoding','unit','scope'):
            self.error('UNSUPPORTED',self.channel,accept={k:[]})
        x=self.channel()
        packet=x.send(DATA)
        for k in ('bus','schema','contract'):
            self.error('UNSUPPORTED',x.receive,{**packet,k:'99'})
        self.error('UNSUPPORTED',self.channel,fixed='binary',accept={'mode':['REF']})
        self.error('UNSUPPORTED',self.channel,limits={'unknown':10})
        self.error('UNSUPPORTED',self.channel,accept={'mode':['REF'],'encoding':['native']})

    def test_ref(self):
        tx=self.channel(fixed='reference',monitor=True)
        rx=self.channel(fixed='reference',monitor=True)
        msg=self.file(tx)
        self.assertLess(len(msg['payload']),len(DATA))
        self.assertEqual(tx.stats.get('tx_source_read',0),0)
        self.assertEqual(rx.receive(msg,grants=self.grants),DATA)
        self.assertEqual(rx.stats['rx_extra_read'],len(DATA))
        self.error('ACCESS_DENIED',rx.receive,msg,grants={})
        self.error('STALE_REFERENCE',self.channel(access='other').receive,msg,grants=self.grants)
        self.now=120
        self.error('STALE_REFERENCE',rx.receive,msg,grants=self.grants)

    def test_range_and_revision(self):
        c=self.channel(selection='2:6',fixed='reference')
        p=c.send_file(self.grants,[2,6],expires=101,expected_sha256=digest(DATA[2:6]))
        self.assertEqual(c.receive(p,grants=self.grants),DATA[2:6])
        bad=json.loads(p['payload'])
        bad['bounds']=[0,6]
        self.error('INTEGRITY_ERROR',c.receive,dict(p,payload=json.dumps(bad).encode()),grants=self.grants)
        self.f.write(b'!')
        self.f.flush()
        self.error('STALE_REFERENCE',c.receive,p,grants=self.grants)

    def test_selection(self):
        opts=dict(allowed=['reference','binary'])
        self.assertEqual(self.file(self.channel(**opts,costs=Costs(rx_read=0)))['route'],'reference')
        self.assertEqual(self.file(self.channel(**opts,costs=Costs(rx_read=10)))['route'],'binary')
        self.assertEqual(self.file(self.channel(**opts,limits={'max_payload_bytes':500}))['route'],'reference')
        self.error('LIMIT_EXCEEDED',self.file,self.channel(**opts,limits={'max_result_bytes':500}))

    def test_cache(self):
        c=self.channel(cache=Cache(),ttl=100,fixed='reference')
        producer=Mock(side_effect=lambda:self.file(c))
        for _ in range(2):
            self.assertEqual(c.fetch(producer,grants=self.grants),DATA)
        self.assertEqual(producer.call_count,1)
        self.granted=False
        self.error('ACCESS_DENIED',c.fetch,producer,grants=self.grants)
        self.granted=True
        self.now=121
        self.error('STALE_REFERENCE',c.fetch,producer,grants=self.grants)
        self.assertEqual(producer.call_count,2)

    def test_patch(self):
        for mode in ('patch','patch_stream'):
            tx=self.channel(cache=Cache(),fixed=mode,chunk_size=16)
            rx=self.channel(cache=Cache(),fixed=mode,ttl=10)
            for c in (tx,rx):
                c.cache.put(c.key,'prior',DATA,expires=120,now=self.now)
            packet=tx.send(NEW,base_rev='prior')
            self.assertEqual(packet['scope'],'DELTA')
            self.assertEqual(rx.receive(packet),NEW)
            rx.cache.clear()
            self.error('STALE_REFERENCE',rx.receive,tx.send(NEW,base_rev='prior'))
            self.assertIsNone(rx.cache.get(rx.key,rx.rev,now=self.now))
            self.error('STALE_REFERENCE',tx.send,NEW,base_rev='bad')

    def test_patch_budget(self):
        tx=self.channel(cache=Cache(),allowed=('patch','binary'))
        tx.cache.put(tx.key,'prior',DATA,expires=120,now=100)
        packet=tx.send(NEW,base_rev='prior')
        self.assertEqual(packet['route'],'patch')
        self.assertEqual(tx.send(b'B'*len(DATA),base_rev='prior')['route'],'binary')
        rx=self.channel(cache=tx.cache,limits={'max_result_bytes':1024})
        self.error('LIMIT_EXCEEDED',rx.receive,packet)

    def test_packet_size(self):
        a=self.channel(fixed='json',limits={'max_result_bytes':3,'max_payload_bytes':6})
        p=a.send(b'abc')
        self.assertEqual(a.receive(p),b'abc')
        self.error('LIMIT_EXCEEDED',self.channel(limits={'max_payload_bytes':5}).receive,p)
        self.error('LIMIT_EXCEEDED',self.channel(limits={'max_result_bytes':2}).receive,p)
        x=self.channel(fixed='stream',chunk_size=11)
        self.error('LIMIT_EXCEEDED',self.channel(limits={'max_payload_bytes':40}).receive,x.send(DATA))
        self.assertEqual(x.receive(x.send(b'')),b'')

    def test_deadline(self):
        a=self.channel(clock=lambda:self.now,limits={'timeout':2})
        p=a.send(DATA)
        self.now+=2
        self.error('TIMEOUT',a.receive,p)
        self.error('TIMEOUT',self.channel,clock=lambda:self.now,limits={'deadline':99})
        cancel=[False]
        c=self.channel(fixed='stream',cancelled=lambda:cancel[0])
        p=c.send(DATA)
        cancel[0]=True
        self.error('CANCELLED',c.receive,p)

    def test_no_downgrade(self):
        a=self.channel(accept={'scope':['DELTA']},cache=Cache())
        self.error('STALE_REFERENCE',a.send,DATA,base_rev='none')
        self.error('UNSUPPORTED',a.receive,self.channel().send(DATA))
        self.error('UNSUPPORTED',self.channel(fixed='reference').send,DATA)
        self.error('UNSUPPORTED',self.channel,accept={'unit':['STREAM']},schema={'type':'float'})

    def test_cache_recheck(self):
        cache=Cache()
        x=self.channel(fixed='reference',ttl=60,cache=cache)
        x.receive(self.file(x),grants=self.grants)
        self.error('ACCESS_DENIED',x.fetch,self.fail,grants={})
        self.now+=5
        y=self.channel(fixed='reference',ttl=1,cache=cache)
        fn=Mock(side_effect=lambda:self.file(y))
        y.fetch(fn,grants=self.grants)
        fn.assert_called_once()
        self.f.write(b'x')
        self.f.flush()
        self.error('STALE_REFERENCE',y.fetch,self.fail,grants=self.grants)

    def test_tamper_expiry(self):
        x=self.channel(fixed='reference')
        packet=self.file(x)
        self.now=125
        raw=json.loads(packet['payload'])
        raw['expires']=999
        packet['payload']=json.dumps(raw).encode()
        self.error('INTEGRITY_ERROR',x.receive,packet,grants=self.grants)
        self.error('UNSUPPORTED',x.send_file,self.grants,[0,len(DATA)],expires=2**53)

    def test_ref_alternative(self):
        x=self.channel(allowed=['reference','patch'])
        self.assertEqual(self.file(x)['route'],'reference')
        y=self.channel(fixed='binary',monitor=True,limits={'max_payload_bytes':5})
        self.error('LIMIT_EXCEEDED',self.file,y)
        self.assertEqual(y.stats.get('tx_source_read',0),0)

    def test_expansion(self):
        schema={'type':'record','fields':{'f':{'type':'string','required':False,'default':'a'*10000}}}
        t=self.channel(schema=schema,fixed='json')
        r=self.channel(schema=schema,fixed='json',limits={'max_result_bytes':2})
        p=t.send({})
        self.error('LIMIT_EXCEEDED',r.receive,dict(p,payload=b'{}'))
        a=self.channel(schema={'type':'array','nullable':True,'items':{'type':'int'}},limits={'max_rows':0})
        self.assertIsNone(a.receive(a.send(None)))

    def test_old_grant_revoked(self):
        tx=self.channel(cache=Cache(),fixed='patch',authorize=lambda k,rev:rev!='prior')
        tx.cache.put(tx.key,'prior',DATA,now=self.now,expires=120)
        self.error('STALE_REFERENCE',tx.send,NEW,base_rev='prior')

    def test_revocation_mid_transfer(self):
        c=self.channel(fixed='stream',chunk_size=8)
        p=c.send(DATA)
        first=next(p['payload'])
        self.assertEqual(first['data'],DATA[:8])
        self.granted=False
        self.error('ACCESS_DENIED',next,p['payload'])
