import base64,tempfile,json,unittest
from decimal import Decimal
from bus import *
from bridge import *
from communication import Queue
from test_artifact import request

class Integration(unittest.TestCase):
    def setUp(self):
        f=tempfile.TemporaryFile()
        self.addCleanup(f.close)
        self.raw=b'{"hour":0,"mV":1500}\n{"hour":1,"mV":null}\n{"hour":2,"mV":0}'
        f.write(self.raw)
        f.flush()
        self.g={('S1',k):(f,{'hour':('int',False),'mV':('int',True)}) for k in ['table.rows','file.bytes']}
        self.rev=adapter.observe(f.fileno())['rev']
        self.queue=Queue(':memory:',{'A':'01','B':'02'},{('A','B','REQUEST'),('B','A','RETURN')},'1')
        self.addCleanup(self.queue.close)
        self.queue.enabled=True
    def job(self,delivery='file'):
        t=request()
        t['title']=t.pop('content')['title']
        t.pop('source_refs')
        t['delivery']=delivery
        q=read_job(self.g,'S1',self.rev,1000,t)
        self.key=artifact.fingerprint(q)
        mid=submit(self.queue,'A','B',q,lambda:self.key)
        self.queue.start(mid,approved=True)
        tok=self.queue.claim('B',mid)['message']['attempt']
        return self.queue,'B',mid,tok,q
    def test_roundtrip(self):
        args=self.job()
        r=fulfill(*args,lambda:self.key,accept={'mode':['INLINE']},limits={'max_payload_bytes':200000})
        raw=base64.b64decode(json.loads(r['transfer']['payload']),validate=True)
        a=self.queue.claim('A',r['reply'])['message']
        self.assertEqual(json.loads(a['body'])['artifact_id'],digest(raw))
        self.assertEqual(r['evidence']['missing'],1)
        self.queue.finish('A',a['id'],a['attempt'])
        self.assertEqual(self.queue.get(a['id'])['state'],'DELIVERED')
        self.assertFalse(r['evidence']['delivered'])
    def test_no_file(self):
        self.assertIsNone(fulfill(*self.job('none'),lambda:self.key,accept={},limits={})['transfer'])
    def test_changed(self):
        args=self.job()
        keys_iter=iter([self.key,'changed'])
        r=invoke(fulfill,*args,lambda:next(keys_iter),accept={},limits={})
        self.assertEqual(r['error']['code'],'CONFLICT')
        self.assertEqual(self.queue.inbox('A'),[])
        self.assertEqual(self.queue.get(args[2])['state'],'HOLD')
        self.assertEqual(self.queue.get(args[2])['evidence'],'CONFLICT')
    def test_cap(self):
        r=invoke(fulfill,*self.job(),lambda:self.key,accept={},limits={'max_result_bytes':2})
        self.assertEqual(r['error']['code'],'LIMIT_EXCEEDED')
        self.assertEqual(self.queue.inbox('A'),[])
    def test_unknown(self):
        def fail():raise CommitUnknown()
        self.assertEqual(invoke(fail)['status'],'UNKNOWN')
    def test_inline(self):
        obj=[Decimal('1.20'),2**60,b'42']
        self.assertIs(transfer(obj)['payload'],obj)
        x=transfer(obj,{'encoding':['json']})
        self.assertEqual(json.loads(x['payload']),['1.20',str(2**60),'NDI='])
        self.assertEqual(invoke(transfer,obj,{'mode':['DIRECT'],'encoding':['json']})['error']['code'],'UNSUPPORTED')
        self.assertEqual(invoke(transfer,obj,{'mode':['DIRECT']},{'max_result_bytes':5})['error']['code'],'UNSUPPORTED')
    def test_ref(self):
        ref=dict(asset='S1',rev=self.rev,range=[0,4],expires=20,sha256=digest(self.raw[:4]))
        self.assertEqual(resolve_ref(self.g,ref,now=19,budget=4),self.raw[:4])
        for patch in [dict(rev='old'),dict(expires=19),dict(range=[1,5])]:
            with self.assertRaises(ContractError):
                resolve_ref(self.g,{**ref,**patch},now=19,budget=4)
    def test_delta(self):
        for rev in ['old',digest(b'abc')]:
            r=invoke(delta,b'abc',rev,digest(b'aXc'),1,2,b'X',max_result_bytes=3)
            self.assertEqual(r.get('payload'),None if rev=='old' else b'aXc')
    def test_frames(self):
        parts=list(frames(self.raw,8,max_payload_bytes=len(self.raw)))
        def collect(x):return assemble(x,digest(self.raw),max_result_bytes=len(self.raw))
        self.assertEqual(collect(parts),self.raw)
        for x in [parts[:-1],parts[1:],parts+parts,parts[::-1]]:
            with self.assertRaises(ContractError):collect(x)
