import unittest,tempfile,json
from adapter import execute
import slcore
class Adapter(unittest.TestCase):
    def setUp(self):
        self.f=tempfile.TemporaryFile()
        self.addCleanup(self.f.close)
        self.rows=[dict(i=i,v=v) for i,v in enumerate([None,17,25])]
        self.raw=b'\n'.join(json.dumps(r).encode() for r in self.rows)
        self.f.write(self.raw)
        self.f.flush()
        self.s={'i':('int',False),'v':('int',True)}
        self.g={('a',t):(self.f,self.s) for t in ['table.rows','table.stats','file.metadata','file.bytes']}
    def call(self,t='table.rows',budget=1000,**kw):
        return execute(dict(dict(asset='a',op='GET',target=t,id='1'),**kw),self.g,budget=budget)
    def err(self,r,c):
        self.assertEqual(r['error']['code'],c)
        self.assertNotIn('payload',r)
        self.assertEqual(r['id'],'1')
    def test_meta(self):
        x=self.call('file.metadata',0)
        self.assertEqual(x['payload']['size'],len(self.raw))
        self.assertEqual(x['metrics']['bytes_read'],0)
    def test_slice(self):
        self.assertEqual(self.call('file.bytes',3,select={'range':[1,4]})['payload'],self.raw[1:4])
        self.assertEqual(self.f.tell(),len(self.raw))
    def test_revision(self):
        rev=self.call('file.metadata')['rev']
        self.f.write(b' '); self.f.flush()
        self.err(self.call(expected_rev=rev),'CONFLICT')
    def test_grant(self):
        del self.g['a','file.bytes']
        self.err(self.call('file.bytes'),'ACCESS_DENIED')
    def test_path(self):
        self.err(self.call(asset='../a'),'ACCESS_DENIED')
    def test_write(self):
        self.err(self.call(op='PUT'),'UNSUPPORTED')
    def test_mode(self):
        self.err(self.call(accept={'mode':['REF']}),'UNSUPPORTED')
    def test_stats(self):
        self.assertEqual(self.call('table.stats',op='CALL',payload={'sum':'v'})['payload'],dict(count=3,valid=2,sum=42))
    def test_equivalent(self):
        sel=dict(filter=dict(field='v',operator='gt',value=0),range=[1,2],fields=['i'])
        self.assertEqual(self.call(select=sel)['payload'],slcore.run(dict(op='GET',target='table.rows',select=sel),self.rows,self.s))
    def test_scan(self):
        self.err(self.call(budget=25),'LIMIT_EXCEEDED')
    def test_stop(self):
        self.assertEqual(self.call(budget=25,select={'limit':1})['payload'],self.rows[:1])
    def test_zero(self):
        self.assertEqual(self.call(budget=0,select={'limit':0})['metrics']['bytes_read'],0)
    def test_bytes(self):
        self.err(self.call('file.bytes',constraints={'max_result_bytes':2}),'LIMIT_EXCEEDED')
    def test_duplicate(self):
        self.f.write(b'\n{"i":1,"i":2,"v":0}'); self.f.flush()
        self.err(self.call(),'INTEGRITY_ERROR')
    def test_closed(self):
        self.f.close()
        self.err(self.call(),'TRANSPORT_ERROR')
