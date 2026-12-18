from communication import Queue,ContractError
import unittest,tempfile,sqlite3,threading
from concurrent.futures import ThreadPoolExecutor

D={'A':'01','B':'02','C':'03'}
R={('A','B','REQUEST'),('B','A','RETURN')}
class Test(unittest.TestCase):
    def openq(self,d=D,r=R,rev='1'):
        return Queue(self.path,d,r,rev)
    def setUp(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path=folder.name+'/q.db'
        self.q=q=self.openq()
        self.addCleanup(q.close)
        self.m=q.send('A','B','r','test','body')
    def error(self,code,fn,*a,**kw):
        with self.assertRaises(ContractError) as e:
            fn(*a,**kw)
        self.assertEqual(e.exception.code,code)
    def take(self):
        self.q.enabled=True
        self.q.start(self.m,approved=True)
        return self.q.claim('B',self.m)['message']['attempt']
    def test_roundtrip(self):
        q,m,t=self.q,self.m,self.take()
        p=q.finish('B',m,t,result='42')
        self.assertEqual(q.finish('B',m,t,result='42'),p)
        self.error('CONFLICT',q.finish,'B',m,t,result='43')
        a=q.claim('A',p)['message']
        self.assertEqual((a['parent'],a['body']),(m,'42'))
        self.error('INVALID_REQUEST',q.finish,'A',p,a['attempt'],result='loop')
        for _ in range(2):
            q.finish('A',p,a['attempt'])
        self.assertEqual(q.get(p)['state'],'DELIVERED')
        self.assertEqual(q.db.execute('select count(*) from cl_msg').fetchone()[0],2)
    def test_address(self):
        self.error('NOT_FOUND',self.q.send,'A','X','2','s','b')
        self.error('ACCESS_DENIED',self.q.send,'A','C','2','s','b')
        self.error('CONFLICT',self.openq,dict(D,C='02'))
    def test_dedup(self):
        self.assertEqual(self.q.send('A','B','r','test','body'),self.m)
        self.error('CONFLICT',self.q.send,'A','B','r','test','other')
    def test_stop(self):
        q=self.q
        self.error('ACCESS_DENIED',q.start,self.m,approved=False)
        self.error('ACCESS_DENIED',q.claim,'B',self.m)
        q.enabled=True
        self.assertFalse(q.claim('B',self.m)['acquired'])
        self.error('ACCESS_DENIED',q.claim,'C',self.m)
    def test_busy(self):
        q,m,t=self.q,self.m,self.take()
        n=q.send('A','B','2','s','b')
        q.start(n,approved=True)
        self.assertEqual(q.claim('B',n)['state'],'BUSY')
        q.hold('B',m,t)
        self.assertEqual(q.claim('B',n)['state'],'BUSY')
        q.finish('B',m,t,result='ok',evidence='observed')
        self.assertTrue(q.claim('B',n)['acquired'])
    def test_hold_restart(self):
        q,m,t=self.q,self.m,self.take()
        q.hold('B',m,t)
        q.close()
        q=self.openq()
        self.addCleanup(q.close)
        self.assertFalse(q.enabled)
        q.enabled=True
        self.assertFalse(q.claim('B',m)['acquired'])
        self.error('CONFLICT',q.finish,'B',m,t,result='42')
        self.error('ACCESS_DENIED',q.retry,'B',m,t,approved=True,safe=True,unsent=False,evidence='unknown')
        p=q.finish('B',m,t,result='42',evidence='receipt')
        self.assertEqual(q.inbox('A')[0]['id'],p)
    def test_retry(self):
        q,m,t=self.q,self.m,self.take()
        q.hold('B',m,t)
        q.retry('B',m,t,approved=True,safe=True,unsent=True,evidence='before send')
        self.assertNotEqual(q.claim('B',m)['message']['attempt'],t)
        self.error('CONFLICT',q.finish,'B',m,t,result='late')
    def test_rollback(self):
        q,m,t=self.q,self.m,self.take()
        q.db.execute("CREATE TRIGGER fail BEFORE INSERT ON cl_msg BEGIN SELECT RAISE(ABORT,'test'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            q.finish('B',m,t,result='42')
        self.assertEqual(q.get(m)['state'],'IN_PROGRESS')
        self.assertEqual(q.inbox('A'),[])
    def test_binding(self):
        self.q.start(self.m,approved=True)
        for q in (self.openq(rev='2'),self.openq(dict(D,B='04'))):
            self.addCleanup(q.close)
            q.enabled=True
            self.error('CONFLICT',q.claim,'B',self.m)
    def test_parallel(self):
        self.q.start(self.m,approved=True)
        b=threading.Barrier(2,timeout=5)
        def worker(_):
            q=self.openq()
            try:
                q.enabled=True
                b.wait()
                return q.claim('B',self.m)['acquired']
            finally:
                q.close()
        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sum(pool.map(worker,range(2))),1)
