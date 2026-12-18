import unittest, json
from slcore import execute, inline, resolve, ContractError
S={'id':('string',False),'v':('int',True)}
R=[dict(id='甲',v=17),dict(id='乙',v=None),dict(id='丙',v=25)]
Q=dict(op='GET',target='table.rows')
A=dict(op='CALL',target='table.stats',payload={'sum':'v'})
def run(q=Q,r=R,**sel):
    return execute(dict(q,select=sel),r,S)
class Test(unittest.TestCase):
    def test_select(self):
        f={'or':[dict(field='v',operator='is_null'),dict(field='v',operator='gt',value=20)]}
        self.assertEqual(run(filter=f,fields=['id'],**{'range':[1,2]})['payload'],[{'id':'丙'}])
    def test_stop(self):
        it=iter(R)
        self.assertEqual(run(r=it,limit=1)['payload'],R[:1])
        self.assertEqual(next(it),R[1])
    def test_zero(self):
        it=iter(R)
        self.assertEqual(run(r=it,limit=0)['payload'],[])
        self.assertEqual(next(it),R[0])
    def test_stats(self):
        self.assertEqual(run(A)['payload'],dict(count=3,valid=2,sum=42))
    def test_null(self):
        self.assertIsNone(run(A,R[1:2])['payload']['sum'])
    def test_cap(self):
        self.assertEqual(run(dict(Q,constraints={'max_rows':1}))['error']['code'],'LIMIT_EXCEEDED')
    def test_bool(self):
        self.assertEqual(run(r=[dict(id='a',v=True)])['error']['code'],'TYPE_MISMATCH')
    def test_order(self):
        self.assertEqual(run(order=[])['error']['code'],'UNSUPPORTED')
    def test_overflow(self):
        self.assertEqual(run(A,[dict(id='a',v=2**62)]*2)['status'],'ERROR')
    def test_wire(self):
        self.assertEqual(json.loads(inline(json.dumps(Q).encode(),R,S)),run())
    def test_precision(self):
        self.assertEqual(json.loads(inline(json.dumps(A).encode(),[dict(id='a',v=2**60)],S))['payload']['sum'],str(2**60))
    def test_duplicate(self):
        self.assertEqual(json.loads(inline(b'{"op":"GET","op":"GET","target":"table.rows"}',R,S))['status'],'ERROR')
    def test_rules(self):
        r=[dict(id='a',when={'x':1})]
        self.assertEqual(resolve(r,{'x':1}),'a')
        for rules,code in [([], 'NOT_FOUND'),(r+r,'CONFLICT')]:
            with self.assertRaises(ContractError) as e:
                resolve(rules,{'x':1})
            self.assertEqual(e.exception.code,code)
