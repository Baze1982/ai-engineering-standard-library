import json
import tempfile
import unittest

import adapter
import slcore

SCHEMA = {'name': ('string',False), 'v': ('int',True), 'active': ('bool',False)}
ROWS = [dict(name=n,v=v,active=a) for n,v,a in [
    ('X',None,True), ('a',2,True), ('b',-5,True), ('A',2,True),
    ('Z',3,False), ('a2',2,True), ('Y',None,True)]]
Q = {'op':'GET','target':'table.rows'}
DESC = [{'field':'v','direction':'desc'}]

class Select(unittest.TestCase):
    def test_full_pipeline(self):
        sel={'filter':{'not':{'field':'active','operator':'in','value':[False]}},
             'order':DESC+[{'field':'name'}], 'range':[1,6], 'limit':3, 'fields':['name']}
        req=dict(Q,select=sel)
        expected=[{'name':'a'},{'name':'a2'},{'name':'b'}]
        self.assertEqual(slcore.run(req,ROWS,SCHEMA), expected)
        self.assertEqual(json.loads(slcore.inline(json.dumps(req).encode(),ROWS,SCHEMA))['payload'], expected)

    def test_nulls_first_and_aggregate(self):
        req=dict(op='CALL',target='table.stats',payload={'sum':'v'},
                 select={'order':[{'field':'v','nulls':'first'}],'limit':3})
        self.assertEqual(slcore.run(req,ROWS,SCHEMA), {'count':3,'sum':-5,'valid':1})

    def test_reused_input_buffer(self):
        def source():
            buf={}
            for row in ROWS:
                buf.update(row)
                yield buf
        q=dict(Q,select={'order':DESC,'limit':4})
        self.assertEqual(slcore.run(q,source(),SCHEMA),[ROWS[i] for i in [4,1,3,5]])

    def test_no_scan_on_zero(self):
        it=iter(ROWS)
        self.assertEqual(slcore.run(dict(Q,select={'order':DESC,'limit':0}),it,SCHEMA),[])
        self.assertIs(next(it),ROWS[0])

    def test_abnormal_order_and_filter(self):
        for sel in [{'order':DESC+DESC},{'order':[{'field':'v','nulls':'high'}]},
                    {'order':[{'field':'v','direction':'z'}]}, {'order':[{'field':'unknown'}]},
                    {'filter':{'field':'v','operator':'in','value':[1,True]}},
                    {'filter':{'not':[]}}, {'filter':{'field':'active','operator':'in','value':42}}]:
            req=dict(Q,select=sel,id='case')
            direct=slcore.execute(req,ROWS,SCHEMA)
            self.assertEqual(direct['status'],'ERROR')
            self.assertEqual(direct,json.loads(slcore.inline(json.dumps(req).encode(),ROWS,SCHEMA)))

    def test_strict_inline(self):
        raw=b'{"op":"GET","target":"table.rows","select":{"order":[{"field":"v","field":"name"}]}}'
        for value in (raw,b'\xff',None,b'NaN',b'Infinity'):
            self.assertEqual(json.loads(slcore.inline(value,ROWS,SCHEMA))['status'],'ERROR')

    def test_exact_int_in(self):
        rows=[dict(ROWS[0],v=2**60),ROWS[1]]
        q=dict(Q,select={'filter':{'not':{'field':'v','operator':'in','value':[2**60,3]}}})
        self.assertEqual(slcore.run(q,rows,SCHEMA),ROWS[1:2])
        for expected,data in [('ERROR',q),('OK',slcore.wire(q))]:
            out=json.loads(slcore.inline(json.dumps(data).encode(),rows,SCHEMA))
            self.assertEqual(out['status'],expected)
            if expected=='OK':
                self.assertEqual(out['payload'],ROWS[1:2])

    def test_sorted_cap(self):
        req=dict(Q,select={'order':DESC,'range':[1,6]},constraints={'max_rows':2})
        r=slcore.execute(req,ROWS,SCHEMA)
        self.assertEqual(r['error']['code'],'LIMIT_EXCEEDED')
        self.assertNotIn('payload',r)

class Paging(unittest.TestCase):
    def setUp(self):
        self.file=f=tempfile.TemporaryFile()
        self.addCleanup(f.close)
        f.write(b''.join(json.dumps(row).encode()+b'\n' for row in ROWS))
        f.flush()
        self.g={('a','table.rows'):(f,SCHEMA)}
        self.q=dict(Q,asset='a',expected_rev=adapter.observe(f.fileno())['rev'],
                    select={'order':DESC,'range':[1,7],'limit':5,'fields':['name']})

    def page(self,cursor=None,page_size=2):
        return adapter.page(self.q,self.g,budget=1000,page_size=page_size,cursor=cursor)

    def test_complete(self):
        first=self.page()
        second=self.page(first['cursor'])
        third=self.page(second['cursor'])
        self.assertNotIn('cursor',third)
        self.assertEqual([len(x['payload']) for x in (first,second,third)],[2,2,1])
        self.assertEqual(first['payload']+second['payload']+third['payload'],
                         [{'name':v} for v in ('a','A','a2','b','X')])

    def test_no_version(self):
        del self.q['expected_rev']
        out=self.page()
        self.assertEqual(out['status'],'ERROR')
        self.assertEqual(out['metrics']['bytes_read'],0)

    def test_stale(self):
        cursor=self.page()['cursor']
        self.assertEqual(self.page(dict(cursor,next=3))['error']['code'],'STALE_REFERENCE')
        self.q['select']['fields']=['v']
        self.assertEqual(self.page(cursor)['error']['code'],'STALE_REFERENCE')
        self.q['select']['fields']=['name']
        self.file.write(b'{}\n')
        self.file.flush()
        self.assertEqual(self.page(cursor)['error']['code'],'CONFLICT')
        self.g.clear()
        self.assertEqual(self.page(cursor)['error']['code'],'ACCESS_DENIED')

    def test_per_page_cap(self):
        self.q['constraints']={'max_rows':2}
        self.assertIn('cursor',self.page())
        self.assertEqual(self.page(page_size=3)['error']['code'],'LIMIT_EXCEEDED')
