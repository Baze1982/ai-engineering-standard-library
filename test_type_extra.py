"""Additional cross-entry checks against the common IO int64 and type contract."""
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import adapter
import bus
import slcore
import typed_io


class CommonTypeBoundary(unittest.TestCase):
    def test_rule_values_fit_the_common_types(self):
        for v in (2**63, -2**63-1, '\ud800'):
            with self.subTest(value=repr(v)), self.assertRaises(slcore.ContractError):
                slcore.resolve([{'id':'rule','when':{'n':v}}],{'n':v})
        for v in (2**63-1,-2**63,True,'零'):
            self.assertEqual(slcore.resolve([{'id':'r','when':{'n':v}}],{'n':v}), 'r')

    def test_legacy_encoder_rejects_out_of_range(self):
        for v in (2**63, -2**63-1):
            with self.subTest(value=v), self.assertRaises(slcore.ContractError):
                bus.encode({'n':[v]})

    def test_legacy_json_sequences_exact(self):
        values=[2**53-1,2**53,-(2**63),2**63-1]
        schema={'type':'record','fields':{'n':{'type':'array','items':{'type':'int'}}}}
        for seq in (tuple(values),values):
            raw=bus.encode({'n':seq})
            self.assertEqual(typed_io.decode(raw,schema),{'n':values})

    def test_mixed_defaults_and_nulls(self):
        when=datetime(2026,12,18,12,3,4,500000,tzinfo=timezone(timedelta(hours=9)))
        fields={'ts':dict(type='datetime',required=False,default=when),
                'v':dict(type='decimal',required=False,default=Decimal('-0.000'),nullable=True),
                'i':dict(type='int',required=False,default=2**63-1)}
        spec=dict(type='table',fields=fields)
        rows=[{},dict(v=None)]
        direct=typed_io.validate_native(rows,spec)
        restored=typed_io.decode(typed_io.encode(rows,spec),spec)
        self.assertEqual(restored,direct)
        self.assertEqual(restored[0]['ts'].isoformat(),when.isoformat())
        self.assertEqual(restored[0]['v'].as_tuple(),Decimal('-0.000').as_tuple())
        self.assertIsNone(restored[1]['v'])
        self.assertEqual(rows,[{},dict(v=None)])

    def test_pages_and_inline_at_integer_boundaries(self):
        s={'n':('int',False),'k':('int',False)}
        rows=[dict(n=n,k=k) for k,n in enumerate([-2**63,2**63-1,-2**63,2**53,0,2**63-1])]
        q=dict(op='GET',target='table.rows',select=dict(order=[dict(field='n')],
               filter={'not':dict(field='n',operator='eq',value=2**53)},range=[1,5]))
        baseline=slcore.run(q,rows,s)
        raw=slcore.inline(bus.encode(q),rows,s)
        self.assertEqual(json.loads(raw)['payload'],slcore.wire(baseline))
        with tempfile.TemporaryFile() as f:
            for r in rows:
                f.write(json.dumps(r).encode()+b'\n')
            f.flush()
            req=dict(q,asset='A',expected_rev=adapter.observe(f.fileno())['rev'])
            g={('A','table.rows'):(f,s)}
            pages=[]
            cursor=None
            for size in [1,2,1]:
                out=adapter.page(req,g,budget=1024,page_size=size,cursor=cursor)
                self.assertEqual(out['status'],'OK')
                pages.extend(out['payload'])
                cursor=out.get('cursor')
            self.assertIsNone(cursor)
            self.assertEqual(pages,baseline)
