import unittest
from unittest.mock import patch
from artifact import *
from matplotlib.axes import Axes
import math

def request():
    return dict(request_id='A01',generation='G13',profile='technical-local',profile_rev='0.1',
                locale='ja-JP',format='docx',delivery='file',quality_contract='structure-values',
                source_refs=['S01 R1'],content=dict(title='電圧の推移',rows=[[0,1500],[1,None],[2,0],[3,2500]]))

class Test(unittest.TestCase):
    def setUp(self):
        self.q=request()
    def runq(self,**kw):
        self.q.update(kw)
        return generate(self.q,fingerprint(self.q))
    def test_locales(self):
        for loc,missing in [('ja-JP','欠測'),('en','Missing'),('pt-BR','Ausente')]:
            with self.subTest(locale=loc):
                r=self.runq(locale=loc)
                self.assertEqual(r['status'],'OK',r.get('error'))
                d=Document(BytesIO(r['artifact']))
                self.assertEqual([c.text for c in d.tables[0].columns[1].cells],['U (V)','1.5',missing,'0','2.5'])
                self.assertEqual(d.paragraphs[-1].text,'S01 R1')
                self.assertEqual(r['evidence']['rev'],digest(r['artifact']))
                self.assertFalse(r['evidence']['delivered'])
    def test_gap(self):
        orig=Axes.plot
        with patch.object(Axes,'plot',autospec=True,side_effect=orig) as spy:
            r=self.runq(format='png',delivery='display')
            self.assertTrue(r['artifact'].startswith(b'\x89PNG'))
            y=spy.call_args.args[2]
            self.assertTrue(math.isnan(y[1]))
            self.assertEqual([y[0],*y[2:]],[1.5,0,2.5])
    def test_no_return(self):
        self.assertIsNone(self.runq(delivery='none')['artifact'])
    def test_changed(self):
        key=fingerprint(self.q)
        for field,value in [('generation','G14'),('delivery','none'),('source_refs',['S02']),('request_id','A02')]:
            self.assertEqual(generate(dict(self.q,**{field:value}),key)['error']['code'],'CONFLICT')
        self.q['content']['rows'][0][1]=42
        self.assertEqual(generate(self.q,key)['error']['code'],'CONFLICT')
    def test_unsupported(self):
        for k,v in [('format','pdf'),('quality_contract','review'),('profile','PDS'),('delivery','display')]:
            self.q=request()
            self.assertEqual(self.runq(**{k:v})['error']['code'],'UNSUPPORTED')
    def test_type(self):
        self.q['content']['rows'][0][1]=True
        self.assertEqual(self.runq()['error']['code'],'TYPE_MISMATCH')
    def test_order(self):
        self.q['content']['rows'][1][0]=0
        self.assertEqual(self.runq()['status'],'ERROR')
    def test_tamper(self):
        r=self.runq()
        for case in ['value','reference','source','image']:
            d=Document(BytesIO(r['artifact']))
            if case=='value': d.tables[0].cell(1,1).text='1500'
            if case=='reference': d.paragraphs[1].text='図2'
            if case=='source': d.paragraphs[-1].text='S02'
            if case=='image': d.paragraphs[2].clear()
            buf=BytesIO()
            d.save(buf)
            with self.assertRaises(ContractError):
                inspect(buf.getvalue(),self.q,plan(self.q),r['evidence']['image_sha256'])
