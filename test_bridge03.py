import unittest
from unittest.mock import patch
import test_integration
from bridge import selected_table,artifact_packet,fulfill
from bus import digest,ContractError,Channel,Costs,Cache,transfer


class Linked(unittest.TestCase):
    def setUp(self):
        fixture=test_integration.Integration()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.fixture=fixture
        self.req=dict(op='GET',asset='S1',target='table.rows',expected_rev=fixture.rev,
                      id='correlation',select={'fields':['hour'],'order':[{'field':'mV','direction':'desc'}],
                                               'limit':2},accept={'mode':['INLINE']},
                      constraints={'max_result_bytes':32,'max_rows':2})

    def select(self,allowed=True):
        return selected_table(self.req,self.fixture.g,budget=1024,access='V1',
                              authorize=lambda k,r:allowed)

    def test_table(self):
        c,r=self.select()
        self.assertEqual(r['id'],'correlation')
        self.assertEqual(r['transfer']['encoding'],'json')
        self.assertEqual(c.receive(r['transfer']),[{'hour':0},{'hour':2}])

    def test_reject_before_read(self):
        with patch('adapter.execute',side_effect=AssertionError):
            with self.assertRaises(ContractError):self.select(False)
            self.req['accept']={'mode':['REF']}
            with self.assertRaises(ContractError):self.select()

    def test_queued_artifact(self):
        f=self.fixture
        out=fulfill(*f.job(),lambda:f.key,accept={'mode':['DIRECT']},limits={})
        c,p=artifact_packet(out,current=lambda:f.key,access='local',
                            authorize=lambda k,r:True,accept={'unit':['STREAM']},limits={})
        self.assertEqual(digest(c.receive(p)),out['evidence']['artifact_id'])
        self.assertFalse(out['evidence']['delivered'])
        f.key='expired'
        with self.assertRaises(ContractError):
            artifact_packet(out,current=lambda:f.key,access='local',
                            authorize=lambda k,r:True,accept={},limits={})

    def test_cost_preflight(self):
        c=Channel(target='fixture',access='local',rev='2',cache=Cache(),authorize=lambda k,r:True,
                  costs=Costs(wire=1,patch_per_byte=2),allowed=('binary','patch'),wall=lambda:0)
        c.cache.put(c.key,'1',b'a'*1000,now=0,expires=60)
        with patch('reuse.make_delta',side_effect=AssertionError):
            self.assertEqual(c.send(b'a'*1000+b'b',base_rev='1')['route'],'binary')

    def test_legacy_limits(self):
        self.assertEqual(transfer(b'abc',{'mode':['INLINE']},
                         {'max_result_bytes':3,'max_payload_bytes':6})['payload'],b'"YWJj"')
