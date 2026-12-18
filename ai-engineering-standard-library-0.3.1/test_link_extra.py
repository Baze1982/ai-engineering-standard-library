"""IO-04 regression checks for the queue -> artifact -> Bus boundary."""
import unittest

import artifact
import bridge
from communication import Queue
from slcore import ContractError
from test_artifact import request


class LinkedBoundary(unittest.TestCase):
    def prepare(self, generation):
        q=dict(request(),format='png',generation=generation)
        key=artifact.fingerprint(q)
        queue=Queue(':memory:',{'A':'01','B':'02'},
                    {('A','B','REQUEST'),('B','A','RETURN')},'1')
        self.addCleanup(queue.close)
        mid=bridge.submit(queue,'A','B',q,lambda:key)
        queue.start(mid,approved=True)
        queue.enabled=True
        token=queue.claim('B',mid)['message']['attempt']
        return (queue,'B',mid,token,q,lambda:key)

    def generate(self,generation='G13'):
        return bridge.fulfill(*self.prepare(generation),accept={'mode':['DIRECT']},limits={})

    def forward(self,result,confirmed=None):
        key=result['evidence']['input_sha256']
        return bridge.artifact_packet(result,current=confirmed or (lambda:key),access='S1',
                 authorize=lambda *args:True,accept={'encoding':['binary']},limits={})

    def test_generation_is_part_of_transfer_contract(self):
        old,new=self.generate(),self.generate('G14')
        self.assertEqual(old['transfer']['payload'],new['transfer']['payload'])
        _,p=self.forward(old)
        c,_=self.forward(new)
        with self.assertRaises(ContractError) as err:
            c.receive(p)
        self.assertEqual(err.exception.code,'STALE_REFERENCE')

    def test_forward_freezes_confirmation(self):
        result=self.generate()
        current=[result['evidence']['input_sha256']]
        c,p=self.forward(result,lambda:current[0])
        current[0]='a'*64
        result['evidence']['input_sha256']=current[0]
        with self.assertRaises(ContractError) as err:
            c.receive(p)
        self.assertEqual(err.exception.code,'CONFLICT')

    def test_failed_structure_rejected(self):
        result=self.generate()
        result['evidence']['structure']='FAIL'
        with self.assertRaises(ContractError) as err:
            self.forward(result)
        self.assertEqual(err.exception.code,'INTEGRITY_ERROR')

    def test_payload_change_after_shipping(self):
        c,p=self.forward(self.generate())
        modified=dict(p,payload=p['payload'][:-1]+b'!')
        with self.assertRaises(ContractError) as err:
            c.receive(modified)
        self.assertEqual(err.exception.code,'INTEGRITY_ERROR')

    def test_malformed_job_is_held(self):
        queue,dst,mid,token,q,confirm=self.prepare('G13')
        del q['request_id']
        with self.assertRaises(ContractError) as err:
            bridge.fulfill(queue,dst,mid,token,q,confirm,accept={},limits={})
        self.assertEqual(err.exception.code,'INVALID_REQUEST')
        self.assertEqual(queue.get(mid)['state'],'HOLD')
        self.assertEqual(queue.inbox('A'),[])
