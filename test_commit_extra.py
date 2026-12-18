"""Recheck the staged and cached result against the expected physical bytes."""
import tempfile, unittest
from pathlib import Path
from streaming import FileStream
from bus import ContractError, digest, Cache, Channel


class CommitChecks(unittest.TestCase):
    def test_staged_bytes_before_final(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryFile() as src:
            original=b'a'*16
            src.write(original)
            src.flush()
            dest=Path(tmp)/'out'
            changed=[]
            def checkpoint():
                if not changed and st._offset==8 and st._stage:
                    with open(st._stage,'r+b') as stage:
                        stage.write(b'b')
                    changed.append(True)
                return False
            with FileStream(src,dest,rev=digest(original),chunk_size=8,max_payload_bytes=16,
                            max_result_bytes=16,cancelled=checkpoint) as st:
                with self.assertRaises(ContractError) as raised:
                    st.run()
                self.assertEqual(raised.exception.code,'INTEGRITY_ERROR')
            self.assertTrue(changed)
            self.assertFalse(dest.exists())
            self.assertEqual(list(Path(tmp).iterdir()),[])

    def test_cache_integrity_pin(self):
        c=Channel(target='result',rev='data1',access='test',authorize=lambda *_:True,
                  ttl=60,cache=Cache(),wall=lambda:0,expected_sha256=digest(b'good'))
        c.cache.put(c.key,c.rev,b'wrong',expires=60,now=0)
        with self.assertRaises(ContractError) as e:
            c.fetch(lambda:self.fail('unexpected fallback'))
        self.assertEqual(e.exception.code,'INTEGRITY_ERROR')

    def test_no_cache_write_on_corruption(self):
        c=Channel(target='result',rev='v',access='test',authorize=lambda *_:True,
                  ttl=60,cache=Cache(),wall=lambda:0,expected_sha256=digest(b'yes'))
        original=c.send(b'yes')
        with self.assertRaises(ContractError) as e:
            c.receive(dict(original,payload=b'bad'))
        self.assertEqual(e.exception.code,'INTEGRITY_ERROR')
        self.assertIsNone(c.cache.get(c.key,c.rev,now=0))
        self.assertEqual(c.receive(original),b'yes')
