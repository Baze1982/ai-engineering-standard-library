"""Combined authorization, expiry and REF scope regressions for IO-04."""
from tempfile import TemporaryFile
import unittest

from adapter import observe
from bus import Cache, Channel, ContractError


class ScopeRegressions(unittest.TestCase):
    def setUp(self):
        self.allowed = {'v1', 'v2'}
        self.now = 100

    def stream(self, *, cached=True):
        c = Channel(target='T', access='scope', rev='v2',
                    authorize=lambda k, v: v in self.allowed, fixed='patch_stream',
                    cache=Cache(), wall=lambda: self.now, chunk_size=20)
        if cached:
            c.cache.put(c.key, 'v1', b'a' * 2048, expires=120, now=self.now)
        return c

    def test_stream_base_revocation(self):
        c = self.stream()
        parts = c.send(b'b' * 2048, base_rev='v1')['payload']
        self.assertFalse(next(parts)['final'])
        self.allowed.remove('v1')
        with self.assertRaises(ContractError) as error:
            next(parts)
        self.assertIn(error.exception.code, ('ACCESS_DENIED', 'STALE_REFERENCE'))

    def test_stream_base_expiry(self):
        c = self.stream()
        parts = c.send(b'b' * 2048, base_rev='v1')['payload']
        self.assertFalse(next(parts)['final'])
        self.now = 120
        with self.assertRaises(ContractError) as error:
            next(parts)
        self.assertEqual(error.exception.code, 'STALE_REFERENCE')

    def test_missing_base_preflight(self):
        tx = self.stream()
        rx = self.stream(cached=False)
        packet = tx.send(b'b' * 2048, base_rev='v1')
        def must_not_read():
            self.fail('read DELTA payload before checking receiver base')
            yield
        packet['payload'] = must_not_read()
        with self.assertRaises(ContractError) as error:
            rx.receive(packet)
        self.assertEqual(error.exception.code, 'STALE_REFERENCE')

    def test_file_size_preflight(self):
        with TemporaryFile() as f:
            f.write(b'a' * 65536)
            f.flush()
            grants = {('T','file.bytes'):(f,None)}
            for route in ('reference', 'binary'):
                for limits in ({'max_length':100}, {'min_length':65537}):
                    with self.subTest(route=route,limits=limits):
                        c = Channel(target='T', access='scope', rev=observe(f.fileno())['rev'],
                                    authorize=lambda k,v: True, fixed=route, monitor=True,
                                    schema={'type':'bytes','constraints':limits}, wall=lambda: self.now)
                        with self.assertRaises(ContractError):
                            c.send_file(grants, [0,65536], expires=120)
                        self.assertEqual(c.stats.get('tx_source_read',0), 0)
