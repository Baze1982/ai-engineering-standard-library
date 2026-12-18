import json
import unittest
from dataclasses import replace

from reuse import Key, Cache, make_delta, apply_delta
from slcore import ContractError


K = Key('item:1', 'bytes@1', '[0,100000)', 'tenant/private:gen1')


def other_views():
    for field in ('target', 'schema', 'selection', 'access'):
        yield replace(K, **{field: 'different'})


class Reuse(unittest.TestCase):
    def error(self, code, fn, *args, **kwargs):
        with self.assertRaises(ContractError) as e:
            fn(*args, **kwargs)
        self.assertEqual(e.exception.code, code)

    def test_scope_and_expiry(self):
        c = Cache()
        self.assertTrue(c.put(K, 'v1', b'', now=1, expires=3))
        self.assertEqual(c.get(K, 'v1', now=2.99), b'')
        for key in other_views():
            self.assertIsNone(c.get(key, 'v1', now=2))
        self.assertIsNone(c.get(K, 'v2', now=2))
        self.assertIsNone(c.get(K, 'v1', now=3))
        self.assertFalse(c.put(K, 'v1', b'data', now=3, expires=3))
        self.error('INVALID_REQUEST', c.get, K, 'v1', now=float('nan'))

    def test_limits_and_lru(self):
        for c in (Cache(max_bytes=4), Cache(max_entries=2)):
            c.put(K, 'a', b'aa', expires=100, now=1)
            c.put(K, 'b', b'bb', expires=100, now=1)
            self.assertEqual(c.get(K, 'a', now=2), b'aa')
            c.put(K, 'c', b'cc', expires=100, now=3)
            self.assertIsNone(c.get(K, 'b', now=3))
            self.assertEqual(c.get(K, 'a', now=3), b'aa')
            self.assertEqual(c.invalidate(K, 'a'), 1)
            self.assertEqual(c.get(K, 'c', now=3), b'cc')
            self.assertEqual(c.invalidate(K), 1)
            self.assertIsNone(c.get(K, 'c', now=3))

    def test_revision_conflict(self):
        c = Cache(max_bytes=2)
        self.error('TYPE_MISMATCH', c.put, K, '1', bytearray(b'x'), expires=10, now=1)
        c.put(K, '1', b'xx', expires=10, now=1)
        self.error('CONFLICT', c.put, K, '1', b'yy', expires=20, now=1)
        self.assertFalse(c.put(K, '2', b'xxx', expires=10, now=1))
        self.assertEqual(c.get(K, '1', now=2), b'xx')
        c.clear()
        self.assertIsNone(c.get(K, '1', now=2))

    def test_delta_bytes(self):
        for old, new in [(b'', b''), (b'', b'abc'), (b'abc', b''), (b'abc', b'abc'),
                         (b'ad', b'abcd'), (b'abcd', b'ad'), (b'abc', b'XbY'),
                         (b'\xff', b'\x00'), (b'\x00' * 10240, b'\x00' * 16384)]:
            with self.subTest(sizes=(len(old), len(new))):
                p = make_delta(K, '前', old, '後', new)
                self.assertEqual(apply_delta(K, '前', old, '後', p, max_result_bytes=len(new)), new)
        self.error('CONFLICT', make_delta, K, 'a', b'abc', 'a', b'a')

    def test_sparse_changes(self):
        old = b'x' * 65536
        new = b'A' + old[1:-1] + b'B'
        p = make_delta(K, '1', old, '2', new)
        self.assertEqual(len(json.loads(p)['edits']), 2)
        self.assertLess(len(p), len(old))
        for field in (K.access, K.target, K.selection):
            self.assertNotIn(field.encode(), p)
        self.assertEqual(apply_delta(K, '1', old, '2', p, max_result_bytes=len(new)), new)

    def test_delta_scope(self):
        p = make_delta(K, '1', b'abc', '2', b'abcd')
        for key in other_views():
            self.error('STALE_REFERENCE', apply_delta, key, '1', b'abc', '2', p, max_result_bytes=4)
        for a, b in [('x', '2'), ('1', 'x')]:
            self.error('STALE_REFERENCE', apply_delta, K, a, b'abc', b, p, max_result_bytes=4)
        self.error('LIMIT_EXCEEDED', apply_delta, K, '1', b'abc', '2', p, max_result_bytes=3)
        self.error('INTEGRITY_ERROR', apply_delta, K, '1', b'xyz', '2', p, max_result_bytes=4)

    def test_patch_validation_and_atomicity(self):
        c = Cache()
        c.put(K, '1', b'abc', now=1, expires=5)
        raw = make_delta(K, '1', b'abc', '2', b'aXc')
        for updates in [dict(edits=[[1, 2, 'X===']]), dict(sha256='broken'),
                        dict(edits=[[1, 2, 'WA=='], [1, 2, 'WA==']]),
                        dict(edits=[[True, 2, 'WA==']]), dict(extra=1)]:
            bad = json.dumps({**json.loads(raw), **updates}).encode()
            self.error('INTEGRITY_ERROR', apply_delta, K, '1', c.get(K, '1', now=2),
                       '2', bad, max_result_bytes=10)
        for bad in [b'\xff', b'{"rev":"2",'+raw[1:], raw[:-1]]:
            self.error('INTEGRITY_ERROR', apply_delta, K, '1', b'abc', '2', bad, max_result_bytes=10)
        self.assertEqual(c.get(K, '1', now=3), b'abc')
        self.assertIsNone(c.get(K, '2', now=3))
