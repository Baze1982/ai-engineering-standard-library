import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from bus import assemble
from slcore import ContractError, digest
from streaming import FileStream, stream_bytes


class FileTransfers(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.dest = Path(folder.name) / "result"
        self.data = bytes(range(251)) * 14
        self.src = tempfile.TemporaryFile()
        self.addCleanup(self.src.close)
        self.src.write(self.data)
        self.src.flush()
        self.src.seek(17)

    def open(self, **changes):
        args = dict(rev=digest(self.data), chunk_size=127, window=3,
                    max_payload_bytes=len(self.data), max_result_bytes=len(self.data))
        return FileStream(self.src, self.dest, **{**args, **changes})

    def assert_error(self, code, fn, *args, **kwargs):
        with self.assertRaises(ContractError) as caught:
            fn(*args, **kwargs)
        self.assertEqual(caught.exception.code, code)
        self.assertEqual(list(self.dest.parent.glob(".io04-*")), [])

    def test_resume_ordered_and_bounded(self):
        with self.open() as st:
            wait = st.run(max_frames=5)
            self.assertEqual((wait['status'], wait['bytes'], st.bytes_read), ('PARTIAL',635,635))
            self.assertFalse(self.dest.exists())
            self.assertEqual(wait['cursor']['seq'], 5)
            second = st.run(json.loads(json.dumps(wait['cursor'])), max_frames=1)
            self.assertEqual(second['cursor']['offset'],762)
            final = st.run(second['cursor'])
            self.assertEqual(final['status'],'OK')
            self.assertEqual(st.bytes_read,len(self.data))
            self.assertEqual(st.peak_frames,3)
            self.assertEqual(self.src.tell(),17)
            self.assertEqual(self.dest.read_bytes(),self.data)
            self.assert_error('CONFLICT',st.run)

    def test_cancel_unpublished(self):
        with self.open() as st:
            r = st.run(max_frames=1)
            st.cancel()
            self.assert_error('CANCELLED',st.run,r['cursor'])
            self.assertEqual(st.bytes_read,127)
            self.assertFalse(self.dest.exists())

    def test_cancel_during_prefetch(self):
        with self.open(cancelled=lambda: st.bytes_read >= 254) as st:
            self.assert_error('CANCELLED',st.run)
            self.assertEqual(st.bytes_read,254)
            self.assertFalse(self.dest.exists())

    def test_timeout_includes_pause(self):
        with patch('streaming.time.monotonic', return_value=100.0) as clock:
            with self.open(timeout=1) as st:
                r = st.run(max_frames=2)
                clock.return_value = 101.01
                self.assert_error('TIMEOUT',st.run,r['cursor'])
                self.assertFalse(self.dest.exists())
        with self.open(deadline=time.monotonic()-0.01) as st:
            self.assert_error('TIMEOUT',st.run)

    def test_limits_before_any_io(self):
        with patch("streaming.os.pread") as pread:
            for limit in ['max_payload_bytes','max_result_bytes']:
                self.assert_error("LIMIT_EXCEEDED",self.open,**{limit:len(self.data)-1})
            pread.assert_not_called()

    def test_bad_revision_and_frames(self):
        with self.open(rev='0'*64) as st:
            self.assert_error("INTEGRITY_ERROR",st.run)
        for change in [dict(seq=True),dict(seq=1),dict(final=True),dict(data=b''),dict(rev='wrong')]:
            with self.open() as st:
                read = st._read
                with patch.object(st,'_read',side_effect=lambda seq:{**read(seq),**change}):
                    self.assert_error('INTEGRITY_ERROR',st.run)
        self.assertFalse(self.dest.exists())

    def test_changed_source(self):
        with self.open() as st:
            r = st.run(max_frames=1)
            self.src.truncate(99)
            self.assert_error("STALE_REFERENCE",st.run,r['cursor'])
            self.assertFalse(self.dest.exists())

    def test_no_overwrite(self):
        with self.open() as st:
            r = st.run(max_frames=1)
            self.dest.write_bytes(b'other')
            self.assert_error('CONFLICT',st.run,r['cursor'])
            self.assertEqual(self.dest.read_bytes(),b'other')

    def test_no_prefix_mix(self):
        for change in [dict(seq=True),dict(offset=11),dict(prefix_sha256='0'*64),
                       dict(session='other'),dict(rev='wrong')]:
            with self.open() as st:
                r = st.run(max_frames=1)
                self.assert_error("STALE_REFERENCE",st.run,{**r['cursor'],**change})
        with self.open() as st:
            r = st.run(max_frames=1)
            Path(st._stage).write_bytes(b'x')
            self.assert_error("INTEGRITY_ERROR",st.run,r['cursor'])
        self.assertFalse(self.dest.exists())

    def test_zero_bytes(self):
        self.src.truncate(0)
        with self.open(rev=digest(b''),max_payload_bytes=0,max_result_bytes=0) as st:
            receipt=st.run()
            self.assertEqual(receipt['cursor']['seq'],1)
            self.assertEqual(self.dest.read_bytes(),b'')

    def test_memory_route_and_early_close(self):
        for data in [self.data, b'', b'1'*200]:
            frames = stream_bytes(data,chunk_size=100,max_payload_bytes=len(data),
                                  max_result_bytes=len(data))
            self.assertEqual(assemble(frames,digest(data),max_result_bytes=len(data)),data)
        it = stream_bytes(self.data,chunk_size=32,max_payload_bytes=5000,max_result_bytes=5000)
        self.assertEqual(next(it)['seq'],0)
        it.close()
        self.assertEqual(list(it),[])
