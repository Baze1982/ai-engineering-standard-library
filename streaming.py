"""IO-04 ordered binary STREAM. Byte limits exclude control fields."""
from collections import deque
from hashlib import sha256
import math
import os
from pathlib import Path
import re
import stat
import tempfile
import time
from uuid import uuid4

from slcore import ContractError, check, digest, keys, natural


def _bounds(size, chunk_size, payload, result):
    check(natural(chunk_size) > 0, "chunk_size")
    check(size <= min(natural(payload), natural(result)), "stream size", "LIMIT_EXCEEDED")


def stream_bytes(data, *, chunk_size, max_payload_bytes, max_result_bytes, _digest=None):
    """One pull = one credit; close the iterator to abandon a partial response."""
    check(type(data) is bytes, "binary", "TYPE_MISMATCH")
    _bounds(len(data), chunk_size, max_payload_bytes, max_result_bytes)
    rev = digest(data) if _digest is None else _digest

    def pull():
        for seq, pos in enumerate(range(0, max(1, len(data)), chunk_size)):
            yield dict(seq=seq, rev=rev, final=pos + chunk_size >= len(data),
                       data=data[pos:pos+chunk_size])
    return pull()


def _version(s):
    return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)


def _seconds(value):
    check(type(value) in (float, int) and 0 <= value <= 2**63-1 and math.isfinite(value),
          "monotonic seconds")
    return value


class FileStream:
    """Single-owner file transfer. Source remains open and owned by caller.

    Private staging in the trusted destination directory. Incoming frames become
    visible at the new destination only after final checks. No overwrite.
    """
    def __init__(self, source, destination, *, rev, max_payload_bytes,
                 max_result_bytes, chunk_size=65536, window=1, timeout=None,
                 deadline=None, cancelled=None):
        check(type(rev) is str and re.fullmatch("[0-9a-f]{64}", rev), "rev")
        check(natural(window) > 0, "window")
        check(cancelled is None or callable(cancelled), "cancelled")
        until = _seconds(deadline) if deadline is not None else math.inf
        if timeout is not None:
            until = min(until, time.monotonic() + _seconds(timeout))
        self._until = until
        self._cancelled = cancelled
        self._stop = False
        self._source = source
        self._dest = Path(destination).absolute()
        try:
            src = os.fstat(source.fileno())
        except (OSError, AttributeError, ValueError) as e:
            raise ContractError("TRANSPORT_ERROR", "source unavailable") from e
        check(stat.S_ISREG(src.st_mode), "regular source", "UNSUPPORTED")
        _bounds(src.st_size, chunk_size, max_payload_bytes, max_result_bytes)
        self._snapshot = _version(src)
        self._size = src.st_size
        self._chunk = chunk_size
        self._window = window
        self._rev = rev
        self._hash = sha256()
        self._seq = self._offset = self.peak_frames = self.bytes_read = self.verified_bytes = 0
        self._count = max(1, (self._size + chunk_size - 1) // chunk_size)
        self._session = uuid4().hex
        self._closed = False
        self._fd = self._stage = self._checkpoint = None

    def __enter__(self):
        check(not self._closed, "closed", "CONFLICT")
        return self

    def __exit__(self, *_):
        self.close()

    def cancel(self):
        """Request cooperative cancellation at next boundary, including before publication."""
        self._stop = True

    def close(self):
        self._closed = True
        try:
            if self._fd is not None:
                os.close(self._fd)
        finally:
            self._fd = None
            if self._stage is not None:
                try:
                    os.unlink(self._stage)
                except FileNotFoundError:
                    pass
                self._stage = None

    def _guard(self):
        check(not self._stop and not (self._cancelled and self._cancelled()),
              "stream", "CANCELLED")
        check(time.monotonic() < self._until, "stream", "TIMEOUT")

    def _source_check(self):
        check(_version(os.fstat(self._source.fileno())) == self._snapshot,
              "source revision", "STALE_REFERENCE")

    def _cursor(self):
        return dict(session=self._session, rev=self._rev, seq=self._seq, offset=self._offset,
                    prefix_sha256=self._hash.hexdigest())

    def _start(self, cursor):
        self._source_check()
        if self._stage is None:
            check(cursor is None, "unknown cursor", "STALE_REFERENCE")
            self._fd, self._stage = tempfile.mkstemp(dir=self._dest.parent, prefix=".io04-")
        else:
            expected = self._cursor()
            check(type(cursor) is dict and cursor == expected and
                  all(type(cursor[k]) is type(v) for k,v in expected.items()),
                  "cursor", "STALE_REFERENCE")
            check(self._checkpoint == self._staged_version(),
                  "changed partial file", "INTEGRITY_ERROR")

    def _staged_version(self):
        actual = os.fstat(self._fd)
        check(actual.st_size == self._offset and actual.st_nlink == 1 and
              _version(actual) == _version(os.lstat(self._stage)),
              "staging", "INTEGRITY_ERROR")
        return _version(actual)

    def _read(self, seq):
        offset = seq * self._chunk
        n = min(self._chunk, self._size - offset)
        data = os.pread(self._source.fileno(), n, offset) if n else b""
        self.bytes_read += len(data)
        check(len(data) == n, "short source read", "INTEGRITY_ERROR")
        return dict(seq=seq, rev=self._rev, data=data, final=seq+1 == self._count)

    def _receive(self, frame):
        fields = ("seq", "rev", "data", "final")
        keys(frame, fields, fields)
        data = frame["data"]
        check(type(frame["seq"]) is int and frame["seq"] == self._seq and
              frame["rev"] == self._rev and frame["final"] is (self._seq+1 == self._count)
              and type(data) is bytes and len(data) == min(self._chunk, self._size-self._offset),
              "frame", "INTEGRITY_ERROR")
        check(os.write(self._fd, data) == len(data), "short stage write", "TRANSPORT_ERROR")
        self._hash.update(data)
        self._seq += 1
        self._offset += len(data)

    def _verify_stage(self):
        # Verify actual staged bytes before publishing any final path.
        observed = sha256()
        while self.verified_bytes < self._size:
            self._guard()
            n = min(self._chunk, self._size-self.verified_bytes)
            block = os.pread(self._fd,n,self.verified_bytes)
            check(len(block)==n, "short stage read", "INTEGRITY_ERROR")
            observed.update(block)
            self.verified_bytes += n
            del block
        check(observed.hexdigest()==self._rev, "staged digest", "INTEGRITY_ERROR")

    def _advance(self, cursor, max_frames):
        self._guard()
        self._start(cursor)
        remaining = self._count - self._seq
        if max_frames is not None:
            check(natural(max_frames) > 0, "max_frames")
            remaining = min(remaining, max_frames)
        # Strict credits. No lookahead across a pause or terminal boundary.
        pending = deque()
        while remaining:
            while len(pending) < min(remaining, self._window):
                self._guard()
                pending.append(self._read(self._seq + len(pending)))
                self.peak_frames = max(self.peak_frames, len(pending))
            self._guard()
            self._receive(pending.popleft())
            remaining -= 1

        self._source_check()
        self._checkpoint = self._staged_version()
        self._guard()
        done = self._seq == self._count
        if done:
            check(self._offset == self._size and self._hash.hexdigest() == self._rev,
                  "result hash", "INTEGRITY_ERROR")
            os.fsync(self._fd)
            self._verify_stage()
            self._guard()
            self._source_check()
            check(self._checkpoint == self._staged_version(), "staging", "INTEGRITY_ERROR")
            # Atomic create, no replacement, no partial result under the destination name.
            os.link(self._stage, self._dest)
        return dict(status="OK" if done else "PARTIAL", cursor=self._cursor(),
                    bytes=self._offset, coverage=dict(range=[0,self._offset], total=self._size))

    def run(self, cursor=None, *, max_frames=None):
        """Run to final unless explicitly accepting a partial checkpoint.

        On any error, abandon the session. A cursor is only valid on this object.
        """
        check(not self._closed, "closed", "CONFLICT")
        try:
            receipt = self._advance(cursor, max_frames)
        except BaseException as e:
            self.close()
            if isinstance(e, ContractError):
                raise
            if isinstance(e, (OSError, ValueError, OverflowError)):
                code = ("CONFLICT" if isinstance(e, FileExistsError) else
                        "ACCESS_DENIED" if isinstance(e, PermissionError) else "TRANSPORT_ERROR")
                raise ContractError(code, "file stream") from e
            raise
        if receipt["status"] == "OK":
            try:
                self.close()
            except OSError:
                # The destination is already committed. Do not trigger a retry.
                receipt["warnings"] = ["staging cleanup failed"]
        return receipt
