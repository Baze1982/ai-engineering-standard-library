"""Local, reproducible IO-04 trials. No product data, service or network."""
import json
import os
import platform
import shutil
import subprocess
import statistics
import tempfile
import tracemalloc
from decimal import Decimal
from hashlib import sha256
from math import ceil
from pathlib import Path
from time import perf_counter_ns, process_time_ns
from unittest.mock import patch

import adapter
import bus
import slcore
from streaming import FileStream


def require(value):
    if not value:
        raise RuntimeError("unexpected benchmark result")


def profile(tx, rx, verify, *, rounds=11, batch=1):
    """Time the pair, then separately probe each leg; no clocks between legs."""
    def path():
        return rx(tx())

    def sample(fn):
        elapsed, cpu = [], []
        for _ in range(rounds):
            t0 = perf_counter_ns()
            t1 = process_time_ns()
            for _ in range(batch):
                fn()
            cpu.append((process_time_ns() - t1) / batch)
            elapsed.append((perf_counter_ns() - t0) / batch)
        tracemalloc.start()
        try:
            fn()
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        return dict(wall_median_us=round(statistics.median(elapsed) / 1000, 3),
                    wall_p95_us=round(sorted(elapsed)[ceil(.95 * rounds)-1] / 1000, 3),
                    cpu_median_us=round(statistics.median(cpu) / 1000, 3),
                    python_peak_B=peak)

    verify(path())
    stats = dict(rounds=rounds, batch=batch, e2e=sample(path))
    msg = tx()
    stats["tx"] = sample(tx)
    stats["rx"] = sample(lambda: rx(msg))
    verify(rx(msg))
    return stats


def direct():
    value = [17, 25]
    identity = lambda x: x
    def via():
        return bus.transfer(value)["payload"]
    verify = lambda x: require(x is value)
    with patch.object(json, "dumps", side_effect=AssertionError("serialized")):
        require(bus.transfer(value)["mode"] == "DIRECT")
        verify(via())
    return dict(identity=True, json_dumps=False, encoded_bytes=0,
                baseline=profile(lambda: value, identity, verify, batch=2000),
                direct=profile(via, identity, verify, batch=2000))


def typed():
    import typed_io
    schema = dict(type="record", fields={"amount": {"type": "decimal"}, "v": {"type": "int"}})
    value = {"amount": Decimal("2.5000"), "v": 2**60 + 1}
    def reference():
        return json.dumps({k: str(v) for k, v in value.items()}, separators=(",", ":")).encode()
    def receive(raw):
        r = json.loads(raw)
        return {"amount": Decimal(r["amount"]), "v": int(r["v"])}
    def verify(obj):
        require(obj == value and obj["amount"].as_tuple() == value["amount"].as_tuple()
                and type(obj["v"]) is int)
    send = lambda: typed_io.encode(value, schema)
    receive_typed = lambda raw: typed_io.decode(raw, schema)
    # Interoperability check outside the timings; decimal is an exact string.
    node = shutil.which("node")
    js_runtime = None
    if node:
        js = """
          const obj = JSON.parse(require("node:fs").readFileSync(0,"utf8"));
          if (typeof obj.v !== "string" || BigInt(obj.v) !== 2n**60n + 1n ||
              obj.amount !== "2.5000") process.exit(1);
          process.stdout.write(JSON.stringify({v: BigInt(obj.v).toString(),amount: obj.amount}));
        """
        echoed = subprocess.run([node, "-e", js], input=send(), capture_output=True,
                                check=True, timeout=5).stdout
        verify(receive_typed(echoed))
        js_runtime = subprocess.check_output([node, "-v"], text=True, timeout=5).strip()
    return dict(baseline_B=len(reference()), typed_B=len(send()), node_roundtrip=js_runtime,
                plain=profile(reference, receive, verify, batch=50),
                checked=profile(send, receive_typed, verify, batch=50))


def select():
    # The same logical request, filtered on the receiver or on the sender.
    count = 8192
    with tempfile.TemporaryFile() as f:
        for i in range(count):
            f.write(b'{"id":%d,"value":%d}\n' % (i, i % 71))
        f.flush()
        size = f.tell()
        schema = {"id": ("int", False), "value": ("int", False)}
        grants = {("trial", "table.rows"): (f, schema)}
        req = dict(op="GET", target="table.rows", asset="trial",
                   expected_rev=adapter.observe(f.fileno())["rev"])
        def read(sel):
            r = adapter.execute(dict(req, select=sel), grants, budget=size)
            require(r['status'] == 'OK')
            return r
        results = dict(rows=count, source_B=size)
        for k in (0, count - 1):
            sel = dict(filter={"field": "id", "operator": "ge", "value": k},
                       limit=1, fields=["value"])
            def via_rx(out):
                return slcore.run(dict(op="GET", target="table.rows", select=sel),
                                  out["payload"], schema)
            verify = lambda obj: require(obj == [{"value": k % 71}])
            trial = {}
            for name, tx, rx in [("full", lambda: read({}), via_rx),
                                 ("selected", lambda: read(sel), lambda out: out["payload"])]:
                r = tx()
                trial[name] = dict(tx_read_B=r["metrics"]["bytes_read"], rx_extra_read_B=0,
                                   rows_transferred=len(r["payload"]),
                                   **profile(tx, rx, verify, rounds=7))
                del r
            results["first" if k == 0 else "last"] = trial
        return results


def large():
    size = 4 * 1024 * 1024
    chunk = 65536
    with tempfile.TemporaryDirectory() as d, tempfile.TemporaryFile() as f:
        dest = Path(d) / "result.bin"
        block = bytes(range(256)) * (chunk // 256)
        h = sha256()
        for _ in range(size // chunk):
            f.write(block)
            h.update(block)
        f.flush()
        rev = h.hexdigest()
        def one_block():
            buf = os.pread(f.fileno(), size, 0)
            require(sha256(buf).hexdigest() == rev)
            with tempfile.NamedTemporaryFile(dir=d) as temp:
                require(temp.write(buf) == size)
                temp.flush()
                os.fsync(temp.fileno())
                del buf
                require(sha256(os.pread(temp.fileno(),size,0)).hexdigest()==rev)
                os.link(temp.name, dest)
        def open_stream():
            return FileStream(f, dest, rev=rev, chunk_size=chunk, window=1,
                              max_payload_bytes=size, max_result_bytes=size)
        def streaming():
            with open_stream() as s:
                require(s.run()["status"] == "OK" and s.bytes_read == size and s.verified_bytes == size and s.peak_frames == 1)
        def compare(fn):
            elapsed, cpu = [], []
            for i in range(13):
                if i == 12:
                    tracemalloc.start()
                t0 = perf_counter_ns()
                t1 = process_time_ns()
                fn()
                c = process_time_ns() - t1
                t = perf_counter_ns() - t0
                if i == 12:
                    peak = tracemalloc.get_traced_memory()[1]
                    tracemalloc.stop()
                elif i:
                    elapsed.append(t)
                    cpu.append(c)
                require(sha256(dest.read_bytes()).hexdigest() == rev)
                dest.unlink()
            return dict(rounds=len(cpu), batch=1, e2e=dict(
                wall_median_us=round(statistics.median(elapsed)/1000, 3),
                wall_p95_us=round(sorted(elapsed)[ceil(.95 * len(cpu))-1]/1000, 3),
                cpu_median_us=round(statistics.median(cpu)/1000, 3), python_peak_B=peak))
        stats = dict(source_B=size, result_B=size, stage_verify_read_B=size, chunk_B=chunk, window=1,
                     single=compare(one_block), stream=compare(streaming))
        with open_stream() as s:
            r = s.run(max_frames=1)
            require(r["status"] == "PARTIAL")
            s.cancel()
            try:
                s.run(r["cursor"])
            except slcore.ContractError as e:
                require(e.code == "CANCELLED" and not dest.exists() and s.bytes_read == chunk)
                stats["cancel_read_B"] = s.bytes_read
            else:
                raise RuntimeError("cancel undetected")
        return stats


def evidence():
    # Pre-filter only when the decision is fully determined by the supplied fields.
    rows = [{"id": i, "open": i % 8 == 0, "value": i % 17} for i in range(80)]
    schema = {"id": ("int", False), "open": ("bool", False), "value": ("int", False)}
    query = dict(op="GET", target="table.rows",
                 select=dict(filter=dict(field="open", operator="eq", value=True)))
    def send(limited):
        req = query if limited else dict(op="GET", target="table.rows")
        data = slcore.run(req, rows, schema)
        return json.dumps(dict(source="trial@1", criterion="open", rows=data),
                          separators=(",", ":")).encode()
    def decide(msg):
        doc = json.loads(msg)
        matches = [r for r in doc["rows"] if r["open"]]
        return doc["source"], [r["id"] for r in matches], sum(r["value"] for r in matches)
    ids = list(range(0, 80, 8))
    answer = ("trial@1", ids, sum(i % 17 for i in ids))
    verify = lambda obj: require(obj == answer)
    return dict(full_B=len(send(False)), selected_B=len(send(True)), decision=answer,
                ai_tokens=None, model_call=False,
                full=profile(lambda: send(False), decide, verify, batch=50),
                selected=profile(lambda: send(True), decide, verify, batch=50))


if __name__ == "__main__":
    stats = dict(python=platform.python_version(), platform=platform.system(),
                 T01=direct(), T02=typed(), T03=select(), T06=large(), T08=evidence())
    print(json.dumps(stats, indent=2, allow_nan=False))
