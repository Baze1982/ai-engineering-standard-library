# AI Engineering Standard Library

[日本語の原版README](README_JA.md) · [Release notes](RELEASE_NOTES.md) · [MIT License](LICENSE)

**A deterministic, local-first Python foundation for AI engineering workflows — reduce the data sent to AI, not the information needed to perform the task.**

Version **R0.3.1** | Experimental release | Logical Bus protocol **0.3.0**

This project separates deterministic work from AI reasoning. It provides reusable primitives for structured data processing, typed interchange, controlled communication, artifact generation and verification, caching, and efficient transfer. It was developed for a personal AI engineering environment inspired by semiconductor/EDA design flows.

It is not an LLM, a hosted service, a network PBX, an agent orchestrator, or a production security sandbox. No API key is needed for the included local examples or tests.

## What is included?

| Area | Entry points / modules |
| --- | --- |
| Core validation, identifiers, search, extraction and aggregation | `slcore.py`, `adapter.py` |
| Typed interchange and schema validation | `typed_io.py`, `bus.py` |
| Negotiated local transfer, reference, binary and delta routes | `bus.Channel`, `routing.py`, `reuse.py` |
| Bounded file streaming, verified completion and cancellation | `bus.FileStream`, `streaming.py` |
| Local SQLite-backed communication queue | `communication.py` |
| Document/chart creation and structural verification | `artifact.py` |
| Integration of the queue, adapter, artifacts and Bus | `bridge.py` |

### Design principles

- Keep deterministic work in software; reserve AI calls for work requiring judgment.
- Select, aggregate, or reuse only the information required by the receiver.
- Support direct transfer, typed JSON, binary transfer, scoped references, deltas, caching and streaming according to the accepted contract.
- Make version, schema, scope, authorization and failure conditions explicit.
- Choose the simplest permitted route rather than imposing a distributed system.
- Separate transport and validation from product-specific approval and security policy.

## Quick start

Download or clone the repository, then open the source directory. This experimental release deliberately retains the original flat Python module layout; it is not an installable PyPI package.

The core and local Bus example use Python 3.12 standard-library modules only. For artifact generation and all bundled tests, install the pinned direct dependencies in a virtual environment. Noto Sans CJK JP is used for Japanese chart/document tests; install that font separately if needed. Node.js is optional for the cross-language benchmark.

```sh
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell (instead of the preceding line):
# .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -B -m unittest -v
```

The original R0.3.1 baseline was validated on Linux with Python 3.12.16. Other platforms and Python versions are not claimed to be supported for every feature.

### Example: local delta transfer and cache reuse

Run the following with Python in the source directory. The payload and authorization predicate are synthetic. In a real integration, supply an authorization callback backed by current product policy; the example callback is not an authentication service.

```python
from bus import Channel, Cache
def permits(k, rev):
    return k.target == 'example' and k.access == 'reader-v1' and rev in ('r1','r2')

options = dict(target='example', rev='r2', access='reader-v1', authorize=permits,
               allowed=('binary','patch'), ttl=30, monitor=True,
               limits={'max_payload_bytes':8192,'max_result_bytes':8192})
tx = Channel(**options, cache=Cache())
rx = Channel(**options, cache=Cache())
base = b'a' * 8192
for c in (tx, rx):
    now = c.wall()
    c.cache.put(c.key,'r1',base,now=now,expires=now+30)
new = base[:-1] + b'b'
result = rx.fetch(lambda: tx.send(new,base_rev='r1'))
assert result == new and tx.stats['route']=='patch'
assert rx.fetch(lambda: None) == new and rx.stats['hits']==1
```

The first fetch reconstructs the new bytes using an authorized delta. The second fetch reuses a valid cached result. The sender and receiver use the same target, version, scope, contract and authorization context.

### Operational boundaries

- This is a synchronous local exchange; network transport and external service authentication must be provided by the integrating application.
- DIRECT relies on trusted ownership transfer. Do not use it across untrusted boundaries; disable the route if ownership cannot be guaranteed.
- REF refers to granted descriptors in the same process, not arbitrary URLs or remote files.
- Authorization is checked at the relevant boundaries, but its correctness depends on the supplied callback and access scope.
- Streaming cancellation is cooperative; it does not forcibly interrupt an OS operation. FileStream resume applies only within the same live session. The caller owns exclusive management of the destination.
- Payload/result limits are contract limits, not process-wide memory or sandbox limits.
- Legacy low-level transfer functions assume trusted input; use Channel for negotiated transfers.
- Use matching sender and receiver versions. In particular, R0.3.1 tightens artifact generation and expected-hash checks; do not mix older artifact packets with the new receiver contract.
- The software is experimental. Validate the security and reliability requirements of the intended application before use.

## Evidence and benchmarks

The release retains the original test code, logs, synthetic benchmark scripts and measured outputs. The original R0.3.1 local development evaluation reported **133/133 passing test methods**.

Selected measurements from the bundled Linux evaluation, using synthetic local data:

| Comparison | Baseline | Evaluated path | Observed result |
| --- | ---: | ---: | --- |
| 80 input rows versus 10 selected rows, same evidence ID and sum | 2,698 B | 370 B | 86.3% fewer payload bytes |
| 256 KiB transfer, JSON versus binary | 5,643.195 µs | 66.969 µs | local median latency |
| 4 MiB file save, full versus chunked, both re-reading saved bytes | 4,201,496 B | 67,678 B | 98.4% lower additional Python allocation peak |
| 256 KiB payload with a one-byte change | 262,144 B full | 301 B delta | payload size in this scenario |

The streaming case trades time for memory (8.19 ms versus 9.89 ms in the same comparison). Reference transfer also requires a receiver-side read. These are not network, host-wide memory, model-token or production service measurements. See `REPORT.md`, `PATHS.md`, `paths.json` and `reuse.json` for the exact methods, conditions and trade-offs.

### Application case studies

**PBX operational status (19 December 2026):** Automated communication with ChatGPT through the browser extension is paused pending review of compliance with applicable Terms of Use. This status applies to the separate PBX integration, not to the local Standard Library package; historical case-study measurements remain unchanged. [Full status note](https://github.com/Baze1982/ai-organization-architecture/tree/main/docs/communication-platform).

Two additional product-level experiments incorporated R0.3.1; those products and their private inputs are not distributed here.

| Product-level comparison | Observed result |
| --- | --- |
| PBX R0.10.1 → R0.11.0, five-line Windows test, 20 samples per state and version | polling response bytes 83.37–85.03% lower; median polling latency 74.27–74.41% lower; isolated live test processed 17 external/internal messages |
| CRDU 0.4 RC2 → 0.5 RC2, 80-name related-record search | 61 → 214 related records (3.51×) at 32,709 → 32,732 B of returned data; 586 of 800 candidate records were omitted by capacity limits |
| CRDU 0.5 RC1 → 0.5 RC2, same local fixed database and inputs | 80-name search median 545.6 → 329.0 ms; returned data identical in nine matched comparisons |

These are product-level results, not effects attributed solely to this library. They do not establish production-wide latency, model-token savings, or universal workload performance. The CRDU database and PBX test assets are not part of this release.

### Reproduce the local evaluation

```sh
sha256sum -c SHA256SUMS       # on systems with GNU-compatible sha256sum
python -B -m unittest -v
python -B bench_paths.py > rerun-paths.json
python -B bench_reuse.py > rerun-reuse.json
```

The historical test log is `tests.txt`; historical measurements are `paths.json` and `reuse.json`. Benchmark results depend on hardware and environment. `BASELINES.txt` records the historical predecessor/design hashes for traceability; the original internal predecessor assets are not distributed with this package.

## Documentation

- [Architecture concept (English)](https://github.com/Baze1982/personal-ai-engineering-infrastructure/blob/main/docs/research/04-standard-library-architecture/Standard_Library_Architecture_Concept_EN.pdf)
- [Development report (English)](https://github.com/Baze1982/personal-ai-engineering-infrastructure/blob/main/docs/research/04-standard-library-architecture/Standard_Library_Development_Report_Public_EN.pdf)
- Original Japanese detailed documentation: [README_JA.md](README_JA.md), [REPORT.md](REPORT.md), [CODEC.md](CODEC.md), [SELECT.md](SELECT.md), [STREAM.md](STREAM.md), [REUSE.md](REUSE.md), [PATHS.md](PATHS.md).
- [Third-party dependencies and licensing](THIRD_PARTY_NOTICES.md)
- [Release notes](RELEASE_NOTES.md)

## Contributing

Feedback, small reproducible bug reports and proposed changes are welcome. Include your Python/OS versions, the smallest synthetic input that reproduces the issue, and expected versus observed behavior. Do not post credentials, private data, or proprietary source in public issues.

## Development and license

Project owner: **Baze1982**. Human-defined requirements, architecture decisions, review and acceptance; AI-assisted design, implementation, testing and reporting.

The project's own distributable material is made available under the MIT License, to the extent the licensor holds the applicable rights. External dependencies retain their original licenses. The package does not contain third-party dependency distributions and makes no claim of affiliation with their maintainers or OpenAI. See [LICENSE](LICENSE) and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
