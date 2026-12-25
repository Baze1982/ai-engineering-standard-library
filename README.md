# AI Engineering Standard Library (StdLib)

**A deterministic, local-first Python foundation for AI engineering workflows.**

Version **R0.3.1** · Experimental release · Logical Bus protocol **0.3.0**

[日本語の原版README](README_JA.md) · [Release notes](RELEASE_NOTES.md) · [Original release and detailed English README (v0.3.1)](https://github.com/Baze1982/ai-engineering-standard-library/tree/v0.3.1) · [MIT License](LICENSE)

StdLib separates deterministic software processing from AI reasoning: select, aggregate, validate and reuse the information needed for a task before sending it to AI. It applies semiconductor/EDA engineering practices to reusable AI engineering infrastructure.

It is not an LLM, a hosted service, a network PBX, an agent orchestrator or a production security sandbox. The included local examples and tests do not require an API key.

## What it provides

| Capability | Modules / interfaces |
| --- | --- |
| Structured data validation, identifiers, search, extraction and aggregation | `slcore.py`, `adapter.py` |
| Typed I/O and schemas | `typed_io.py`, `bus.py` |
| Negotiated direct, JSON, binary, reference and delta transfer | `bus.Channel`, `routing.py`, `reuse.py` |
| Bounded file streaming, cancellation and verification | `bus.FileStream`, `streaming.py` |
| Local SQLite communication queue | `communication.py` |
| Document/chart generation and verification | `artifact.py` |
| Integration | `bridge.py` |

## Quick start

Clone or download the repository and work in its root directory. This experimental version uses a flat Python module layout, not a PyPI package.

```sh
git clone https://github.com/Baze1982/ai-engineering-standard-library.git
cd ai-engineering-standard-library
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell (instead of the preceding line):
# .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -B -m unittest -v
```

The original validation used Linux and Python 3.12.16. Core and local Bus examples require only Python 3.12 standard-library modules. Install Noto Sans CJK JP for the Japanese chart/document tests; Node.js is optional for the cross-language benchmark. Other platforms and versions are not qualified for every feature.

### Example: authorized local delta transfer and cache reuse

Run in the repository root. The authorization predicate and data are synthetic. Real applications must provide a callback backed by current product policy.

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

The first fetch reconstructs the new bytes using an authorized delta. The second reuses the matching cached result. Sender and receiver share the same target, version, scope, contract and authorization context.

## Selected verification results

**133/133** local test methods passed in the original R0.3.1 evaluation and were reproduced in the public-package preparation check.

| Synthetic local comparison | Baseline → evaluated result |
| --- | --- |
| 80 input rows → 10 selected rows, same evidence ID and sum | 2,698 → 370 B (86.3% fewer payload bytes) |
| 256 KiB JSON → binary transfer | 5,643.195 → 66.969 µs median |
| 4 MiB full → chunked file save, both re-reading saved bytes | 4,201,496 → 67,678 B additional Python allocation peak (98.4% lower) |
| 256 KiB payload with one byte changed, full → delta | 262,144 → 301 B payload |

The streaming comparison trades time for memory (8.19 → 9.89 ms); reference transfer requires a receiver-side read. The results are not network latency, host-wide memory, actual LLM token or production measurements.

### Application case studies

| Product-level comparison | Observed result |
| --- | --- |
| CRDU 0.4 RC2 → 0.5 RC2, 80-name related-record search | 61 → 214 records (3.51×) under the 32 KiB output limit; 586 of 800 candidates omitted |
| CRDU 0.5 RC1 → 0.5 RC2, same fixed database and inputs | 545.6 → 329.0 ms median; output identical in nine matched comparisons |
| PBX R0.10.1 → R0.11.0, five-line Windows test, 20 samples per state and version | Polling response bytes 83.37–85.03% lower; median polling latency 74.27–74.41% lower; isolated live test processed 17 external/internal messages |

These product-level comparisons include product-specific changes; they do not isolate the contribution of StdLib. The private CRDU database and PBX integration assets are not distributed here. Overall AI response quality, actual token savings and end-to-end operational efficiency remain unverified.

**PBX status (19 December 2026):** Automated ChatGPT communication through the browser extension is paused pending review of applicable Terms of Use. This status applies to that separate integration, not the local Standard Library. [Full status note](https://github.com/Baze1982/ai-organization-architecture/tree/main/docs/communication-platform).

## Verification and technical documentation

```sh
sha256sum -c SHA256SUMS       # GNU-compatible sha256sum
python -B -m unittest -v
python -B bench_paths.py > rerun-paths.json
python -B bench_reuse.py > rerun-reuse.json
```

The checksums on the main branch cover its listed source and documentation files. The original R0.3.1 public release, documentation and checksum manifest remain available at [v0.3.1](https://github.com/Baze1982/ai-engineering-standard-library/tree/v0.3.1). The 25 December 2026 main-branch revision changes documentation and the README checksum only, not the library implementation or original release.

| Topic | Reference |
| --- | --- |
| Evaluation and measured conditions | [REPORT.md](REPORT.md), [PATHS.md](PATHS.md), [tests.txt](tests.txt), [paths.json](paths.json), [reuse.json](reuse.json) |
| Typed I/O, selection, streaming and reuse | [CODEC.md](CODEC.md), [SELECT.md](SELECT.md), [STREAM.md](STREAM.md), [REUSE.md](REUSE.md) |
| Detailed original English usage and scope | [README at v0.3.1](https://github.com/Baze1982/ai-engineering-standard-library/blob/v0.3.1/README.md) |
| Japanese original technical documentation | [README_JA.md](README_JA.md) |
| Historical predecessor/design hashes | [BASELINES.txt](BASELINES.txt) (internal predecessor files are not distributed) |

Benchmark results depend on the hardware and execution environment.

## Operational boundaries

- Synchronous local exchange only; integrators provide network transport and external authentication.
- DIRECT relies on trusted ownership transfer; disable it across untrusted boundaries. REF is limited to granted descriptors in the same process, not arbitrary URLs or remote files.
- Authorization depends on the application callback and access scope. Verify authorization, version and scope before reuse.
- File-stream cancellation is cooperative; resume is limited to the same live session. The caller owns exclusive destination management.
- Payload/result limits are contract limits, not process-wide memory or sandbox limits.
- Legacy low-level transfer functions assume trusted input; use Channel for negotiated routes.
- Use matching sender and receiver versions. R0.3.1 tightens artifact identity and expected-hash checks; do not mix older artifact packets with the new receiver contract.
- This experimental software requires application-specific security and reliability validation before use.

## Research and related projects

- [StdLib concept, development and CRDU application reports — English / 日本語](https://github.com/Baze1982/personal-ai-engineering-infrastructure/tree/main/docs/research/04-standard-library-architecture)
- [AI Operations Libraries (AOL)](https://github.com/Baze1982/personal-ai-engineering-infrastructure/tree/main/docs/research/05-ai-operations-libraries) — operational checks built on StdLib R0.3.1; separate design and implementation reports.
- [Personal AI-Assisted Engineering Infrastructure](https://github.com/Baze1982/personal-ai-engineering-infrastructure) — integrated research and development context.
- [Engineering profile](https://github.com/Baze1982).

## Contributing and license

Feedback, reproducible bug reports and proposed changes are welcome. Include Python/OS versions, a minimal synthetic input, and expected versus observed behavior. Do not post credentials, private data or proprietary source.

Project owner: **Baze1982**. Human-defined requirements, architecture decisions, review and acceptance; AI-assisted design, implementation, testing and reporting.

The project's own distributable material is available under the [MIT License](LICENSE), to the extent the licensor holds the applicable rights. Dependencies retain their original licenses; see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md). No affiliation with their maintainers or OpenAI is claimed.
