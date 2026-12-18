# R0.3.1 — Experimental Release

Source baseline date: 2026-12-18 (JST)  
Suggested Git tag: `v0.3.1`  
Suggested GitHub release status: **Pre-release**

This is the first public-source candidate for the AI Engineering Standard Library. The underlying verified development release is R0.3.1, with logical Bus protocol version 0.3.0. The public packaging adds documentation, licensing and a refreshed package checksum manifest; it does not change the 27 original Python source/test/benchmark files.

## Highlights

- Structured validation, selection, aggregation and typed local I/O.
- Negotiated direct, JSON, binary, reference, delta and streaming routes.
- Authorization-aware cache and delta reuse; bounded file-stream verification.
- Local communication queue, document/chart creation, and artifact-hash validation.
- Original evaluation: **133/133** test methods passed in the Linux/Python 3.12.16 environment, including 116 previous tests and 17 additional tests.

Public-package preparation check: the original 27 Python files were byte-for-byte identical to the source baseline, the README example completed successfully, and 133/133 bundled test methods passed again on Linux/Python 3.12.16. This was a packaging check, not a new product qualification.

The R0.3.1 corrections address reference and payload constraints, stale/invalid cache baselines during delta streaming, artifact identity and generation, communication hold behavior, typed precision and final saved-file integrity. See the original [REPORT.md](REPORT.md) for the detailed record.

## Scope

Experimental, local-first reference library. No external network service, model, product credentials, private operational database, or packaged dependency binaries are included. No production-safety, third-party patent non-infringement, or platform-wide performance guarantee is made. Integrators remain responsible for application authorization, trust boundaries, environment-specific validation and deployment policy.

## Provenance

Original internal integrated source distribution: `Standard_Library_Integrated_R0.3.1_JA.zip`

SHA-256: `184613f1707ca892d3b37e0fd2e3908cfcb73bc44900af582a81b6e4c72cd78e`

The original Japanese README is retained as `README_JA.md`. Original code, requirements, technical documents, tests, benchmark outputs and historical logs are retained. The new `SHA256SUMS` covers this public-source package, excluding the manifest itself. The original internal baseline archive is preserved independently.
