# Security Policy

## Reporting a vulnerability

Do not publish credentials, private data, or a working exploit in a public issue.

Use GitHub's private vulnerability reporting feature for this repository if it is enabled. If it is unavailable, contact the repository maintainers privately through an established channel and include:

- A concise description of the affected component.
- Reproduction steps that do not expose real personal or confidential data.
- Potential impact and any suggested mitigation.

## Scope

Security reports may include unsafe parsing of downloaded XML, path traversal, archive handling, denial-of-service risks, accidental data disclosure, dependency vulnerabilities, and integrity failures in downloaded inputs or generated indexes.

SPARK is an early-stage research software project. No security response-time guarantee is currently established.


## Runtime guards

- **XML entity expansion.** `spark.xml_guard` inspects the prolog before parsing and refuses any
  internal DTD subset that declares entities (general or parameter), unsupported prolog
  declarations, and prologs larger than 1 MiB. It is byte-preserving, so source fingerprints are
  unaffected. Applies to `ingest`, `update` and `mesh-ingest`.
- **HTTP API.** Loopback-only by default; non-loopback requires an explicit opt-in plus a bearer
  token compared in constant time. Per-client rate limits, a bounded worker pool and socket
  timeouts are enforced; responses never include stack traces.
- **Platform constraint.** Cross-process snapshot locking depends on `fcntl` (POSIX). Elsewhere it
  degrades to a warned no-op and single-writer discipline must be enforced externally.
