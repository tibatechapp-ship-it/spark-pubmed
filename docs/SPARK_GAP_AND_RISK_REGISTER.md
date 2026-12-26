# SPARK — Gap and Risk Register

**Snapshot:** 2026-12-26. Findings are based on inspected code/docs and live GitHub state; unexecuted tests are not presented as verified failures.

| ID | Priority | Finding | Evidence / affected area | Impact | Required action and verification |
|---|---|---|---|---|---|
| G-001 | P0 | PubMed deletion records are not handled in the inspected importer | `src/spark/ingest.py`; parser only yields `PubmedArticle` | Deleted citations remain searchable; corpus diverges from source | Parse `DeleteCitation`; apply idempotent delete; fixture with add/update/delete; compare final DB to expected source state |
| G-002 | P0 | No release-level ordered update coordinator or atomic snapshot promotion observed | `src/spark/ingest.py`, CLI | Interrupted multi-file import can leave partial/stale corpus | Stage snapshot; ordered manifest/checkpoints; crash/replay tests; atomic promote/rollback |
| G-003 | P1 | HTTP redirect target is validated after `urlopen` has followed redirects | `src/spark/mcp_registry.py`, `src/spark/fetch.py`, PR #10 `src/spark/baseline.py` | Potential SSRF to internal or untrusted hosts after redirect | Disable auto-redirect; validate each hop and resolved IP; adversarial redirect/DNS tests |
| G-004 | P1 | Import can report success when all parsed records are skipped as empty | `src/spark/ingest.py` | False-positive import status and empty/partial index | Require accepted count > 0 unless explicit partial mode; all-empty/malformed fixtures |
| G-005 | P1 | MeSH importer does not show full descriptor/qualifier/SCR lifecycle | `src/spark/mesh.py` | Missing biomedical concepts and stale terms | Versioned import for descriptor, qualifier, SCR; matching DTD; annual+daily delta tests |
| G-006 | P1 | MeSH table has no observed release manifest or removal strategy | `src/spark/mesh.py` | Terms from older snapshots may survive indefinitely | Build versioned snapshot and atomically swap; verify removed-term absence and rollback |
| G-007 | P1 | Semantic, vector, lexical, fusion and rerank adapters are not composed in the primary CLI search path | `retrieval.py`, `semantic.py`, `vector_index.py`, `rerank.py`, `cli.py` | Feature claims exceed end-to-end behavior; no reproducible hybrid ranking | Typed channel protocol and orchestrator; integration test with deterministic fixture |
| G-008 | P1 | E0 is not populated/frozen; current templates are not ground truth | `docs/E0_EVALUATION_PROTOCOL.md`, `docs/e0/`, `docs/ROADMAP.md` | No defensible retrieval-quality claim | 50 eligible queries, anchors, blinded pool, two assessors, adjudication, hashes, signed approvals and immutable freeze |
| G-009 | P1 | Strict top-N coverage is not exposed in CLI evaluation | PR #10 `evaluation.py` adds `require_topn_coverage`; CLI dispatch does not pass it | CLI can score incomplete top-100 pools under default false | Add explicit strict flag; strict mode in acceptance workflow; tests for unjudged top-N |
| G-010 | P1 | Metric set is incomplete for roadmap quality gates | `src/spark/evaluation.py` | Ranking changes cannot be compared with nDCG/Precision/Judged coverage | Add nDCG@k, P@k, Judged@k and per-query output; cross-check with independent IR library |
| G-011 | P1 | Evidence verification covers normalized abstract text, not scientific support | `src/spark/provenance.py` | Users may overinterpret a matching quote | Expose evidence state and explicit non-claim; retain source archive/field mapping; tests for Unicode offsets and duplicate quote occurrences |
| G-012 | P1 | FAISS index and ID sidecar are written separately | `src/spark/vector_index.py` | Crash can leave mismatched artifacts | Write generation directory + manifest, fsync/atomic pointer swap; tamper/missing/partial pair tests |
| G-013 | P1 | Optional semantic adapter has no dedicated execution job in inspected CI | `pyproject.toml`, `.github/workflows/ci.yml` | Python/model API incompatibilities can go unnoticed | Add pinned local model fixture or mocked contract job and offline integration profile |
| G-014 | P1 | Full corpus, indexing throughput, peak RAM and offline workload are unverified | README/roadmap and CI smoke scope | No production capacity or offline claim | Run staged full baseline on controlled hardware; record time, RSS, bytes, records and network denial |
| G-015 | P2 | Lexical query behavior is narrow: quoted whitespace tokens, implicit AND, no configurable field boosts | `src/spark/retrieval.py` | Reduced recall for biomedical syntax, punctuation and multi-field intent | Build domain fixtures; compare analyzer/query policies only after E0 freeze |
| G-016 | P2 | SQLite schema/index lifecycle has no observed migration/version manager | `src/spark/ingest.py` | Future schema changes may require unsafe manual rebuild | Add schema version, migrations and backup/restore tests |
| G-017 | P2 | Run Capsule is not a signature or trusted timestamp | `src/spark/run_capsule.py` and README | Manifest can be rewritten with a new digest | Add optional signed attestation and key provenance; preserve current accurate wording |
| G-018 | P2 | Runtime Docker smoke test is only CLI help with network disabled | Dockerfile and CI workflow | Does not prove corpus processing, read-only operation or resource containment | Add full staged-data offline E2E with read-only root, cap-drop, no-new-privileges, seccomp and limits |
| G-019 | P2 | Dependency resolution is not fully locked/hash-verified | `pyproject.toml`, Docker build | Rebuilds may resolve different transitive dependencies | Produce per-profile lock/constraints with hashes, SBOM and license report |
| G-020 | P2 | CI uses action version tags rather than immutable commit SHAs | `.github/workflows/ci.yml` | Supply-chain drift risk | Pin actions by full commit SHA and update via controlled automation |
| G-021 | P2 | No stage-level metrics/tracing contract observed | CLI and runtime | Hard to diagnose import/search bottlenecks | Add structured events and optional OpenTelemetry metrics/traces |
| G-022 | P2 | Search scores/runs lack a single versioned run schema across channels | retrieval/semantic/vector/rerank | Results hard to compare or reproduce | Define schema for run, channel, candidate, rank, score, timing and warnings |
| G-023 | P3 | Additional sources and PMC full text are deferred | roadmap | Narrow corpus coverage | Keep backlog; do not add until PubMed E1 and rights controls pass |
| G-024 | P3 | Distributed index/service deployment is not justified by evidence | current CLI/SQLite scope | Premature operational complexity | Revisit only after measured single-node limits |

## Risk notes

- P0 means correctness/security can invalidate corpus state or results.
- P1 blocks trustworthy adoption or a defensible release.
- P2 improves quality, operability or scale after correctness gates.
- P3 is optional expansion.
- No performance number, full corpus size, or retrieval score is inferred from test counts or source-code presence.
