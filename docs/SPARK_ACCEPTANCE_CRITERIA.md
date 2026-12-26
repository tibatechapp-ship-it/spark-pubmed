# SPARK — Acceptance Criteria and Verification Contract (v3)

Passing unit tests alone is never sufficient. Every accepted capability must be connected to a commit, a reproducible command, an environment manifest and retained output artifacts.

## 1. Global rules

- Every run records commit, Python/runtime, dependency lock hash, source/model hashes, configuration, corpus generation and UTC timestamp.
- Every corpus/index has immutable release identity and reproducible build manifest.
- All source events reconcile to accepted, rejected, skipped-empty, duplicate and deleted counts. Silent drops are forbidden.
- No retrieval-quality claim before E0 is populated, adjudicated and frozen.
- No engine/model selection based only on package maturity or external benchmark claims.
- No network fallback in offline profiles.
- MCP registry metadata never authorizes download, installation or execution.
- Unsupported optional Python/platform combinations must be explicit.

## 2. Test taxonomy

| Class | Purpose | Required examples |
|---|---|---|
| Unit | Pure parsing, metrics, query builder, hashing and decision logic | malformed XML, sequence decisions, BM25 query escaping, RRF determinism |
| Integration | Real SQLite/FTS, journal, snapshot and adapter boundaries | add/revise/delete, replay, schema migration, vector generation |
| End-to-end | Supported operator workflows | CLI ingest → search → evidence → update → rollback |
| Data integrity | Prove source-to-corpus reconciliation | checksum mismatch, zero accepted, invalid records, duplicate identifiers, stale/gap |
| Retrieval quality | Measure judged relevance | per-query MRR, Recall, nDCG, P@k, Judged@k |
| Engine comparison | Fair lexical alternatives | same corpus/analyzer/query/qrels/hardware |
| Hybrid ablation | Incremental value of each channel | BM25, dense, RRF, rerank on/off |
| Evidence | Verify exact source and text span | Unicode, offsets, normalization, source tampering, missing artifact |
| Security | Validate boundaries | SSRF, redirects, DNS rebinding, malicious MCP schema/output, sandbox |
| Offline/container | Prove zero-egress execution | full workflow with network none and staged data/models |
| Performance | Establish capacity | throughput, p50/p95/max, peak RSS/VRAM, index bytes, cold start |
| Compatibility | Support declared profiles | Python 3.12–3.15 core; extras on each supported wheel/platform |

## 3. Data ingestion and snapshots

- Source manifest records release, exact filename, sequence, exact bytes, byte size, published checksum, local SHA-256, DTD identity and retrieval timestamp.
- Hash is computed over the exact bytes parsed; source cannot be mutated between hash and parse without detection.
- Baseline completeness and numbered update sequence are enforced; duplicate replay is a documented no-op; stale/gapped input fails closed.
- Every XML article/delete event is accounted for; invalid records have a rejection reason and quarantine policy.
- Empty input and zero-accepted/no-delete input fail closed.
- DeleteCitation removes PMID from canonical docs, FTS, vector indexes and all derived stores; tombstone is retained.
- Reinstatement requires an explicit, verified newer authoritative source.
- Crash at every file and promotion checkpoint leaves the last good generation active.
- Rollback is locked, journaled and validates the target snapshot.
- Full promotion gate checks SQLite integrity, one-to-one docs/FTS identifier equality, expected counts, all-record hash verification or an explicitly approved full digest, and journal completeness.
- Schema upgrades are versioned, reversible where possible, and tested from every supported prior schema.

## 4. Retrieval and ranking

- Lexical analyzer, fields, weights, filters, query normalization and BM25 parameters are versioned.
- Query semantics have biomedical fixtures for hyphenation, Greek letters, gene/protein symbols, acronyms, phrases and punctuation.
- Every channel uses the same corpus generation and stable PMID identity.
- Dense model/tokenizer revisions and hashes are immutable; model loading is local-only.
- Vector manifest binds index, IDs, model and corpus generation; update/delete behavior is tested.
- Fusion deduplicates by PMID and preserves channel rank, raw score, latency and RRF contribution.
- RRF constants and weights are recorded and frozen for each evaluation run.
- Reranker candidate cap is enforced; final result IDs remain stable PMID values.
- Per-query and aggregate metrics include MRR@10, pooled Recall@100, nDCG@10, P@5/P@10 and Judged@k; report U/unjudged counts and pool depth.
- Engine comparisons use identical corpus, qrels, query set, analyzer, fields, filters, top-k, hardware and cache protocol.

## 5. E0 freeze requirements

- Exactly 50 eligible pilot queries or a versioned protocol amendment.
- Independent query authoring and documented sampling rationale.
- Inclusion/exclusion criteria and independently verified anchors.
- No PMID/DOI/title/URL leakage into retrieval-visible query text.
- Blinded candidate pool with contributor/rank metadata stored separately.
- Two independent judgments per pooled record or a documented exception; all disagreements adjudicated.
- R/N/U labels, assessor IDs, timestamps and rationale retained.
- No query with zero adjudicated relevant records at freeze.
- Query set, qrels, pool and corpus identity SHA-256 hashed.
- Validator report, human approvals and immutable freeze manifest.
- Separate future holdout required after E0 informs tuning.

## 6. Evidence and provenance

- Every evidence item resolves to PMID, source release, source artifact, record hash, field, parser/normalization version, exact offsets and quote hash.
- Offset unit is explicitly documented; Unicode roundtrip fixtures pass.
- Quote occurrence, record integrity and scientific claim support are separate status fields.
- Missing/tampered source artifacts fail verification.
- A hash capsule is not described as a signature or trusted timestamp without cryptographic attestation.

## 7. MeSH lifecycle

- Release ID, DTD, source URL, retrieval time and checksum recorded.
- Descriptor, qualifier and SCR classes handled according to the official release.
- Tree numbers and relations preserved; retired/replaced concepts represented.
- Daily SCR/RDF delta replay is idempotent.
- New release builds side-by-side and promotes/rolls back atomically.
- Search output identifies the exact MeSH release and terms applied.

## 8. MCP and network security

- Redirects are validated before contact; DNS answers are validated and the chosen address is pinned to the socket.
- Reject loopback, private, link-local, multicast, reserved and non-approved destinations.
- HTTPS origin policy, response bytes, timeouts, pages and output size are bounded.
- MCP discovery, acquisition, approval and execution are separate states.
- Tool schemas are strict; explicit allowlists, cancellation and audit records exist.
- Sandbox uses non-root/rootless where possible, read-only root, no-new-privileges, dropped capabilities, seccomp, no Docker socket, no host mounts, no host network, network off by default, and CPU/RAM/PID/time/output limits.
- SDK optional tests must execute; a skipped test cannot count as an integration pass.

## 9. Runtime, packaging and supply chain

- Core CI passes on Python 3.12–3.15.
- Optional extras have explicit Python/platform matrix and actual non-skipped tests.
- Release profiles use complete hash-locked dependency graphs.
- Container base images are digest-pinned; GitHub Actions are pinned to immutable commit SHAs.
- Offline wheelhouse, models and datasets are complete and hashed.
- SBOM and license report generated; artifacts carry verifiable provenance/attestation.
- Full-corpus E2E runs with network disabled, read-only root and resource limits.

## 10. Performance protocol

- Record hardware/OS/CPU/RAM/GPU, storage type, Python/runtime, dependency lock, corpus generation and cache state.
- Run one cold-start and at least three warm repetitions.
- Report p50/p95/max latency by pipeline stage and end-to-end.
- Report ingest records/sec, source bytes/sec, index build time, peak RSS/VRAM, database bytes, FTS/vector bytes and cold start.
- Store raw timings and environment manifests; never infer performance from test counts.
- For ANN, compare recall against exact FAISS Flat ground truth.

## 11. Release gate

A release is accepted only when ingestion integrity, E0 freeze, E1 full-corpus baseline, retrieval quality, MeSH, evidence, network security, offline runtime, packaging, migration and rollback criteria all have attached evidence. Any unsupported or untested capability remains labeled partial, unsupported or unverified.
