# SPARK — Comprehensive Engineering Audit

> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في `docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط.

**Audit snapshot:** 2026-12-26 (v2 refresh)  
**Repository:** `tibatechapp-ship-it/spark-pubmed`  
**Audited base:** `main` at `05bd25bff5eca04b033430ddc273b4a5e6ad3e36`  
**Additional reviewed changes:** PR #10 head `4765c9fc57f76331acf3fc485f49c59e49463bd3`; PR #12 head `4cbcc511df24515ffc04d7ae6c92403ee726182d` (audit-verified hardening, open draft)  
**Status:** evidence-backed audit; v2 adds a full local clone, executed tests, independent probe reproduction and external version verification (see `SPARK_AUDIT_EVIDENCE.md` §7 and `SPARK_CLAIM_VERIFICATION.md`).  
**Change boundary:** this audit branch carries documentation only. PR #12 carries code fixes on a separate branch; `main` is untouched and nothing is merged.

## 1. Executive assessment

SPARK has moved beyond a scaffold. The default branch contains a functioning Python CLI foundation for streaming PubMed XML/GZIP ingestion, SQLite/FTS5 indexing, lexical retrieval, exact MeSH term expansion, metadata-only PubMed search, evidence-string verification, and reproducibility manifests. Optional adapters exist for local embeddings, FAISS exact cosine search, and Cross-Encoder reranking. MCP support is currently registry metadata discovery only.

The project is **not yet a validated biomedical retrieval product**. The official PubMed baseline has not been fully downloaded/imported; the E0 query set and judgments are not populated/frozen; the semantic/vector/reranking adapters are not integrated into a complete search pipeline; release-scale MeSH ingestion is not proven; and full offline/resource-constrained corpus operation is unverified.

v2 audit status change: the highest-priority defects found by v1 (deletion handling, redirect-before-validation, empty-import contract, unbounded decompression, MeSH query leak, config cross-check, capsule path escape, atomic sidecar) are now **implemented as code on PR #12** with regression tests, green CI and independent re-verification — but they are **not on `main`** until that PR is reviewed and merged. All unmerged work is described in this report as pending, never as shipped.

The strongest current design choice is the evidence-gate philosophy: no engine/model winner or retrieval-quality claim before a frozen evaluation. Preserve it.

## 2. Live repository state (verified 2026-12-26)

- Default branch: `main`; audited SHA `05bd25bff5eca04b033430ddc273b4a5e6ad3e36`; package `spark-retrieval`, import/CLI namespace `spark`; core declares Python 3.12–3.15.
- PR #10 open, non-draft, based on `main` (head `4765c9f`): E0 coverage metrics, query-set validator, pubmed26 baseline manifest. CI run #51918481060 successful (seven jobs).
- PR #11 open draft (this branch): eight audit documents plus `SPARK_CLAIM_VERIFICATION.md`; CI successful on head `24ce34c`.
- PR #12 open draft (head `4cbcc51`): audit-verified hardening — `DeleteCitation` with `deletion_ledger`, all-empty import fail-closed, decompression cap, MeSH expansion safety fallback, config cross-validation, evidence `field`/`is_deleted`, capsule path-escape rejection, atomic FAISS sidecar, pre-connection redirect/origin/DNS validation via new `src/spark/http_safe.py`, `checkout@v7`. Pull-request CI run #51942703194 successful (seven jobs).
- PR #5/#6/#7/#8/#9 merged; PR #1 merged (draft); PR #2/#3/#4 closed without merge.
- 13 remote branch heads at v2 inspection (v1 saw 11; `fix/spark-audit-verified-fixes` was created empty in between and now carries PR #12).
- Legacy commit status on the audited `main` SHA: one successful deployment status, context `daring-flow - spark-pubmed` (Railway integration). It is not a branch-protection check requirement and is separate from the seven CI check-run jobs.

## 3. What is implemented versus claimed

| Capability | Verified implementation | Not established |
|---|---|---|
| Intake | ElementTree streaming of `PubmedArticle`; GZIP by `.gz` suffix; per-file SQLite transaction; PMID upsert; **on PR #12:** `DeleteCitation` removal + tombstone ledger, decompression cap, all-empty fail-closed | Full baseline import; daily update orchestrator with ordered replay/checkpoints/snapshot promotion (G-002) |
| Index/store | SQLite `docs` + FTS5 | Schema migration/versioning, WAL profile, immutable snapshots, multi-writer scale |
| Lexical recall | Quoted FTS5 query builder; SQLite BM25; deterministic PMID tie-break | Biomedical relevance, analyzer suitability, field boosts, robust query parsing |
| MeSH | Descriptor records, terms and tree-number storage; exact-term expansion; **on PR #12:** safe quoted fallback for unmatched terms | Qualifiers/SCRs, annual+daily release lifecycle, complete hierarchy semantics |
| Semantic | Local-only Sentence Transformers embedding adapter (`local_files_only`, `trust_remote_code=False`) | Model quality, corpus embedding pipeline, vector persistence lifecycle |
| Vector | FAISS `IndexFlatIP` exact cosine baseline; **on PR #12:** atomic ID sidecar write | ANN decision, update/delete synchronization with corpus changes |
| Fusion | Weighted RRF helper and contribution trace | End-to-end channel orchestration and evaluated weights |
| Rerank | Local bounded Cross-Encoder adapter | Integrated candidate pipeline and measured gain/latency |
| Evidence | Record SHA-256 recomputation and exact abstract substring offsets; **on PR #12:** title/any field selector and deletion-ledger status | Original-source byte/field provenance, citation graph, claim-support validation |
| PubMed API | Bounded E-utilities esearch/esummary metadata lookup; **on PR #12:** origin/redirect validated before connection | Offline behavior beyond CI smoke; results are explicitly not verified evidence |
| MCP | Bounded metadata-only registry search; execution disabled | Server acquisition, sandbox execution, approved tool invocation |
| Capsule | Content-addressed manifest and file hash verification; **on PR #12:** default rejection of paths escaping the manifest folder | Digital signature, trusted timestamp, signed provenance |
| Runtime | Non-root Docker image and no-network CLI smoke test | Full workload with read-only root, dropped capabilities, resource limits and staged corpus |
| Evaluation | MRR@10 and pooled Recall@100; PR #10 adds coverage reporting and query CSV validation (unmerged) | 50 approved queries, dual judgments, adjudication, frozen qrels, measured relevance |

## 4. Critical findings (status per v2)

### P0 — PubMed delete/update integrity is incomplete on `main` — deletion handling fixed on PR #12

On `main`, `src/spark/ingest.py` handles only `PubmedArticle`; a delete-only file raises `ValueError: No PubMedArticle records found`, and a mixed update leaves the deleted PMID searchable (independently reproduced). PR #12 implements `DeleteCitation` parsing, same-transaction removal from `docs`/`docs_fts`, a `deletion_ledger` tombstone, and reinstatement on re-import — reproduced green on the fix branch. **Still open regardless of PR #12:** no release-level ordered update coordinator, checkpointing, or atomic snapshot promotion (G-002); a delete applied from a stray file with no release manifest still has no corpus-level identity contract.

### P1 — Redirect validation — fixed on PR #12 with a documented residual

On `main`, `fetch.py` and `mcp_registry.py` validate `response.geturl()` after `urlopen` has already followed redirects; reproduction shows the untrusted hop receives a request before rejection, and the E-utilities `api_key` is not forwarded across the redirect. PR #12 introduces `src/spark/http_safe.py`: origin validation before any connection, every redirect hop validated before following, user-info URLs rejected, and non-public DNS resolution failing closed; regression tests prove the untrusted target receives zero requests from SPARK code. **Residual (documented, open):** the resolved IP is not pinned to the socket, so a theoretical DNS-rebinding TOCTOU window remains between validation and connection; close it in Stage 7 with a pinned-connection client or enforced egress policy.

### P1 — Empty-but-parsed imports — fixed on PR #12

Reproduced on `main`: a file with two records whose title and abstract are both empty returned a normal result with `imported: 0`. PR #12 fails closed with `all N parsed records ... lacked title and abstract`, keeps partial imports working, and adds a `deleted` counter to the result contract.

### P1 — Retrieval channels are adapters, not a complete hybrid system

Unchanged. The CLI search path is lexical FTS5 only; semantic, FAISS and Cross-Encoder remain separately callable functions; RRF is a helper without channel orchestration. Required after E0 freeze (G-007).

### P1 — E0 is still not frozen

Unchanged. Templates are empty on `main`; PR #10 adds validator/coverage tooling but no queries, judgments, adjudication or freeze manifest (G-008/G-009).

### P1 — MeSH coverage and version lifecycle are incomplete

Unchanged on `main`; PR #12 only hardens the query-expansion safety fallback (unmatched terms now flow through the quoted FTS5 builder instead of leaking raw text into MATCH — reproduced crash on `main`, fixed on branch). Descriptor/qualifier/SCR lifecycle, release manifests and replacement strategy remain open (G-005/G-006).

### P1 — Evidence verification is narrower than scientific evidence

Improved on PR #12 (`field=abstract|title|any`, `is_deleted` from the ledger), but the boundary is unchanged and must stay explicit: a matching normalized quote plus an intact record hash is not scientific support, and there is no byte-level pointer into the source archive (G-011).

## 5. Architectural and operational observations (v2)

- SQLite FTS5 with the default `unicode61` tokenizer and built-in BM25 is a baseline, not a proven full-corpus winner; biomedical tokenization fixtures must precede any engine decision.
- No field-weight policy is exposed; `docs_fts` duplicates stored text (no `content='docs'`), and connections are opened without WAL/`busy_timeout` (G-016).
- FAISS index/sidecar writes are atomic per file on PR #12; a joint generation manifest remains future work (G-012 narrowed).
- Run Capsule detects tampered files but is not a signature (G-017); PR #12 additionally refuses manifest paths that escape the manifest folder by default, with explicit opt-in for trusted sibling layouts.
- Docker is a multi-stage Python 3.15-slim build with non-root runtime; CI verifies a no-network `--help` smoke only (G-018). `actions/checkout@v7` is unified on PR #12; SHA-pinning of actions is still open (G-020).
- The Python 3.15 story is precise: core CI passes on 3.15, but published faiss-cpu 1.16.1 wheels cover cp310–cp314 only, and the optional extras intentionally exclude 3.15 (G-028).
- No quantitative coverage report or retrieval benchmark result exists anywhere in the repo at v2.

## 6. Recommended direction

1. Review and merge PR #12 first — it closes the reproduced P0/P1 defect set with tests; nothing else should build on unmerged integrity fixes.
2. Review PR #10 and PR #11; PR #10's validator/manifest tooling feeds Stage 2.
3. Complete Stage 1 (ordered update coordinator, snapshot promotion, WAL/schema versioning) before any full-corpus run.
4. Freeze E0; then compare lexical engines under identical corpus/query/analyzer settings (Tantivy, Lucene) and evaluate MedCPT dual-encoder and Cross-Encoder as optional local channels. Keep FAISS Flat as the exact reference. Add MeSH qualifier/SCR lifecycle. Keep MCP discovery separate from acquisition and sandboxed execution.
5. Do not adopt any new dependency or engine based on documentation alone; every adoption is gated by the acceptance contract.

## 7. Audit coverage and limitations (v2)

Verified in v2: full local clone (56 tracked files inventoried); every `src/spark/` module, all 13 test files, `ci.yml`, `pyproject.toml`, `Dockerfile`, `compose.yaml`, `.python-version` and `docs/` read; full test suite executed locally on Python 3.12.16 (`Ran 76 tests — OK, skipped=2` on `main`; `Ran 97 tests — OK, skipped=2` plus clean `ruff` on the PR #12 branch); all fifteen v1 probe scenarios independently reproduced pre-fix and re-run post-fix, with the probe script and both run logs committed under `docs/audit_evidence/` so the claims are re-runnable from this branch; GitHub API verification of repository, PR, CI and legacy status state; external verification of package versions and release dates via the PyPI JSON API and official NLM/MCP/Lucene/GHSA pages.

**Still not verified (grade D, must stay explicit):** full PubMed26 artifact download and import; daily-update cycle with ordered replay on the full corpus; performance, memory and disk at release scale; release-scale MeSH import including SCR deltas; E0 population and freezing; adversarial DNS-rebinding exercise against a live resolver; MCP server execution. No benchmark, coverage or capacity number is inferred from test counts or code presence.

## 8. Release-readiness conclusion

**Current status: engineering prototype / retrieval core foundation. Not benchmark-validated; not full-corpus verified; not production-ready.**

The blockers are data-integrity release tooling beyond the PR #12 subset, frozen independent evaluation, end-to-end hybrid orchestration, MeSH lifecycle, complete network hardening, and full offline/resource measurements — not lack of more feature names or more dependencies.
