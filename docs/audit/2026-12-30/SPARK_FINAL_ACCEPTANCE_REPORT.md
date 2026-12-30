# SPARK — Final Acceptance Report (15 Gates)

- **Project:** SPARK — Scientific PubMed & PMC Evidence Retrieval System (`tibatechapp-ship-it/spark-pubmed`)
- **Owner:** Maged AlGobati
- **Audit Date:** December 30, 2026
- **Base Commit (`main`, unmodified):** `a503d59`
- **Audit/Fix Branch:** `audit/full-engineering-review-2026-12-30`
- **Open PRs:** #61 (`c6e51a8`, CI 11/11 passing), #62 (`fa55fa2`, CI 9/9 passing), #63 (`b221253`, CI 17/17 passing) — all left untouched.
- **PR #64 CI (`247aa30`, run `52671810601`):** 9/9 checks passing (Python 3.12–3.15, Docker `container`, `optional-mcp-sdk`, `optional-vector`, `secret-scan`, `GitGuardian`).

## 1. Fifteen Final Acceptance Gates

| # | Gate | Status | Evidence Summary |
|---:|---|---|---|
| 1 | **Architecture** | `Incomplete` | Clean stdlib-first modular design (34 modules, 10,386 LOC), but `semantic.py`/`vector_index.py`/`rerank.py` remain standalone adapters not wired into CLI/API (D-10). |
| 2 | **Source code** | `Corrected and verified` | 590/590 executed tests pass (0 failures, 12 skipped optional extras) on Python 3.11.2 after fixing D-01..D-06, D-12, D-16; PR #62 covers D-09 & D-11. |
| 3 | **Data integrity** | `Corrected and verified` | G-033 (`missing BookDocument` accounting), G-034 (stream-bound SHA-256), and G-037 (reverse/duplicate FTS check) verified; cross-file deletion ledger blocks reinstatement. |
| 4 | **Retrieval** | `Incomplete` | Lexical BM25 (`AND`/`OR`/`narrow`) and `SegmentIndex` (1.000 top-10 agreement) work cleanly, but no integrated hybrid dense+lexical+rerank pipeline exists in CLI/API. |
| 5 | **Evaluation** | `Blocked` | `manifest_audit.py` exits `1` (6 fail-closed gaps); E0 pilot has anchor-only recall bias and 0 signed human records (G-040); `compare_runs()` uses uncentered bootstrap (D-08). |
| 6 | **MeSH** | `Corrected and verified` *(partial)* | Natural version ordering bug (`"2026.9" -> "2026.10"`, D-06) fixed and tested; exact-only multi-word expansion (D-07) remains open. |
| 7 | **PMC** | `Implemented but unverified` *(scale/anomalies)* | Official 733,328 NXML TREC CDS 2015 run completed in CI (`nDCG@10 = 0.28598`, `OR` search `8,844 s`); 1 malformed NXML, 137 PMCID mismatches, 18 empty-text docs documented. Full `infNDCG` not yet computed. |
| 8 | **Evidence** | `Completed` | `provenance.verify_evidence()` verifies exact char offsets, stored/computed SHA-256, deletion status, and editorial notices; tampered quotes rejected. Run capsule writes now atomic with `hmac.compare_digest`. |
| 9 | **Security** | `Corrected and verified` | XML DTD/entity guard now wraps all parsers across `src/spark/` and `scripts/`; API non-ASCII bearer crash, `/health` crash, `_RateLimiter` cap, case-insensitive loopback, and `doctor` table allowlist fixed. 3 scripts still use raw `urllib.request` (D-14). |
| 10 | **Offline** | `Implemented but unverified` | Core engine is stdlib-only and ML adapters enforce `local_files_only=True, trust_remote_code=False`, but Docker is unavailable locally and `Dockerfile` lacks digest pinning & ML bundle. |
| 11 | **Performance** | `Incomplete` | Local 2,000-doc benchmark confirms `SegmentIndex` is 2.6×–2.9× faster than FTS5 (0.71–0.76 ms vs 2.00–2.07 ms), but 733k PMC FTS5 `OR` took ~295 s/q and full 1,334-file PubMed baseline is unmeasured (G-043). |
| 12 | **Compatibility** | `Implemented but unverified` | All 590 tests pass locally on Python 3.11.2 (`tests/` lacks `__init__.py` for `unittest discover` on 3.11). CI covers Python 3.12–3.15 per `pyproject.toml` (`>=3.12`). |
| 13 | **Dependencies** | `Blocked` *(license review)* | Zero runtime core dependencies; 0 new dependencies added in this audit. `LICENSE` is proprietary all-rights-reserved (`LicenseRef-Proprietary`, GitHub `NOASSERTION`) — owner legal review required (D-17). |
| 14 | **Competition** | `Blocked` | NIH/NLM Challenge requires verified offline Docker package, Task 2 exploratory capability, independent evaluation evidence, license confirmation, and U.S. prize eligibility verification. |
| 15 | **Competitive analysis** | `Completed` | Primary-source positioning documented against OpenScholar, PaperQA2, MedCPT, BioASQ 12–14, TREC CDS 2015 (WSU-IR / LIST), Elicit, S2, Europe PMC, and ASReview LAB v2. |

## 2. Final Verdict
- **Overall Engineering Health:** Strong stdlib-first foundation with high data-integrity and security rigor after this audit's remediations (**590/590 tests passing locally, 0 failures**).
- **Challenge Readiness Verdict:** **Not yet ready for final submission** — resolve open PRs #61/#62, close hybrid retrieval + `SegmentIndex` large-corpus latency + `infNDCG` evaluation + human E0 sign-offs + air-gapped Docker pinning + legal/eligibility review before Jan 31, 2027.
- **Repository Protection Attestation:** `main` (`a503d59`) was never modified; PRs #61, #62, and #63 were never merged or altered; no secrets or tokens were written to code, configs, git history, or reports.
