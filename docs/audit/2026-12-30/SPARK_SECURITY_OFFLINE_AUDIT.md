# SPARK — Security, Offline & Supply-Chain Audit

- **Base Commit:** `a503d59` (`main`)
- **Audit Branch:** `audit/full-engineering-review-2026-12-30`

## 1. Security Controls Verified Present
- **XML DTD / Entity Defense (`src/spark/xml_guard.py`):** Streaming prolog guard rejects DTD/entity declarations (`EntityDeclarationError`). After audit branch fixes, **all** XML parsing paths in `src/spark/` and `scripts/` use `xml_guard`.
- **Network Safety (`src/spark/http_safe.py`):** Pinning HTTP client prevents SSRF/DNS rebinding on core fetch paths.
- **No Dangerous Execution Primitives:** Zero hits for `eval`, `exec`, `pickle`, `yaml.load`, `shell=True`, `tarfile.extractall` across `src/spark/` and `scripts/` **[LOCAL-VERIFIED]**.
- **API Loopback & Auth Defaults (`src/spark/api_server.py`):** Loopback-bound by default, `X-Content-Type-Options: nosniff`, `Cache-Control: no-store`, concurrency slot cap, rate limiter, bearer token support.
- **Run Capsule Containment (`src/spark/run_capsule.py`):** Default `verify_capsule()` blocks `path_escape` outside the manifest folder **[LOCAL-VERIFIED]**.
- **Offline ML Discipline (`semantic.py`, `rerank.py`):** Both pass `local_files_only=True, trust_remote_code=False` and cap cached models at `MAX_CACHED_MODELS = 2`.

## 2. Remediated Security Defects (This Branch)
| ID | Fix | Verification |
|---|---|---|
| **D-01** | UTF-8 byte encoding before `hmac.compare_digest` in `api_server.py:176` | End-to-end HTTP test with `Bearer \u00e9token` returns `401` (not `500`) **[LOCAL-VERIFIED]** |
| **D-02** | Guard empty `client_address` on `/health` in `api_server.py:209` | Code review + `/health` 200 test **[LOCAL-VERIFIED]** |
| **D-03** | Case-insensitive `localhost` check + strict FIFO cap at `4,096` entries in `_RateLimiter` | Regression test verifies `4,500` unique IPs stay `<= 4,096` **[LOCAL-VERIFIED]** |
| **D-04** | Wrapped 6 remaining XML parsers (`eval_harness.py`, `e0_common.py`, `bench_tantivy.py`, `bench_fts5.py`, `build_e0_fulljudged_corpus.py`, `run_trec_cds_eval.py`) in `xml_guard.guard(...)` | DTD entity tests raise `EntityDeclarationError` **[LOCAL-VERIFIED]** |
| **D-12** | Atomic temp-file + `fsync` + `os.replace`, `hmac.compare_digest` for manifest & entry SHA-256, `MAX_MANIFEST_ENTRIES = 100_000` | Capsule atomic-write & tamper regression test **[LOCAL-VERIFIED]** |
| **D-16** | `_COUNTABLE_TABLES` allowlist in `doctor._safe_count` | Regression test blocks arbitrary & injection-like table names **[LOCAL-VERIFIED]** |

## 3. Open Security & Offline Risks
1. **DNS-Rebinding in 3 Scripts (D-14):** `scripts/prepare_trec_cds_pmc.py`, `scripts/build_e0_fulljudged_corpus.py`, and `scripts/run_trec_cds_eval.py` use raw `urllib.request` rather than `spark.http_safe.safe_open`.
2. **Container Supply Chain (D-13):** `Dockerfile` uses mutable tag `FROM python:${PYTHON_VERSION}-slim` without SHA-256 digest pinning, omits `LICENSE`/`THIRD_PARTY_NOTICES.md`, and does not package optional ML dependencies or offline model weights for air-gapped Docker evaluation.
3. **Model Path Checks (D-15):** `semantic.py` and `rerank.py` check `path.exists()` rather than verifying a local directory with expected config files; no passage token-truncation warning exists for long PMC texts.
4. **Offline Docker Verification:** Docker is **unavailable** in the local audit container **[BLOCKED/UNVERIFIED]**; offline container execution must be verified on a Docker-enabled runner before NIH submission.
