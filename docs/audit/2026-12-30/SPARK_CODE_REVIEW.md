# SPARK — Code Review & Defect Register

- **Base Commit:** `a503d59` (`main`)
- **Audit Branch:** `audit/full-engineering-review-2026-12-30`
- **Verification Basis:** Direct source inspection + empirical reproduction on Python 3.11.2 **[LOCAL-VERIFIED]**

## 1. Confirmed Defects Register

| ID | Sev | Location | Finding | Status |
|---|---|---|---|---|
| **D-01** | P1 | `src/spark/api_server.py:176` | `hmac.compare_digest(supplied, auth_token)` crashes with `TypeError` (HTTP 500) on non-ASCII Bearer tokens. | **Fixed on audit branch** (UTF-8 encode); also fixed in open PR #62 |
| **D-02** | P2 | `src/spark/api_server.py:209` | `/health` accesses `self.client_address[0]` without checking truthiness (unlike line 163). | **Fixed on audit branch** |
| **D-03** | P2 | `src/spark/api_server.py:41,49-69` | `is_loopback_host('LOCALHOST')` returned `False` **[LOCAL-VERIFIED]**; `_RateLimiter` retained `4,200` entries (>4,096 cap) within a single 60 s window **[LOCAL-VERIFIED]**. | **Fixed on audit branch** (case-insensitive check + FIFO cap at 4,096) |
| **D-04** | P1 | `src/spark/eval_harness.py:82`, `scripts/e0_common.py:33,104`, `scripts/bench_tantivy.py:66`, `scripts/bench_fts5.py:74`, `scripts/build_e0_fulljudged_corpus.py:79`, `scripts/run_trec_cds_eval.py:64` | Raw `ET.parse` / `ET.iterparse` / `ET.fromstring` bypassed `spark.xml_guard`. | **Fixed on audit branch** across all 6 files (`eval_harness.py` also in PR #62) |
| **D-05** | P1 | `src/spark/ingest.py:737-744` | Rejections with reason `"missing BookDocument"` (`ingest.py:197`) were inserted into `rejected_records` but omitted from `rejected_invalid` (reproduced: ledger=3 vs reported=1 **[LOCAL-VERIFIED]**). | **Fixed on audit branch** (counts all `kind == "reject"` events; regression test verifies all-invalid book file raises `ValueError`) |
| **D-06** | P1 | `src/spark/mesh.py:125-129` | Lexicographical comparison rejected `"2026.10"` as older than `"2026.9"` **[LOCAL-VERIFIED]**. | **Fixed on audit branch** (`_version_key` natural numeric-tuple comparator) |
| **D-07** | P1 | `src/spark/mesh.py:179-223` | `expand_mesh_query()` only matches exact full-query strings; `"heart failure mortality"` silently falls back to strict AND `"heart" "failure" "mortality"` **[LOCAL-VERIFIED]**. No qualifiers, SCRs, tree-number expansion (`tree_numbers_json` unused), or deprecated-term handling. | **Open** (design enhancement required) |
| **D-08** | P1 | `src/spark/evaluation.py:189-193` | `compare_runs()` uses uncentered bootstrap sign-crossing (`sum(m <= 0.0)`) rather than centered paired bootstrap/randomization; does not validate `per_query` mean consistency with top-level summary; binary gain only; reuses `mrr_cutoff` for `Precision@k`. | **Open** (preserve frozen eval comparability; PR #62 adds cutoff-parity and macro/micro recall split) |
| **D-09** | P1 | `scripts/compare_segment_vs_reference.py:129` | Hardcodes `limit=1000` on `main`. | **Open on `main`; fixed in open PR #62** |
| **D-10** | P1 | `src/spark/semantic.py`, `rerank.py`, `vector_index.py` | Standalone optional adapters not wired into `retrieval.py`, `cli.py`, or `api_server.py`. | **Open** (architectural gap) |
| **D-11** | P2 | `src/spark/retrieval.py` | `bool` accepted for `limit`/`year_from`/`year_to`; `LIKE` lacks `ESCAPE '\'`. | **Open on `main`; fixed in open PR #62** |
| **D-12** | P2 | `src/spark/run_capsule.py:56-60,106,130,162` | Direct non-atomic `write_bytes`; `!=` instead of `hmac.compare_digest`; no manifest entry cap; sibling `../` paths created by `create_capsule` fail default `verify_capsule()` as `path_escape` **[LOCAL-VERIFIED]**. | **Partially fixed** (atomic write, `hmac.compare_digest`, `MAX_MANIFEST_ENTRIES=100_000` fixed; relative `../` policy retained intentionally for safe default) |
| **D-13** | P2 | `Dockerfile`, `pyproject.toml`, `tests/` | Mutable `FROM python:${PYTHON_VERSION}-slim` without digest pin; `LICENSE`/`THIRD_PARTY_NOTICES.md` omitted from image; optional ML extras not packaged for offline Docker; `tests/` lacks `__init__.py` (breaks `unittest discover -s tests` on Python 3.11); `requires-python = ">=3.12"` declared while 590 tests pass on Python 3.11.2. | **Open** |
| **D-14** | P2 | `scripts/prepare_trec_cds_pmc.py`, `build_e0_fulljudged_corpus.py`, `run_trec_cds_eval.py` | Raw `urllib.request` used instead of `spark.http_safe.safe_open` (no DNS-rebinding IP pinning). | **Open** |
| **D-15** | P2 | `src/spark/semantic.py`, `src/spark/rerank.py` | `path.exists()` accepts non-directory files; `rerank.py` caps at 200 candidates with no token-truncation warning for long PMC passages. | **Open** |
| **D-16** | P3 | `src/spark/doctor.py:42-46` | Dynamic SQL `SELECT COUNT(*) FROM {table}` (internal constants only — safe today). | **Fixed on audit branch** (explicit `_COUNTABLE_TABLES` allowlist) |
| **D-17** | P1 | `LICENSE`, `THIRD_PARTY_NOTICES.md` | Proprietary all-rights-reserved license conflicts with typical open-source norms; requires legal verification against NIH challenge rules. | **Open / Legal review required** |
| **D-18** | P1 | `docs/e0/` | Single-operator query authoring, dual assessor passes, and adjudication; zero signed human records in `docs/e0/signoff/`. | **Open / Human process required** |

## 2. Static Pattern Hygiene (`src/spark/*.py`, `scripts/*.py`)
- `exec` / `eval` / `pickle` / `yaml.load`: **0 hits**
- `subprocess(..., shell=True)`: **0 hits**
- `tarfile.extractall`: **0 hits**
- `TODO` / `FIXME` / `XXX` / `HACK`: **0 hits**
- `hashlib.md5`: **1 hit** (`provenance.py:111`, official PubMed sidecar checksum check only)

## 3. Stale Documentation Finding
`docs/SPARK_GAP_AND_RISK_REGISTER.md` still marks **G-034** and **G-037** as `OPEN`, even though both are implemented and verified on `main @ a503d59`. It should be reconciled in a documentation-only follow-up PR.
