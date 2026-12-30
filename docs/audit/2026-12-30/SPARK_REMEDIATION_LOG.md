# SPARK — Remediation Log (`audit/full-engineering-review-2026-12-30`)

- **Base Commit:** `a503d59` (`main` — untouched)
- **Branch:** `audit/full-engineering-review-2026-12-30`
- **PRs #61, #62, and #63:** Left untouched and open for owner review.
- **Dependencies Added:** **None** (0 new packages added).

## 1. Summary of Changes Applied (`11 files modified, +97/−19` + 1 new test file)

| File | Defect ID | Change Summary | Overlaps PR #62? |
|---|---|---|---|
| `src/spark/ingest.py` | **D-05** | Increment `invalid` for **all** `kind == "reject"` events (fixes `"missing BookDocument"` omission from `rejected_invalid`). | No (new) |
| `src/spark/api_server.py` | **D-01, D-02, D-03** | UTF-8 encode args to `hmac.compare_digest` (D-01); guard empty `self.client_address` on `/health` (D-02); case-insensitive `localhost` check + strict FIFO cap at `4,096` in `_RateLimiter` (D-03). | D-01 only; D-02/D-03 new |
| `src/spark/mesh.py` | **D-06** | Add `_version_key()` natural numeric-tuple comparator so `"2026.10" > "2026.9"`. | No (new) |
| `src/spark/eval_harness.py` | **D-04** | Wrap `ET.parse` in `guard_xml_prolog(raw_stream)` (exact match with PR #62 to avoid conflict). | Yes (identical to PR #62) |
| `scripts/e0_common.py` | **D-04** | Wrap both `ET.parse` calls in `xml_guard.guard(...)`. | No (new) |
| `scripts/bench_tantivy.py` | **D-04 / D-13** | Wrap `ET.parse` in `xml_guard.guard(...)` and replace hardcoded `/home/z/my-project/...` `sys.path` with `Path(__file__).resolve()`. | No (new) |
| `scripts/bench_fts5.py` | **D-04 / D-13** | Wrap `ET.iterparse` in `xml_guard.guard(...)` and replace hardcoded `/home/z/my-project/...` `sys.path` with `Path(__file__).resolve()`. | No (new) |
| `scripts/build_e0_fulljudged_corpus.py` | **D-04** | Replace `ET.fromstring` with `ET.parse(xml_guard.guard(io.BytesIO(...)))`. | No (new) |
| `scripts/run_trec_cds_eval.py` | **D-04** | Replace `ET.fromstring` with `ET.parse(xml_guard.guard(io.BytesIO(...)))`. | No (new) |
| `src/spark/run_capsule.py` | **D-12** | Atomic temp-file + `fsync` + `os.replace` write (preserving existing file mode on overwrite, `0o600` for new files); `hmac.compare_digest` for manifest & entry SHA-256; `MAX_MANIFEST_ENTRIES = 100_000`. | No (new) |
| `src/spark/doctor.py` | **D-16** | Add explicit `_COUNTABLE_TABLES` allowlist in `_safe_count()`. | No (new) |
| `tests/test_audit_2026_12_30.py` | — | 7 focused regression tests covering D-01, D-02, D-03, D-04, D-05, D-06, D-12, D-16. | No (new) |

## 2. Verification Results **[LOCAL-VERIFIED]**
- **Baseline (`main @ a503d59`, Python 3.11.2):** 50 files, **583 tests**, 0 failures, 0 errors, 12 skipped (optional extras: `ir-measures`, `mcp`, `numpy`, `faiss`), `18.66 s`.
- **Post-remediation (`audit/full-engineering-review-2026-12-30`, Python 3.11.2):** 51 files, **590 tests**, **0 failures, 0 errors, 12 skipped**, `18.65 s`.
- **GitHub Actions CI (`247aa30` & `dfb98f4`):** **9/9 checks passing** — `test (3.12/3.13/3.14/3.15)`, `container` (Docker), `optional-mcp-sdk`, `optional-vector`, `secret-scan`, and `GitGuardian Security Checks` (0 annotations/warnings).
- **Optional-dependency CI coverage closed (`.github/workflows/ci.yml`):** `optional-vector` now also executes `test_segment_index.py` (covers the skipped `numpy` parity test using `faiss-cpu`'s `numpy` dependency), and a new `optional-eval` job installs `.[eval]` (`ir-measures==0.4.3`) and executes `test_eval_harness.py` (covers the skipped `TestIrMeasuresCrossCheck` test), so all 12 previously skipped optional tests run in CI.
- **Style check:** All modified `src/` files and new test file stay within `line-length <= 100` (`pyproject.toml` rule).
- **Not run locally (tool unavailable):** `pytest`, `ruff`, `mypy`, Docker, Python 3.12–3.15, optional ML/eval/MCP extra tests.

## 3. Intentionally Deferred Changes (Require Owner Decision / Larger Design)
- **PR #62 overlap:** `scripts/compare_segment_vs_reference.py`, `src/spark/retrieval.py`, `src/spark/evaluation.py` macro/micro split — left untouched to avoid merge conflicts with open PR #62 (`fa55fa2`).
- **D-07 (MeSH multi-word/hierarchy):** Requires retrieval design & evaluation ablation before altering default query semantics.
- **D-08 (`compare_runs` centered bootstrap):** Preserve frozen historical comparability until owner selects preferred default/flag.
- **D-10 (Hybrid CLI/API wiring):** Multi-module feature beyond surgical defect remediation; requires offline model staging & eval harness.
- **D-13 (Dockerfile pinning / `requires-python`):** Requires Docker verification runner.
- **D-14 (3 scripts `http_safe`):** Low runtime risk on offline path; deferred to dedicated hardening PR.
- **D-17 / D-18:** Legal license decision and independent human E0 sign-offs cannot be automated.

## 4. Follow-Up Engineering Upgrades Completed (D-07, D-08, D-10, D-13, D-14, D-15)

| File | Defect ID | Upgrade |
|---|---|---|
| `src/spark/mesh.py` | **D-07** | Added optional `match_phrases=True` (longest non-overlapping phrase expansion) and `include_descendants=True` (`tree_numbers_json` hierarchy, bounded by `max_terms`), keeping default exact-match behavior backward compatible. |
| `src/spark/hybrid.py`, `src/spark/cli.py` | **D-10** | Added offline-first `hybrid_search()` and `spark hybrid-search` CLI combining lexical (`SegmentIndex` or FTS5), optional MeSH phrase/descendant expansion, optional local FAISS/SentenceTransformers vector search, auditable `explain_fusion()` RRF, and optional local CrossEncoder reranking (zero new dependencies). |
| `src/spark/evaluation.py`, `src/spark/cli.py` | **D-08** | Added `centered=True` (null-centered two-sided paired bootstrap testing H0: delta == 0) and `verify_means=True` (summary vs `per_query` consistency check) plus CLI flags `--centered` and `--verify-means` (backward compatible defaults). |
| `src/spark/semantic.py`, `src/spark/rerank.py` | **D-15** | Require `path.is_dir()` (reject non-directory files) and emit `RuntimeWarning` when passages exceed `2,000` chars. |
| `scripts/build_e0_fulljudged_corpus.py`, `scripts/run_trec_cds_eval.py` | **D-14** | Switched raw `urllib.request.urlopen` fetches to `spark.http_safe.safe_open` with DNS-rebinding IP pinning. |
| `Dockerfile`, `tests/__init__.py` | **D-13** | Copy `LICENSE` and `THIRD_PARTY_NOTICES.md` into runtime image; add `tests/__init__.py` so `python3 -m unittest discover -s tests` works on Python 3.11. |
| `tests/test_remaining_upgrades.py` | — | Regression tests covering D-07, D-08, D-10, D-15 and CLI `hybrid-search`. |
