# SPARK Roadmap Progress — 2026-12-26

Execution record for the recommended roadmap in
`docs/SPARK_DEVELOPMENT_ROADMAP.md`. Every claim below is backed by
commits, test runs, or commands recorded in this session; nothing is
claimed beyond what was verified.

## Stage 0 — audit closure (executed locally)

- Merged into `main`: `fix/spark-audit-verified-fixes` (PR #12 content —
  DeleteCitation tombstone handling, redirect validation via
  `src/spark/http_safe.py`, decompression cap, quality contracts) and
  `docs/spark-audit-v2-refresh` (audit v2 docs + probe artifacts).
- Constraint discovered: this environment holds **no GitHub credentials**
  (`git fetch` prompts for a username; the API answers 404). All merges
  are therefore **local**; remote push, PR merging and CI runs are
  pending credentials (see Security).

## Stage 1 — data integrity / G-002 (complete on local main)

- Ordered update coordinator, ingest journal, snapshot manager and the
  integrity gate merged (`1a7e132`; 1,858 insertions).
- Source identity completed per the official NLM baseline README
  (2026-01-30):
  - 2026 continuation numbering: baseline `pubmed26n0001`–`n1334`, first
    update `pubmed26n1335`; encoded in `UPDATE_START_SEQUENCES`
    (parameterized; legacy `in`-style accepted).
  - Official `.md5` sidecar verification: a mismatch rejects the file
    before staging; an absent sidecar only marks the official
    cross-check unavailable (SHA-256 identity still applies).
  - Coordinator aligned with the hardened ingest contract
    (`open_xml` decompression cap).
- Evidence: 143 tests passed / 2 skipped (optional extras), including
  16 new naming/md5 tests; `ruff check src tests` clean.

## Stage 2 — E0 evaluation foundation (complete on local main)

- `src/spark/eval_harness.py`: TREC qrels loader; CDS topics loader
  covering both published formats (2014/2015 attribute-number +
  description/summary, 2016/2017 child-number + disease/gene/demographic);
  runfile writer/reader; trec_eval-convention metrics — nDCG@k with
  linear gain and `log2` discount (cross-checked empirically against
  ir-measures 0.4.3), MRR@k, P@k, Recall@k; strict validation; freeze
  manifest with artifact hashes.
- Optional `eval` extra (`ir-measures==0.4.3`) added to `pyproject.toml`;
  CLI command `evaluate-trec` scores an existing runfile or runs
  `--db/--topics` retrieval, writing `runfile.trec`, `metrics.json` and
  `freeze_manifest.json`.
- 16 new tests: hand-computed metric fixtures, loader/runfile round-trips,
  CLI subprocess integration.
- Real-data validation (scripts kept outside the repo under
  `/home/z/my-project/scripts/`, artifacts in `/tmp`):
  - Real TREC CDS 2015 files load correctly: 30 topics, 37,807 judged
    pairs (grades 0/1/2 = 32,817/2,979/2,011).
  - 1,200 live-efetched PubMed records ingested through the coordinator
    (fresh run, promoted, 34 cross-topic revisions deduplicated).
  - Official-style `.md5` sidecars verified against real bytes.
  - Lexical search and runfile round-trip executed on real bytes.
- **Finding for Stage 3:** TREC CDS 2015 qrels docnos are corpus-internal
  identifiers, not live PMIDs (range 17,810–3,895,824; zero intersection
  with a live-PMID corpus; grade-2 records unrelated to their topics).
  Measuring on TREC CDS therefore requires the official snapshot plus a
  docid→PMID mapping — reinforcing Stage 3 as the measurement
  prerequisite. No relevance numbers were reported from the pilot (no
  misleading zeros).
- Superseded branch: `origin/feat/e0-coverage-and-baseline-manifest`
  (11 commits) predates the coordinator line and conflicts with the
  hardened `http_safe.py`; left unmerged deliberately per the roadmap
  sequencing rule.

## Blocked / next in sequence

- Remote push, PR creation/merge and CI verification — blocked on
  credentials.
- Stage 2 human steps remain: 50 independent queries, dual assessor
  judgments, adjudication and freeze approval (per protocol; not
  automatable).
- Stages 3–8 follow the roadmap order after the above.

## Security

- No credentials were stored, printed or committed in this session.
- Before pushing from any environment that does hold the token: **rotate
  it first** (it may have been exposed in prior sessions' histories or
  logs), then follow `SECURITY.md`.
