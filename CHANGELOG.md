# Changelog

All notable changes to SPARK are documented here. The format follows
Keep a Changelog; versioning follows SemVer.

## Unreleased — 2026-12-30

### Added
- **Unified hybrid retrieval path (review priority 1).** `spark.hybrid.hybrid_search`
  is the single end-to-end entry point that always runs the lexical FTS5 channel,
  optionally runs the dense-vector channel through a corpus-identity-bound FAISS
  generation, fuses both rankings with weighted reciprocal-rank fusion
  (`spark.retrieval.explain_fusion`) and optionally reorders the fused top window
  with the bounded local cross-encoder. Every result carries its per-channel rank
  trace; vector generations are rejected unless their recorded `corpus_sha256`
  matches `spark.hybrid.lexical_corpus_identity` of the query database, so
  vectors built over different corpus bytes fail closed. The fusion window is
  bounded (`candidate_depth`, max 200 per channel), unresolved vector hits are
  dropped and counted instead of invented, and without `--vector-index` the CLI
  stays byte-identical to the lexical path. `scripts/build_vector_channel.py`
  builds the identity-bound vector generation from a locally staged encoder.
  No quality claim is attached: the wiring composes measured components, and any
  hybrid retrieval-quality statement still requires a measured evaluation on
  independent data.
- **Unified hybrid surface across the two wire-up branches.** The two parallel
  2026-12-30 implementations were reconciled into one audited module: the
  channel names are self-describing (`lexical_fts5`, `lexical_fts5_mesh`,
  `lexical_segment`, `dense_vector`) so the audit trail shows which engine ran;
  `hybrid_search` accepts all three dense-channel styles (protocol
  `vector_channel` + `embed_query`, an injected `vector_searcher` callable, or
  the `vector_index` + `embed_model` file pair) and both rerank surfaces
  (`reranker` callable or local `rerank_model`), failing closed on ambiguous
  combinations. The standalone `spark hybrid-search` CLI (MeSH phrase/tree
  expansion, segment-index channel) now runs through the same unified module
  as `spark search --vector-index`, and MeSH phrase/descendant expansion plus
  the segment channel are first-class channels of the unified path.
- **Independent audit probe and evidence workflow.** `scripts/audit_probe.py`
  (stdlib-only falsifiable checks with machine-readable evidence) and the
  `audit-evidence` workflow were folded in from the independent-audit branch
  after lint remediation; the workflow also runs on integration branches.
- **Hardening folded from the superseded comprehensive-review branch.** LIKE
  meta-filters escape SQL wildcards and reject boolean year/limit values;
  segment-index phrase candidates short-circuit on empty postings and
  intersect smallest-postings-first; `SegmentIndex.evaluate_all` exposes the
  full-range scan for parity harnesses; qrels/queries loaders release file
  handles via context managers; judgment-policy aggregate keys follow the
  actual cutoff (`ndcg@5` at `cutoff=5`).

## Unreleased — 2026-12-29

### Added
- **E0 trust/CI wiring (report-mode)** — `.github/workflows/ci.yml` now runs
  `e0-audit` (`scripts/manifest_audit.py --json`, `e0-report.json` artifact +
  step summary, non-blocking until independent sign-off) and `bench-smoke`
  (`python -m spark benchmark --docs 60 --iterations 3 --limit 10`,
  `bench.json` + SHA256 artifact). README/CHANGELOG carry the single
  `E0 status: pending independent sign-off` line and link the CI integration
  section in `docs/e0/signoff/README.md`. The blocking flip after sign-off is
  an explicit TODO in the workflow and that doc; no E0-completion claim.

### Fixed
- **Docs naming alignment for the corrected recall aggregates (review defect 3
  follow-up).** README and ADR-0004 now call the frozen E1/E4 Recall@100
  aggregate what it is — the unweighted per-query mean (`macro_recall`); the
  same value was previously reported under the key `pooled_recall`. Every
  quoted number is unchanged and the frozen artifacts are untouched; current
  code reports both `macro_recall` and a true `pooled_recall` with the pooled
  denominator.
- **TREC CDS 2015 PMC tools follow the organizers' real source.** The pinned
  "733,138" of the organizers' page does not match their own archives: a
  full download measured the four bundles at 733,328 members, exactly the
  valid-PMCID list. Both pins live in `scripts/trec_cds_pmc_contract.py`
  and the list content is sha-256-pinned.
  Archive members are keyed by their filename PMCID and an embedded PMCID
  mismatch is recorded instead of rejected (105 of 200,000 in `pmc-text-00`),
  so `--download` no longer refuses the official bundles. 17 members of that
  bundle have no title, abstract or body and used to abort the import; they
  are now indexed as empty documents and counted.
* The official `pmc-text-01` contains a member that is not well-formed XML
  (`2771650.nxml`), which made the verifier refuse the organizers' archive
  five minutes into a full download. Malformed members are now listed in the
  manifest and indexed with no text; entity declarations and unsafe paths
  are still refused. Bundles are fetched
  from `data.lhncbc.nlm.nih.gov` and redirects are limited to the two official
  hosts; the evaluator's topics file goes through the XML entity guard; PMCID
  gates accept ASCII digits only; importer/evaluator connections are closed
  deterministically with a WAL checkpoint before hand-off; metrics and freeze
  manifests record timing, peak RSS, storage and the full corpus identity.

## Unreleased — 2026-12-28

E0 audit completion round: the store-lock migration hardening, the sign-off
gate and the manifest identity auditor demanded by the 2026-12-28 E0 audit
report, plus the CI red-run root-cause determination.

### Added
- **Exclusive lock for `migrate_to_v3` (P1)** — the resolve-stage-replace
  sequence now runs under the snapshot store `ingest.lock` for store targets
  (the active generation is resolved *after* acquisition, so a concurrent
  promotion can never shift the target mid-flight) and under a sibling
  `.<name>.v3-migrate.lock` for standalone databases. Acquisition is bounded
  by `MIGRATION_LOCK_TIMEOUT_SECONDS` (60 s, tunable via `lock_timeout`);
  on timeout the database is left untouched and the error names the contended
  lock. `SnapshotStore.locked()` grew an optional bounded `timeout` with the
  same fail-fast contract. Concurrency tests pin the contract:
  `tests/test_schema_v3_locking.py`.
- **Freeze-manifest identity auditor** — `scripts/manifest_audit.py`, the
  read-only verification tool planned by audit report chapter 10. It fails
  closed on corpus identity gaps (sizes, checksums, ingestion commit), frozen
  file hash mismatches, and missing independent sign-off / management
  attestation records; tests in `tests/test_manifest_audit.py`.
- **Independent sign-off and management attestation gate** —
  `docs/e0/signoff/`: eligibility rules for signers, the two-phase freeze and
  14-point gate checklist, custody rules for the restricted binding map, and
  the two accepted record templates (`independent-signoff.template.md`,
  `management-attestation.template.md`).
- **CI red-run root-cause evidence** —
  `docs/audit_evidence/CI_BILLING_INCIDENT_2026-12-28.md`: every check on
  `main` failed *without starting* ("account payments have failed or spending
  limit needs to be increased"); locally the full gate suite is green
  (371 passed / 9 skipped, ruff clean after the fixes below, compileall OK).

### Fixed
- README/protocol E0 status contradiction: the capability table and the
  retrieval section now state the same, precise status — e0-v1 evaluation set
  frozen pending independent sign-off, protocol a draft, E0 not frozen for
  measurement.
- Two ruff import-order findings (`src/spark/cli.py`,
  `src/spark/update_coordinator.py`) that would have failed the lint gate on
  the first post-billing-fix CI run.

### Audit round — manifest auditor confinement & fail-closed gaps (2026-12-28)
Independent verification of the PR #42 auditor with live exploit probes found
five ways an attacker-controlled manifest could turn unverified content into
an audit PASS; all five are closed and each has a negative regression test:
- **Repository-path confinement** — `files[*].path` was resolved with plain
  `root / path`, so an absolute path or `../` traversal made the auditor hash
  an arbitrary file outside the repository and PASS on a matching hash.
  Referenced paths (frozen files and sign-off record files) are now confined:
  absolute paths, `..` components, backslashes, symlink components, and any
  resolution escaping the audit root are rejected
  (`_confine_repo_path` in `scripts/manifest_audit.py`).
- **Git-unreachable commits fail closed** — a well-formed `ingestion_commit`
  in an audit environment without a usable git repository/history silently
  passed. Uncertainty is now reported as a gap ("cannot be verified …
  uncertainty is reported, never accepted") instead of becoming success.
- **Frozen-file sizes verified** — `files[*].size_bytes` is now a required
  field cross-checked against the real on-disk size (the manifest and its
  template record the measured sizes; a change-log entry documents the schema
  extension).
- **Value-format discipline** — `release_date` must parse as an ISO 8601
  date, `retrieved_at_utc` as an ISO 8601 timestamp, `source_url` as an
  http(s) URL; boolean values are rejected where integers are required
  (`True == 1` no longer passes the query-count equality check).
- **Judgment-coverage arithmetic closes** — `judgment_coverage` must record
  the pool provenance, the four accounting counters, and exactly the R/N/U
  label counts with `R+N+U == pooled_records`,
  `adjudicated_disagreements <= records_with_two_initial_judgments`, and
  `queries_with_adjudicated_relevant_record <= eligible_query_count`.

### Review round — PR #42 technical review (2026-12-28)
- **Manifest auditor hardened (review point 1)** — placeholder checksum
  values (`"d41d..."`-style, non-hex, empty-input digests) are rejected;
  `size_bytes` must be a positive integer (bools/strings/zero/negative
  rejected); `ingestion_commit` must be a git SHA that actually exists in the
  repository history (`git cat-file -e`), not just a well-formed string;
  sign-off and attestation records must reference an on-disk `record_file`
  whose recomputed SHA-256 matches `record_sha256` and which contains the
  accepted template sections; at least two distinct signers are required,
  each with a whitelisted `verdict` (only `approve` unblocks),
  `independence_declared: true`, and a hex `protocol_sha256`; the manifest
  must carry a `gate` block indexing all 14 gate items with non-empty
  evidence and verifier. The auditor output now states explicitly what is
  mechanically verified and what is not: exit 0 is not, by itself, proof of
  gate passage.
- **Migration lock refuses to run unprotected (review point 2)** — `fcntl`
  moved to a module-level guarded import; on platforms without it
  `migrate_to_v3` raises a clear `RuntimeError` instead of silently racing
  (`SnapshotStore.locked()` keeps its documented degraded-warn mode for the
  coordinator, and its docstring now points destructive operations to the
  refusal contract). New test pins the refusal, staging cleanliness and v2
  integrity after refusal.
- **Gate evidence linkage (review point 3)** — the machine-readable
  `signoff`/`gate` manifest contract is documented in
  `docs/e0/signoff/README.md` section 6 with the exact enforced rules, and
  the auditor reports its scope honestly (mechanical vs human authority).
- **Negative tests (review point 4)** — 17 new auditor tests: placeholder
  and malformed checksums, invalid sizes, malformed commits, commits absent
  from history, missing/tampered/off-template sign-off records, missing
  independence declaration, non-approving verdicts, duplicate signers,
  incomplete or unknown-id gate items, tampered frozen files.
- **CI evidence made reproducible (review point 5)** — the billing evidence
  document now records the check-run IDs and the exact annotations-endpoint
  reproduction commands (the annotation does not appear in job logs; no step
  ever ran). CI re-run remains pending the account-billing fix.

## 0.1.0 — 2026-12-28

First packaged release of the reviewed `main @ 0674343` tree, including the
adopted safety/typing patch and the release-blocking defect fixes from the
comprehensive review (register: `CODE_DEFECT_REVIEW_2026-12-27.md`).
Suite state at release: 322 passed / 9 skipped / 23 subtests, ruff clean,
mypy clean over 25 source modules, fix probes green (5/5).

### Fixed
- **NEW-1 (P1)** — `spark ingest` (legacy path) now records every applied
  upsert and delete in `record_source_history` through the shared writer
  `spark.provenance.record_source_event`. Provenance no longer depends on
  which ingestion path produced the index; a cross-path parity test pins
  docs content, history rows and rejection rows to be identical.
- **NEW-2 (P2)** — `rejected_records.position` now means the 1-based
  position of the `PubmedArticle` element in the source file on BOTH paths
  (the legacy path previously stored a rejection counter).
- **NEW-3 (P2)** — the journal v2 dialect is locked: `ingest_files` carries
  `records_rejected`, and `tests/test_journal_dialect_lock.py` forces a
  version bump to 3 plus a migration before the PR #26 dialect can merge.
- **NEW-4 (P3)** — `verify-evidence` reports unreadable or wrong-schema
  databases as the documented `ValueError` contract instead of a raw
  `sqlite3.OperationalError`.
- **NEW-5 (P3)** — the suite tests the checked-out tree
  (`pythonpath = ["src"]`), adopted earlier with the safety/typing patch.
- **NEW-6 (P3)** — the heavy content-alignment gate can be bounded to a
  deterministic evenly-spaced sample (`spark update --gate-sample N` or
  `run_ingestion(content_sample_size=N)`); the default remains the full
  comparison, and sampled reports state their coverage honestly.
- **NEW-7 (P3)** — `source_history` validates the history schema before
  querying and raises the documented `RuntimeError` on deviating databases
  instead of a raw driver error.

### Added
- Shared provenance writer `spark.provenance.record_source_event` — the
  single source of truth for the `record_source_history` row shape.
- Content-gate sampling with explicit coverage reporting
  (`sampled=X of Y; unsampled rows not verified`).
- Release-fix evidence tests: `tests/test_release_fixes.py` (13 checks) and
  `tests/test_journal_dialect_lock.py`.
- Restored audit-v3 hardening layer (behavioral tests in
  `tests/test_hardening_redo.py`): the coordinator-default CLI ingest with
  `--legacy` opt-out and `resolve_database` store awareness (G-062, per
  ADR-0002); a WAL journal profile with sidecar-free promoted generations
  (G-049); Backup-API incremental staging with observable page progress
  (G-076); a bounded lock wait plus integrity-validated rollback target
  (G-065); a post-verification digest-drift TOCTOU guard (G-066); seeded,
  reproducible record-hash sampling (G-075); and `rejected_invalid`
  accounting on both ingestion paths (G-061 counters — the journal column
  half is superseded by the NEW-3 v2 dialect lock).
