# Changelog

All notable changes to SPARK are documented here. The format follows
Keep a Changelog; versioning follows SemVer.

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
