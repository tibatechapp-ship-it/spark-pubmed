# Changelog

All notable changes to SPARK are documented here. The format follows
Keep a Changelog; versioning follows SemVer.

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
