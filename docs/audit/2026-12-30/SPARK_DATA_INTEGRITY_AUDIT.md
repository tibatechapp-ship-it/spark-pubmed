# SPARK — Data Integrity & Provenance Audit

- **Base Commit:** `a503d59` (`main`)
- **Audit Branch:** `audit/full-engineering-review-2026-12-30`

## 1. Reconciliation of Prior G-Items Against Live Code

| ID | Register Status (Stale) | Live Code Status (`a503d59` + Audit Branch) | Evidence |
|---|---|---|---|
| **G-033** | P0 OPEN | **Fixed (edge case closed on audit branch)** | Rejection ledger records every rejected event; D-05 fix ensures `"missing BookDocument"` also increments `rejected_invalid` (`ingest.py:737-744`) **[LOCAL-VERIFIED]**. |
| **G-034** | P1 OPEN | **Fixed on `main`** | `ingest.py:810-821` hashes the exact consumed stream, drains EOF/gzip CRC, and checks `os.fstat`/`stat` identity. |
| **G-036** | P1 UNVERIFIED | **Mostly fixed / Partially verified** | `snapshot_manager.py:182` acquires bounded lock & validates rollback target. Full SIGKILL matrix passes locally with `PYTHONPATH` set **[LOCAL-VERIFIED]**, though multi-volume/power-loss testing remains unverified. |
| **G-037** | P1 OPEN | **Fixed on `main`** | `integrity.py:117-158` checks `docs==fts`, orphans, unindexed reverse alignment, and duplicate FTS PMIDs. |
| **G-040** | P1 PARTIAL | **Blocked** | `manifest_audit.py` exits `1` (55 checks, 6 fail-closed gaps: `corpus.size_bytes`, `corpus.published_checksum.value`, `corpus.local_checksum.value`, `corpus.ingestion_commit`, `manifest.signoff`, `manifest.gate`) **[LOCAL-VERIFIED]**. |
| **G-043** | P1 UNVERIFIED | **Blocked** | Full 1,334-file PubMed baseline import has not been executed. |

## 2. Live Empirical Integrity Probes **[LOCAL-VERIFIED]**

On a 2,000-document synthetic PubMed XML gzip corpus (`1,307,684 B` raw / `30,563 B` gzipped) containing 1 empty record, 1 invalid PMID, 1 `PubmedBookArticle` missing `BookDocument`, and 1 duplicate PMID:
- **Pre-fix D-05 reproduction:** `rejected_records` stored 3 rows (`empty title and abstract`, `missing BookDocument`, `missing or invalid PMID`), whereas `ingest_file()` reported `rejected_invalid: 1`.
- **Post-fix D-05 verification:** Mixed file (`1 valid + 1 bad PMID + 1 missing BookDocument`) returned `imported: 1, rejected_invalid: 2`, matching `rejected_records` row count `2`. A file containing only a malformed `PubmedBookArticle` now raises `ValueError` (fail-closed) **[LOCAL-VERIFIED]**.
- **Cross-file `DeleteCitation` & Reinstate block:**
  - `delete_file_1`: `deleted: 1`
  - `reinstate_file_2`: `parsed: 1, imported: 0, skipped_deleted: 1`
  - Final state: `docs count = 0`, `deletion_ledger count = 1` **[LOCAL-VERIFIED]**.
- **Evidence verification (`provenance.verify_evidence`):**
  - Exact quote (`offset 0..32`): `quote_found: True`, `record_integrity_valid: True`, matching stored & computed SHA-256 `9f159baf2bc9274af392413c705a083ed26a928a505d4acf022515e8143ba0e1`.
  - Single-character tampered quote: `quote_found: False`, `match_field: None`, `start_offset: None`, `end_offset: None` **[LOCAL-VERIFIED]**.
- **Run Capsule (`run_capsule.py`):**
  - Atomic temp-file + `fsync` + `os.replace` leaves zero `.capsule-*.tmp` files **[LOCAL-VERIFIED]**.
  - Tampered input file fails `verify_capsule()` (`valid: False`) **[LOCAL-VERIFIED]**.
  - Sibling `../input.txt` fails default `verify_capsule()` with `status: path_escape` (intended containment) and passes with `allow_outside_paths=True` **[LOCAL-VERIFIED]**.

## 3. Known Data Anomalies in Frozen TREC CDS 2015 PMC Snapshot **[PRIOR-ARTIFACT]**
From `docs/e0/results/trec-cds-2015-pmc-full/README.md` (run `52427678905`, 733,328 NXML members, 24.52 GB DB):
- **1 malformed NXML** (`pmc-text-01/09/2771650.nxml`) indexed empty.
- **137 embedded-PMCID mismatches** recorded in `prepare.json`.
- **18 documents** with no searchable text.
- **0 documents** outside the official `pmcid.list.txt`.
- WAL checkpointed to `0 bytes`; SQLite `quick_check` and `integrity-check` passed.
