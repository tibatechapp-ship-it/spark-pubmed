# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Executed evidence

**INT-01 — repeated import**: identical file imported twice → `parsed=10, imported=10, rejected_invalid=0, deleted=0` on both runs; no silent loss, accounting returned.

**INT-02 — truncated gzip**: 200-byte prefix of a valid `.gz` → rejected with an exception; no partial database commit.

**INT-03 — coordinator ordering** (`update_starts={"26": 2}`):
- baseline `pubmed26n0001.xml.gz` → generation `000001`, mode `fresh`, promoted, 5 docs.
- update `pubmed26n0002.xml.gz` deleting PMID 3 and adding PMID 6 → applied.
- out-of-order re-application of the older baseline → resolved by the planner (skip/supersede), never silently re-applied.
- reinstatement of a tombstoned PMID **refused by default**, **accepted only** with `allow_reinstate=True`.
- validation gate checks all green: `sqlite_integrity`, `journal_clean`, `index_alignment`
  (docs=5, fts_rows=5, orphan_fts_rows=0, unindexed_docs=0, duplicate_fts_pmids=0),
  `fts_content_alignment`, `deletion_exclusivity`, `fts_structure`, `expected_docs`, `record_hash_sample`.

**Offline container import** (200 docs): `upserted=200, new=200, revised=0, deleted=0, skipped_empty=0, rejected=0, rejected_invalid=0`, `validation.ok=true`.

**Filename contract**: a non-canonical name (`in.xml`) is refused with an auditable message
(`unrecognized PubMed file name`), i.e. rejections are accounted, not discarded (G-033 behaviour observed).

## Still open
- G-034/G-036/G-037/G-043 were **not** re-verified end-to-end at full-corpus scale in this session; crash-injection (`SIGKILL` mid-promotion) and full baseline import remain **Incomplete**.
- PMC/JATS integrity: **Not applicable yet** — no PMC pipeline exists (F-01).
