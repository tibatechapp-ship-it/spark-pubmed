# E0 Independent Sign-off and Management Attestation

This directory implements the sign-off layer required before the frozen
`e0-v1` evaluation set can be used for any measurement. The manifest status
`frozen_pending_independent_signoff` is meaningful only once the records in
this directory exist, are referenced from the manifest's `signoff` block, and
`scripts/manifest_audit.py` exits 0.

Nothing here is signed yet. The templates below are the only accepted record
formats; fill them in, commit them, then update the manifest.

## 1. Who may sign

| Record | Eligible signer | Explicitly ineligible |
| --- | --- | --- |
| Independent sign-off | An assessor who authored no query, wrote no judgment, and took no part in SPARK development or in any evaluated system's tuning | The operator/agent that executed the ingestion, pilot evaluation or adjudication rounds; any developer on the project |
| Management attestation | The project owner (or a delegate with formal authority over scope and resources) | Anyone who also signs an independent sign-off record for the same freeze |

A signer must disclose any prior exposure to the queries, judgments or
corpus. Any undisclosed exposure discovered later voids the freeze retroactively.

## 2. Two-phase freeze (protocol section 9)

- **Phase 1 — before any run.** Queries, judgment rules, relevance scale,
  pooling depth, metrics, corpus identity (sizes, checksums, ingestion
  commit), system versions and settings, environment and seeds are frozen and
  recorded in the manifest with the approver, exact text version and SHA-256.
- **Phase 2 — after runs, before system identities are revealed.** Pooled
  results are pseudonymized with a fixed seed, adjudication and dispute
  resolution complete, final judgment files are hashed and closed. System
  identities are unsealed only after both independent sign-offs and the
  management attestation are recorded.

## 3. Gate checklist (all items must pass; no partial pass)

1. Protocol text frozen with version and SHA-256 recorded in the manifest.
2. README and protocol descriptions of E0 status are consistent.
3. Approved queries frozen with their SHA-256 and documented eligibility rules.
4. Adjudication rules, relevance scale and example guide frozen.
5. Pooling depth and the set of pooled systems frozen.
6. Final corpus identity complete: sizes, SHA-256 checksums, ingestion commit,
   byte-for-byte rebuild evidence.
7. System versions and settings (BM25 parameters, match modes) recorded.
8. Metric implementations verified against known test vectors.
9. Unjudged-record rule documented: unjudged never counts as non-relevant.
10. Pseudonymization active and tested; the restricted binding map is held by
    a named custodian outside the assessor path.
11. Owner decisions resolved: specialty, time window, MeSH branches,
    practical-significance margin.
12. Assessors named with qualifications and agreement threshold; calibration
    batch executed.
13. Closed-test executor isolated and their track protected.
14. Final owner approval recorded with hashes in the manifest.

## 4. Procedure

1. Run `python scripts/manifest_audit.py` and resolve every reported gap
   (`[MISS]` lines) except the sign-off gaps that the records below will fill.
2. Each independent assessor completes `independent-signoff.template.md` as
   `docs/e0/signoff/signoff-<assessor>-<date>.md`.
3. The project owner completes `management-attestation.template.md` as
   `docs/e0/signoff/management-attestation-<date>.md`.
4. Add the machine-readable records to `docs/e0/freeze-manifest.json`
   (see section 6 for the exact shape): the `signoff` block — every record
   linked by `record_file` + `record_sha256` with
   `independence_declared: true` — and the `gate` block indexing all 14
   checklist items with their evidence and verifier.
5. Re-run `python scripts/manifest_audit.py` — it must exit 0.
6. Only then may the status move past `frozen_pending_independent_signoff`.

The binding map (pseudonym → system, rank, score) is held exclusively by the
named evaluation custodian, is stored outside the assessor path, and is opened
only after adjudication files are closed.

## 5. Records

No sign-off or attestation has been recorded yet. This section is updated as
records land; the manifest's `signoff` block is the machine-readable index.

## 6. Machine-readable contract enforced by `scripts/manifest_audit.py`

The auditor verifies **integrity and completeness of recorded evidence**; it
cannot verify the truthfulness of that evidence, assessor qualifications, or
the byte-for-byte rebuild proof. Exit 0 therefore means: every mechanical
check passed and every gate item has recorded evidence — it is not, by
itself, proof that the E0 gate was passed. The human records referenced
below remain the authority.

Required manifest shape (all checked, fail closed):

```json
"signoff": {
  "independent_signoffs": [
    {
      "name": "Assessor A",
      "role": "independent assessor",
      "protocol_sha256": "<64 lowercase hex>",
      "verdict": "approve",
      "independence_declared": true,
      "record_file": "docs/e0/signoff/signoff-a-2026-12-28.md",
      "record_sha256": "<64 lowercase hex, recomputed against the file>"
    }
  ],
  "management_attestation": {
    "attested_by": "Project owner",
    "verdict": "attested",
    "record_file": "docs/e0/signoff/management-attestation-2026-12-28.md",
    "record_sha256": "<64 lowercase hex, recomputed against the file>"
  }
},
"gate": {
  "items": [
    { "id": 1, "evidence": "docs/...#anchor or command", "verified_by": "who" }
  ]
}
```

Enforced rules (each violation is a reported gap, exit 1):

- at least **two** independent sign-off records, distinct signers;
- verdicts: `approve` / `reject` / `hold` accepted as values, but only
  `approve` unblocks the freeze; attestation must be `attested`;
- `independence_declared` must be exactly `true`;
- `protocol_sha256`, `record_sha256` must be 64-character lowercase hex;
- every `record_file` must exist under the repository root (relative path,
  no `..`), hash-match `record_sha256`, and contain the accepted template
  sections ("Independence declaration" for sign-offs, "Attestation
  statement" for the attestation);
- `gate.items` must list every id `1..14` exactly once, each with non-empty
  `evidence` and `verified_by`;
- corpus identity is format-checked: `size_bytes` a positive integer;
  checksum values 32/64 lowercase hex digests (placeholders such as
  `"d41d..."` and the empty-input digest are rejected);
  `ingestion_commit` a git SHA (7-64 hex) that must exist in the repository
  history when the audit root is a git checkout;
- every `files[*].sha256` recomputed against the file on disk.

## CI integration

The `.github/workflows/ci.yml` `e0-audit` job runs
`python scripts/manifest_audit.py --json > e0-report.json` and publishes
`e0-report.json` plus a `$GITHUB_STEP_SUMMARY` (status, check count, gaps).
The `bench-smoke` job runs
`python -m spark benchmark --docs 60 --iterations 3 --limit 10 > bench.json`
and publishes `bench.json` with its `sha256sum` as artifact evidence.

**Current mode: report-only (non-blocking).** While
`status = "frozen_pending_independent_signoff"` the auditor legitimately exits
1 with the six expected corpus-identity / sign-off / gate gaps. CI records
the report and keeps the branch green; a non-zero exit is **not** treated as
a pass.

**Transition to blocking (explicit TODO in `ci.yml`):** after independent
E0 sign-off is recorded here (two distinct `approve` sign-off records with
`independence_declared: true`, the `attested` management attestation, all 14
`gate.items`, and populated corpus identity — `size_bytes`, published and
local checksums, `ingestion_commit`), and `scripts/manifest_audit.py --json`
returns `ok: true` / exit `0`, remove the report-mode exit capture in
`e0-audit` so a non-zero audit fails CI, and update this section to state
that E0 audit is blocking. Until then no E0-completion claim is valid.
