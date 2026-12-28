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
4. Add a `signoff` block to `docs/e0/freeze-manifest.json` linking every
   record (names, roles, protocol SHA-256, verdicts).
5. Re-run `python scripts/manifest_audit.py` — it must exit 0.
6. Only then may the status move past `frozen_pending_independent_signoff`.

The binding map (pseudonym → system, rank, score) is held exclusively by the
named evaluation custodian, is stored outside the assessor path, and is opened
only after adjudication files are closed.

## 5. Records

No sign-off or attestation has been recorded yet. This section is updated as
records land; the manifest's `signoff` block is the machine-readable index.
