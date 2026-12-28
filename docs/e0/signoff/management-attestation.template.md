# Management Attestation — E0 Evaluation Readiness

> Template. Copy to `docs/e0/signoff/management-attestation-<date>.md`, fill
> every field, then reference the record from the manifest `signoff` block.
> The signer must not be an author or assessor of the evaluation set.

## Attesting party

- **Name:**
- **Capacity** (project owner / delegate with authority over scope and resources):
- **Date (UTC):**

## Decisions attested (all are owner decisions; none may be delegated to the operator)

| Decision | Attested value |
| --- | --- |
| Specialty / scope of the assessment | |
| Corpus time window and release | |
| MeSH branches accepted / excluded (tree numbers) | |
| Relevance scale (binary 0/1 or graded 0–3) | |
| Pooling depth (candidate engineering value: 100) | |
| Practical-significance margin Δ or non-inferiority δ | |
| Arabic-retrieval track in scope for E0 (yes / deferred to a separate set) | |
| Assessors: count, qualifications, agreement threshold | |
| Custodian of the restricted binding map (name — must be neither assessor nor developer) | |

## Resources attested

- [ ] Assessors named above are confirmed available with allocated time.
- [ ] Adjudication capacity budgeted for the estimated dispute rate
      (`A × Σ|pool(q)|` judgments plus the agreed dispute share).
- [ ] The closed-test executor is isolated and their track is protected.
- [ ] Access credentials used during audits are revoked or scheduled for
      immediate revocation.

## Verification artifacts

| Artifact | Value |
| --- | --- |
| `docs/e0/freeze-manifest.json` SHA-256 at attestation time | |
| Independent sign-off records referenced (files and SHAs) | |
| `scripts/manifest_audit.py` exit code at attestation time | must be 0 |

## Attestation statement

I attest that the decisions above were taken knowingly by the project owner,
that the resources listed are committed, and that I have reviewed the
independent sign-off records referenced above. I understand that E0 measures
PubMed record **discovery** quality only and does not validate scientific
claims, clinical correctness or citation faithfulness, and that no
full-corpus performance or scientific-validity claim may be made on the basis
of E0.

- **Attestation verdict** (attested / rejected with reasons):
- **Signature:**
