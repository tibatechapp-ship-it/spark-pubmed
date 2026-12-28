# Independent Sign-off — E0 Evaluation Set Freeze

> Template. Copy to `docs/e0/signoff/signoff-<assessor>-<date>.md`, fill every
> field, then reference the record from the manifest `signoff` block. A record
> with any unfilled field is invalid and `scripts/manifest_audit.py` will
> report it.

## Signer identity

- **Name:**
- **Role / affiliation:**
- **Date (UTC):**
- **Sign-off record SHA-256 (of this file, after completion):**

## Independence declaration

By signing below I declare, to the best of my knowledge:

- [ ] I did **not** author any query in the frozen evaluation set.
- [ ] I did **not** produce or influence any reference judgment in
      `docs/e0/judgments.csv`.
- [ ] I did **not** participate in developing, tuning or selecting SPARK or
      any other system under evaluation.
- [ ] I have **disclosed all prior exposure** to the queries, judgments or
      corpus below; undisclosed exposure discovered later voids this freeze.

**Prior exposure disclosure:**

## Scope reviewed (fill all hashes)

| Artifact | SHA-256 |
| --- | --- |
| `docs/E0_EVALUATION_PROTOCOL.md` (protocol text) | |
| `docs/e0/queries.csv` | |
| `docs/e0/judgments.csv` | |
| `docs/e0/candidate_pool.csv` | |
| `docs/e0/freeze-manifest.json` | |
| Corpus identity block (release, size, checksums, ingestion commit) | reviewed as recorded in the manifest |

## Findings

1. **Query set adequacy** — are the eligibility criteria documented and are the
   frozen queries consistent with them? Note any query that must be replaced
   **before** measurement, not after.
2. **Judgment process** — were the two initial assessments genuinely
   independent, and were the 12 recorded adjudications resolved per the
   documented rules?
3. **Corpus identity** — are the size, checksums and ingestion commit fields
   complete and plausible? (Missing fields must be resolved before sign-off.)
4. **Protocol limits** — does the protocol's scope limitation (E0 measures
   record *discovery*; it does not validate scientific claims) appear in the
   frozen text?

## Verdict

One of: **approve** / **reject** (with required changes listed) / **hold**
(conditions listed).

- **Verdict:**
- **Required changes or conditions (if any):**
- **Signature:**
