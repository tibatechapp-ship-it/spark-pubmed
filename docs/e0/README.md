# E0 evaluation data

This directory contains **empty templates only**. No real query set, anchor PMID list, candidate pool, or relevance judgments have been populated.

## Handling rules

- Keep restricted anchor PMIDs, author identity, assessor identity, and system-to-rank mappings out of the query file shown to retrieval systems.
- Do not commit sensitive personal data or unpublished research information.
- Keep blinded assessor exports separate from the engine run metadata.
- Populate working copies outside Git until the team explicitly approves whether the completed benchmark data may be public.
- Before review, run `spark validate-e0 <populated-query.csv>`: it enforces the template header, target count, UTC authoring timestamps, restricted-anchor presence, topic-coverage bounds, and leakage checks (DOI, URL, or PMID-like strings inside `query_text`). Findings are advisory to reviewers, never a substitute for independent human review.
- Before freeze, compute SHA-256 hashes for every source file and record them in the freeze manifest.
- After freeze, never overwrite a frozen version. Create a new version and change log.

## Files

- `queries.template.csv`: one row per independently authored query.
- `judgments.template.csv`: one row per query/PMID judgment record.
- `freeze-manifest.template.json`: reproducibility and approval manifest.

A blank template is not evidence that E0 has been populated, judged, or frozen.
