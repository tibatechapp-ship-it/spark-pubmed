# SPARK roadmap and evidence gates

This roadmap defines sequencing, not dates. A stage advances only when its acceptance evidence is available.

## Foundation
- [x] Establish project scope and repository contribution rules.
- [x] Add a minimal Python package and CI scaffold.
- [ ] Review the foundation pull request.
- [ ] Select and document a project license after ownership is confirmed.

## E0 — independent evaluation protocol
- [ ] Define the target retrieval task and query format.
- [ ] Prepare a question set without copying document titles or identifiers into the questions.
- [ ] Obtain relevance judgments independently of the retrieval implementation.
- [ ] Freeze the question set, judgments, corpus identity, and metric definitions before tuning.
- [ ] Specify handling of unjudged questions and denominator coverage.

## E1 — reproducible PubMed baseline
- [ ] Record the exact NLM baseline artifact, retrieval date, size, and published checksum.
- [ ] Parse compressed XML explicitly and fail closed on malformed or unexpectedly empty input.
- [ ] Record record counts, skipped records, and parse diagnostics.
- [ ] Measure indexing time, peak memory, and index size.
- [ ] Run the frozen evaluation and report MRR@10, Recall@100, and query-level latency.

## E2 — retrieval engine decision
- [ ] Compare candidate engines on the same corpus and frozen evaluation.
- [ ] Include operational cost, reproducibility, dependency footprint, and failure behavior.
- [ ] Select an engine only after publishing measured results.

## Later research
- [ ] Controlled lexical improvements and failure analysis.
- [ ] MeSH-assisted retrieval, evaluated against the same protocol.
- [ ] Semantic retrieval and reranking, only where measured gains justify complexity.
- [ ] PMC full-text ingestion and evidence-conflict analysis as a later milestone.

## Non-goals until separately approved
- Clinical decision support.
- Treating passage matching as proof of scientific support.
- Unmeasured claims of full-PubMed scale or production readiness.
