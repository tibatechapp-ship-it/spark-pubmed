# SPARK roadmap and evidence gates

This roadmap defines sequencing, not dates. A stage advances only when its acceptance evidence is available.

## Foundation
- [x] Establish project scope and repository contribution rules.
- [x] Add a minimal Python package and CI scaffold.
- [ ] Review the foundation pull request.
- [ ] Select and document a project license after ownership is confirmed.

## E0 — independent evaluation protocol
- [x] Define the target record-retrieval task and query format in `docs/E0_EVALUATION_PROTOCOL.md`.
- [x] Specify independent query authoring, blinding, eligibility, and leakage controls.
- [x] Specify dual relevance judgments, adjudication, and the R/N/U label scale.
- [x] Specify candidate pooling, judgment coverage, and pooled Recall@100 interpretation.
- [x] Define MRR@10, pooled Recall@100, denominator rules, and supporting operational metrics.
- [x] Add query, judgment, and freeze-manifest templates under `docs/e0/`.
- [ ] Populate and approve 50 eligible independent queries.
- [ ] Build the blinded candidate pool and complete two independent judgments plus adjudication.
- [ ] Identify the exact PubMed corpus release and record artifact checksums.
- [ ] Validate metric implementation and denominator/coverage tests.
- [ ] Freeze the query set, criteria, pool, judgments, corpus identity, and hashes before retrieval tuning.

**Current E0 status:** protocol drafted; evaluation data are empty templates; no benchmark set is frozen.

## E1 — reproducible PubMed baseline
- [ ] Record the exact NLM baseline artifact, retrieval date, size, and published checksum.
- [ ] Parse compressed XML explicitly and fail closed on malformed or unexpectedly empty input.
- [ ] Record record counts, skipped records, and parse diagnostics.
- [ ] Measure indexing time, peak memory, and index size.
- [ ] Run the frozen evaluation and report MRR@10, pooled Recall@100, and query-level latency.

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
