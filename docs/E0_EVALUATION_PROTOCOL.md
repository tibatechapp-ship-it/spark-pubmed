# E0 — Independent Retrieval Evaluation Protocol

**Status:** protocol draft; not frozen for measurement  
**Version:** 0.1  
**Purpose:** define an evaluation set and judgment process before any retrieval engine is tuned or selected.

## 1. Evaluation question

E0 evaluates **PubMed record discovery**: given a research question expressed as a search query, can a system retrieve records that independent assessors judge relevant?

E0 does **not** evaluate:
- Whether a paper proves, supports, or refutes a generated answer.
- Clinical correctness, treatment recommendations, or evidence certainty.
- Full-text passage retrieval or PMC coverage.
- Answer generation, summaries, or citation faithfulness.

A retrieved record's provenance and identity are separate correctness dimensions from its relevance.

## 2. Evaluation-set design

### 2.1 Target size and unit

- Target: **50 independently authored queries** for the first E0 release.
- Unit of evaluation: one query with a stable `query_id`.
- Each query must be answerable by at least one identifiable PubMed record in the selected corpus snapshot.
- Queries must represent a documented range of biomedical topics, study designs, and query specificity. Record the sampling rationale; do not claim statistical representativeness unless a sampling frame supports it.

The 50-query target is a pilot evaluation set, not proof of broad PubMed performance.

### 2.2 Independent authoring and blinding

1. A query author receives the research information need, not the retrieval system's output.
2. The author writes the query in natural language without copying a paper title, PMID, DOI, abstract sentence, or system-generated search string.
3. The author records the information need, inclusion criteria, exclusion criteria, and at least one independently identified anchor PMID with the source by which it was found.
4. The query author must not tune wording after seeing system rankings.
5. Query authors and relevance assessors must not see which engine produced a result during judgment.
6. Keep anchor identifiers and assessor notes in the restricted judgment file, not in the query text supplied to retrieval.

If the same person must author and assess, disclose this limitation and keep the authoring record separate from engine output.

### 2.3 Query eligibility

A query is eligible only when:
- It expresses one coherent information need.
- Population/context, intervention/exposure, comparator (if material), and outcome/concept are sufficiently clear for consistent judgments.
- Inclusion and exclusion criteria can be applied to PubMed records.
- At least one anchor PMID is independently confirmed to exist in the corpus snapshot.
- It does not require full-text-only information for the first record-retrieval milestone.

Reject or revise ambiguous, compound, answer-leading, title-derived, or non-PubMed-answerable queries **before** the set is frozen. Log every exclusion and its reason.

## 3. Relevance judgments

### 3.1 Judgment scale

Use the following labels at the record level:

| Label | Meaning | Binary metric mapping |
|---|---|---:|
| `R` | Meets the query's predeclared inclusion criteria in a meaningful way | 1 |
| `N` | Does not meet the inclusion criteria, or violates an exclusion criterion | 0 |
| `U` | Cannot be determined from the available bibliographic record/abstract | excluded from binary judgment; report separately |

Do not infer full-text findings from a title or abstract. If the abstract is unavailable or insufficient, use `U` unless the record metadata itself establishes exclusion.

### 3.2 Independent review and adjudication

- Two assessors independently judge each pooled candidate record against the frozen criteria.
- Assessors see the query, criteria, and record metadata/abstract, but not the engine name, rank, or score.
- Disagreements (`R/N`, `R/U`, or `N/U`) go to a third adjudicator.
- Preserve both initial labels, adjudicated label, rationale, assessor IDs, and timestamps.
- Report raw agreement and Cohen's kappa for the two initial assessors when its assumptions are met. Do not hide class imbalance; include the label distribution.

No single model or retrieval engine may generate the ground-truth judgments.

## 4. Candidate pool and judgment coverage

Exhaustive relevance labeling of all PubMed records is not feasible. E0 therefore uses a **documented pooled evaluation**:

1. Include independently identified anchor PMIDs for each query.
2. Pool the top 100 unique records per query from every candidate engine/version being compared.
3. Deduplicate by PMID while retaining every contributing system, rank, and run ID.
4. Randomize candidate order and remove system identity/rank before assessor review.
5. Judge every pooled record using the scale in §3.
6. Record pool depth, unique candidate count, judged count, `U` count, and unjudged count per query.

### Important interpretation

`Pooled Recall@100` is recall over the **adjudicated relevant records in the documented pool**, not recall over every relevant record in all PubMed. It can increase when the pool expands. Always publish pool composition and judgment coverage beside the score.

Do not call this metric simply “total PubMed recall” or imply exhaustive ground truth.

## 5. Corpus identity and run reproducibility

Every evaluation run must identify:

- NLM/PubMed baseline release name and release date.
- Exact downloaded artifact filename, source URL, retrieval timestamp (UTC), byte size, and published checksum algorithm/value.
- Locally computed checksum and algorithm.
- Corpus extraction/import procedure version and code commit.
- Record counts: parsed, accepted, rejected, duplicate, and malformed.
- Index build configuration and index artifact checksum.
- Retrieval engine name/version, configuration, analyzer/tokenizer settings, and any ranking parameters.
- Runtime environment: OS, Python/JVM/native versions as applicable, CPU, RAM, storage, and network-isolation status.
- Evaluation protocol version, query-set checksum, judgment-file checksum, and run timestamp.

If any of these are unknown, mark the run as non-reproducible or partially specified; do not silently fill the gap.

## 6. Metrics and denominator rules

### 6.1 Primary metrics

**MRR@10**
- For each query, reciprocal rank is (1/r) for the rank (r) of the first adjudicated `R` record in the top 10.
- If no adjudicated `R` appears in the top 10, the query score is 0.
- Denominator: all eligible frozen queries, including queries with no relevant result in the top 10.
- Report the number of queries and the per-query scores. A query with no adjudicated relevant record anywhere in its pool is an evaluation-set defect to resolve before freeze, not a reason to silently remove it.

**Pooled Recall@100**
- Per query: number of adjudicated `R` records retrieved in the top 100 divided by the number of adjudicated `R` records in that query's frozen judged pool.
- Denominator is query-specific and fixed by the frozen judgment file.
- Report macro-average across all eligible queries.
- State explicitly that this is pooled recall, with pool depth and judgment coverage.

### 6.2 Required supporting measures

- p50, p95, and maximum query latency; state whether startup/model loading is excluded.
- Index build wall time, peak resident memory, and on-disk index size.
- Query count, result count, zero-result count, and failed-query count.
- Per-query MRR@10 and pooled Recall@100.
- Failure categories: missed known relevant record, ranking failure, parsing/coverage gap, query failure, duplicate/identity error, and evaluation/judgment uncertainty.

Do not compare latency measured under different hardware, cache state, or startup accounting without disclosing the difference.

## 7. Freeze procedure and change control

The E0 set is **not frozen** until all items below are complete:

1. Query set passes eligibility review.
2. Inclusion/exclusion criteria are written and independently reviewed.
3. Two independent assessors complete judgments on the candidate pool.
4. Disagreements are adjudicated.
5. Corpus release identity and checksum are recorded.
6. Query, criteria, anchor, pool, and final judgment files are versioned and checksummed.
7. Metric implementation and denominator tests are reviewed.
8. A freeze manifest records protocol version, file paths, SHA-256 hashes, reviewer approvals, and freeze timestamp (UTC).

After freeze:
- No query wording, criteria, anchor, pool, or judgment may be edited in place.
- Corrections require a new evaluation-set version, a change log, a reason, and a new checksum.
- Any retrieval tuning informed by E0 results must be labeled as development on E0. Do not describe E0 as an untouched test set after tuning against it.
- A future independent holdout set is required for an unbiased final estimate after iterative tuning.

## 8. Data files

Use the templates in `docs/e0/`:

- `queries.template.csv`: query text and predeclared criteria. Do not put PMID/DOI/title anchors in the query text.
- `judgments.template.csv`: blinded record-level judgments and adjudication fields.
- `freeze-manifest.template.json`: corpus, protocol, file hashes, and approvals.

Templates contain headers/placeholders only; they are not a populated benchmark and do not establish that 50 queries or judgments exist.

## 9. Acceptance gate for E0

E0 may be declared **frozen and ready for baseline measurement** only when:

- [ ] 50 eligible queries exist, with documented topic/sampling rationale.
- [ ] Query authorship is independent of system rankings and leakage checks pass.
- [ ] Each query has at least one independently verified anchor PMID in the identified corpus.
- [ ] Candidate pool construction is reproducible and system-blinded.
- [ ] Every pooled candidate has two initial judgments or a documented exception; all disagreements are adjudicated.
- [ ] No query has zero adjudicated relevant records in its final pool.
- [ ] Corpus identity and checksums are complete.
- [ ] Metric denominator/coverage tests pass.
- [ ] Freeze manifest and SHA-256 hashes are recorded.
- [ ] Reviewer signs off on the frozen version.

Until these conditions are met, status must remain **E0 protocol drafted / evaluation set not frozen**.

## 10. Explicit non-claims

This protocol alone does not prove:
- The query set is representative of all biomedical searches.
- Pooled Recall@100 equals exhaustive PubMed recall.
- A retrieved record supports a scientific claim.
- Any engine is accurate, fast, scalable, or production-ready.
- The full PubMed or PMC corpus has been downloaded, indexed, or tested.
