# TREC CDS 2015 — official full PMC snapshot run (2026-12-29)

Full-corpus PMCID-native run on the organizers' four text bundles (733,328
NXML members, all inside `pmcid.list.txt`, sha-256-verified). Produced by the
GitHub Actions workflow `.github/workflows/trec_cds_pmc_full_eval.yml` on a
standard `ubuntu-latest` runner (4 vCPU, 16 GB RAM, ~86 GB disk), commit
`da5e9a2495544d98a0531517158554e6837b0f5b` of PR #53. Run id
52427678905; artifact `trec-cds-2015-pmc-full-eval-da5e9a2…`.

Corpus identity (also in the freeze manifests): `source_identity_sha256`
`b0bc6f61…7934`, PMCID-set `e0856c40…0970`, logical content
`59573992…5ef3`, list `bf11d758…38c0`.

## What ran

1. `prepare --preflight`, `--download` + verification (25 min 56 s, RSS 352 MB):
   all four bundles, 733,328 members, 1 malformed member (`pmc-text-01/09/
   2771650.nxml`), 137 embedded-PMCID mismatches, 0 documents outside the
   valid list.
2. `ingest` (2 h 10 m, RSS 388 MB): 733,328 documents = FTS5 rows; quick_check
   and integrity-check pass; database 24.52 GB (documents 17.46 GB + FTS5
   index 7.05 GB), WAL checkpointed to 0 bytes; 18 documents with no
   searchable text; 1 unparseable member indexed empty.
3. `evaluate --mode and` (18 min: gate 1056 s + search 19 s) and
   `--mode or` (2 h 49 m: gate 1282 s + search 8844 s), 30 official topics,
   37,807 official judgments, depth 1000, field = summary, run name
   `sparkpmc`. nDCG@10 cross-checked with ir-measures 0.4.3: `match: true`
   for both arms.

## Aggregate metrics (depth 1000)

| Arm | nDCG@10 | MRR@10 | P@5 | Recall@100 |
| --- | --- | --- | --- | --- |
| strict AND | 0.01197 | 0.03333 | 0.020 | 0.000295 |
| relaxed OR | 0.28598 | 0.54893 | 0.380 | 0.131106 |

Strict AND returns results for topic 17 only; this is the documented
long-narrative collapse of token conjunction, now measured on the full corpus.

## Honest scope

- This is SPARK's lexical BM25 baseline over the official collection, not a
  participant-comparable TREC submission: qrels are NIST-pooled judgments and
  the field/parsing choices here are SPARK's own.
- The condensed-pool numbers elsewhere in `docs/e0/` use a different corpus
  (~46k PMID-mapped records) and a different document key (PMID); they are
  not comparable to these numbers.
- No MeSH, embeddings or reranking were used; nothing was tuned on the
  judgments.
- The aggregate metrics were independently reproduced from the committed
  runfiles and the official qrels with a from-scratch trec_eval-convention
  implementation (linear gain, log2(rank+1)); all four numbers match to six
  decimals. An exponential-gain variant gives nDCG@10 = 0.25340 (OR); the
  tools follow the declared trec_eval/ir-measures convention, which the
  ir-measures cross-check confirms.
