# Do not cite these quality metrics

TREC CDS 2015/2016 judgments identify documents by **PMCID**. This run fetched
those numbers from PubMed as **PMIDs**, so the corpus does not correspond to the
judgments. All nDCG/MRR/P/R values here, and the "hard negatives" explanation,
are invalid. Latency figures describe an unrelated set of records.

The corpus builder now maps PMCID to PMID (`scripts/trec_pmc_ids.py`).
Corrected judged-pool results: `../trec-cds-pmc-mapped/summary.json` (from
`scripts/run_trec_cds_eval.py`).
