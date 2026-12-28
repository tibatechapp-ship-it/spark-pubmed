# TREC CDS 2015 — Official PMC Snapshot

## Dataset identity

The official TREC CDS 2015 document collection is **not a PubMed annual baseline**.
It is the PMC Open Access Subset snapshot captured on **2014-01-21**, containing
733,138 full-text NXML articles. TREC submissions and qrels identify documents
by numeric PMCID, not PMID.

The organizers publish four text-only archives:

- https://ceb.nlm.nih.gov/~simpsonmatt/pmc-text-00.tar.gz
- https://ceb.nlm.nih.gov/~simpsonmatt/pmc-text-01.tar.gz
- https://ceb.nlm.nih.gov/~simpsonmatt/pmc-text-02.tar.gz
- https://ceb.nlm.nih.gov/~simpsonmatt/pmc-text-03.tar.gz

The authoritative PMCID inventory is https://trec-cds.org/pmcid.list.txt.
The archives contain text NXML only; the optional full-media collection is
approximately 2 TB and is not needed for the track.

Sources:
- https://trec-cds.org/2015.html
- https://trec.nist.gov/pubs/trec24/papers/Overview-CL.pdf

## Prepare and verify the exact collection

Use a machine with sufficient storage for the four compressed archives,
the SQLite database and its WAL/journal overhead, and evaluation artifacts.
The importer streams NXML members directly from the archives; it does not
create a second expanded copy of the corpus. The `--preflight` command checks
only the remaining compressed-download bytes, not the later database/index
footprint or transaction headroom. Budget those separately before ingestion.
The downloader does not start unless explicitly requested.

~~~sh
python scripts/prepare_trec_cds_pmc.py --output /data/trec-cds-2015-pmc --preflight
python scripts/prepare_trec_cds_pmc.py --output /data/trec-cds-2015-pmc --download
python scripts/prepare_trec_cds_pmc.py --output /data/trec-cds-2015-pmc --verify-only
~~~

The first command performs a metadata-only preflight: it checks remote archive sizes and free space for the compressed downloads, but does not certify space for later indexing. The second downloads the four
official text archives, supports HTTP Range resumption only when the origin supplies a stable ETag or Last-Modified validator, computes
local SHA-256 digests, parses every NXML PMCID, and checks the combined PMCID
set against the organizers' published inventory. The third repeats the local
verification without downloading. The output manifest records archive sizes,
hashes, the PMCID inventory hash, and verification counts.

A successful download and manifest are **not** an ingestion result. No data is
written to a SPARK database by this script.

## Important evaluation boundary

- Keep the TREC document key as PMCID throughout retrieval and runfile output.
- Do not convert qrels to PMID for the official TREC collection. The existing
  PMCID-to-PMID mapping is useful for linking metadata, but it changes document
  identity and can collapse multiple PMCIDs onto one PMID.
- The current SPARK `spark ingest` path parses PubMedArticle XML and indexes
  title/abstract/MeSH fields. The evaluation adapter below is separate and
  preserves PMCID as the primary key while indexing NXML title, abstract, and
  body into a dedicated SQLite/FTS5 store. It does not alter the production
  PubMed store or pretend PMCID is a PMID.

## PMCID-native full-text indexing and evaluation

Install the evaluation extra:

~~~sh
python -m pip install -e ".[eval]"
~~~

After acquisition and verification:

~~~sh
python scripts/ingest_trec_cds_pmc.py \
  --manifest /data/trec-cds-2015-pmc/trec-cds-2015-pmc-manifest.json \
  --archives-dir /data/trec-cds-2015-pmc \
  --db /data/trec-cds-2015-pmc/trec-cds-2015.sqlite3
~~~

Obtain the official Task A topics and qrels from NIST:

- https://trec.nist.gov/data/clinical/topics-2015-A.xml
- https://trec.nist.gov/data/clinical/qrels-treceval-2015.txt

Then run both strict-AND and relaxed-OR BM25 arms:

~~~sh
python scripts/evaluate_trec_cds_pmc.py \
  --db /data/trec-cds-2015-pmc/trec-cds-2015.sqlite3 \
  --topics /data/trec-cds-2015-pmc/topics-2015-A.xml \
  --qrels /data/trec-cds-2015-pmc/qrels-treceval-2015.txt \
  --output-dir /data/trec-cds-2015-pmc/results --mode and

python scripts/evaluate_trec_cds_pmc.py \
  --db /data/trec-cds-2015-pmc/trec-cds-2015.sqlite3 \
  --topics /data/trec-cds-2015-pmc/topics-2015-A.xml \
  --qrels /data/trec-cds-2015-pmc/qrels-treceval-2015.txt \
  --output-dir /data/trec-cds-2015-pmc/results --mode or
~~~

The importer verifies the archive hashes against the acquisition manifest,
parses NXML with the XML entity guard, writes one transaction per bundle,
records a content hash per document, and checks that both the document table
and FTS5 index contain exactly 733,138 rows. Re-running an unchanged bundle is
idempotent; a changed archive requires a new database.

The evaluator requires all 30 official topics and matching qrels, emits PMCID
runfiles at the requested depth, checks the corpus count before searching,
cross-checks nDCG@10 with `ir-measures`, and writes metrics plus a freeze
manifest. These scripts create a research/evaluation store only; they do not
claim that the PMC adapter is integrated into the production SPARK API.
- TREC CDS 2016 uses a different PMC snapshot (2016-03-28; about 1.25 million
  full-text articles). Do not reuse the 2015 archive for 2016.
- Results on the 45k-record PMID-mapped judged slice remain a condensed-pool
  experiment and must not be described as a full-collection TREC run.

## Acceptance evidence

Before describing a result as a full TREC CDS 2015 evaluation, retain:

1. The verified `trec-cds-2015-pmc-manifest.json` and its four archive SHA-256s.
2. The complete PMCID inventory hash and exact count reconciliation.
3. An NXML-aware importer that stores and retrieves by PMCID without conflating
   PMCID with PMID.
4. A full-corpus document count reconciliation and missing/duplicate report.
5. The official topic file, qrels, runfile, metrics, and exact command line.
6. A reproducible run capsule linking the source manifest, importer revision,
   index identity, and evaluation outputs.

Until items 3–6 exist, the status is **official snapshot acquisition/verification
only**, not full-corpus retrieval evaluation.
