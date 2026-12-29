# TREC CDS 2015 — Official PMC Snapshot

## Dataset identity

The official TREC CDS 2015 document collection is **not a PubMed annual baseline**.
It is the PMC Open Access Subset snapshot captured on **2014-01-21**. The
four text bundles hold **733,328 full-text NXML articles** (measured
2026-12-29; the organizers' page says 733,138). TREC submissions and qrels identify documents by numeric PMCID, not
PMID.

Two different counts exist and must not be conflated (they are pinned once in
`scripts/trec_cds_pmc_contract.py`):

| Quantity | Value | Source |
| --- | --- | --- |
| Articles in the four bundles | 733,328 (measured 2026-12-29) | full download + member count; the organizers' page still says "733,138" |
| Lines in `pmcid.list.txt` ("a list of the valid PMCIDs") | 733,328 | fetched 2026-12-29, sha-256 `bf11d758…38c0` |

`pmcid.list.txt` is a whitelist of valid PMCIDs; the tools require every
archive document to be in it and the article union to equal the pinned archive
size exactly. On 2026-12-29 both were measured at 733,328 (full download on a
GitHub-hosted runner: 25 min 56 s, peak RSS 352 MB, all four archives verified
member by member). An earlier revision pinned the page's 733,138 and refused
the real archives.

**Document key.** Each member is named `<PMCID>.nxml`; that filename PMCID is
the document identity used by the collection and the qrels. The embedded
`<article-id pub-id-type="pmc">` must exist and be unique but is **not**
required to equal the filename: 105 of the 200,000 members in `pmc-text-00`
(sha-256 `473ab56d…c9c9`) carry another valid PMCID, and 70 embedded values are
shared by more than one member. These members are counted and listed in the
manifest (`embedded_pmcid_mismatch_members`) and stored with their embedded
value in `pmc_docs.embedded_pmcid`; they are never rejected or silently
re-keyed.

The organizers publish four text-only archives, served from
`https://data.lhncbc.nlm.nih.gov/public/trec-cds-org/` (the older
`https://ceb.nlm.nih.gov/~simpsonmatt/` URLs answer `301` to it):

- pmc-text-00.tar.gz — 1,958,971,361 bytes
- pmc-text-01.tar.gz — 3,038,214,436 bytes
- pmc-text-02.tar.gz — 3,133,121,435 bytes
- pmc-text-03.tar.gz — 2,161,685,233 bytes

The four compressed archives total 10,291,992,465 bytes (9.59 GiB); sizes and
`Accept-Ranges: bytes` were read from the origin on 2026-12-29. The archives
contain text NXML only; the optional full-media collection is approximately
2 TB and is not needed for the track.

### Verification limits (what is and is not authenticated)

- **No official fingerprints exist.** The organizers publish no checksum,
  signature or signed manifest for the archives, `pmcid.list.txt`, the topics
  or the qrels. `trec-cds.org` serves the list over HTTPS only; NIST's ETag is
  `W/"<size>-<mtime>-gzip"`, which is not a content hash.
- **What the tools prove:** HTTPS transport from the two pinned hosts, content
  equality with the pinned `pmcid.list.txt` (sha-256), archive integrity by
  full decompression and parsing of every member, membership of every document
  in the organizers' valid list, and later byte-for-byte consistency through
  locally computed SHA-256 digests.
- **What they cannot prove:** that the bytes are what NIST/NCBI originally
    published. Every SHA-256 in the manifest and freeze files is computed at
    acquisition time and only proves that later runs used the same bytes. An
    archived copy kept by a third party would be needed to check the
    digests recorded in this runbook against the origin.
- **Topics and qrels** (`topics-2015-A.xml`, `qrels-treceval-2015.txt`) are
  validated structurally only: 30 topics, 37,807 judgments over 30 topics,
  labels 0/1/2, every judged PMCID present in `pmcid.list.txt`. Their sha-256
  values are recorded in the freeze manifest, not authenticated.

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
local SHA-256 digests, parses every NXML PMCID, and checks the article union
against the organizers' published count and valid-PMCID list. The third
repeats the local verification without downloading. The output manifest
records archive sizes, hashes, the valid-list hash, verification counts, the
valid PMCIDs without an article, and the embedded-PMCID mismatch list.

Transport is restricted to HTTPS on `trec-cds.org` and
`data.lhncbc.nlm.nih.gov`; a redirect or request to any other host, scheme,
port or with user information is refused rather than followed. A
`pmcid.list.txt` whose count or sha-256 differs from the pin stops the run
with an explicit message: the benchmark is never updated silently.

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
and FTS5 index contain exactly 733,328 rows, that every indexed PMCID is in
the valid list, and that the FTS5 `integrity-check` and SQLite `quick_check`
pass. Members without any title, abstract or body exist in the official
bundles (17 of 200,000 in `pmc-text-00`; front matter and author lists only);
others are not well-formed XML at all (`pmc-text-01/09/2771650.nxml` failed
with "not well-formed (invalid token)" during the full run on a
GitHub-hosted runner). Malformed members are listed in the manifest
(`malformed_member_list`) and, like the text-less ones, indexed with no text
and no embedded PMCID; the import reports `documents_with_unparseable_nxml`
and are indexed with empty text so the corpus count stays reconcilable; the
import reports them as `documents_without_searchable_text`. In the same
bundle 82,707 members have an abstract but no body. It then checkpoints the WAL on a closed-then-reopened connection and
reports `timing_seconds`, `peak_rss_bytes` and `storage` (database, WAL, SHM
sizes and, when the SQLite build has `dbstat`, FTS5-index versus
document-table bytes). Re-running an unchanged bundle is idempotent; a changed
archive requires a new database.

The evaluator parses the topics file behind the same XML entity guard,
requires all 30 official topics and exactly 37,807 judgments across the official
qrels, and rejects any judged PMCID absent from the indexed corpus before
calculating metrics. It runs FTS5's external-content `integrity-check` in the
same writer-locked evaluation transaction used for corpus fingerprints and
retrieval, so index drift or a concurrent writer cannot silently alter the
evaluated snapshot. It emits PMCID runfiles at the requested depth, checks the
corpus count and both content fingerprints against the ones recorded at
ingestion before searching, cross-checks nDCG@10 with `ir-measures`, and writes
metrics plus a freeze manifest. Metrics carry a `resources` block (gate and
search seconds, peak RSS, database/WAL bytes); peak RSS is normalized to bytes
on Linux and macOS and is reported as unavailable on platforms without the
standard `resource` interface. The freeze manifest binds topics, qrels,
runfile and metrics by sha-256 to the corpus identity
(`source_identity_sha256`, `official_pmcid_set_sha256`,
`logical_content_sha256`). These scripts create a research/evaluation store
only; they do not claim that the PMC adapter is integrated into the production
SPARK API.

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
