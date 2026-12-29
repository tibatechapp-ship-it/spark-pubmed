# SPARK task foundations — snapshot, machine, caps, data contract

Phase-0 record for the JSONL question-answering task. This is a specification
of facts and contracts, not a plan. Values marked **measured** were read from
the primary source on the date given; values marked **proposed** await the
owner's approval.

## 1. Data snapshot (measured 2026-12-29 from ftp.ncbi.nlm.nih.gov)

- PubMed baseline 2026: **1,334 files** (`pubmed26n0001.xml.gz` …
  `pubmed26n1334.xml.gz`), confirmed by the live directory listing and by
  NLM's own README ("The complete baseline consists of files pubmed26n0001.xml
  through pubmed26n1334.xml"). The earlier figure of 1,306 quoted from planning
  material is superseded: the plan itself allowed correcting it against the
  source, and the source says 1,334.
- Daily update files available today for the 2026 cycle: `pubmed26n1335` …
  `pubmed26n1781` (447 files). **The cutoff date for which update files are
  ingested is an open decision** (it changes the ingested set, the fingerprints
  and every later comparison; it must be pinned once and recorded).
- Baseline 2027 is not published yet. NLM releases the annual baseline in
  December; the plan expects the 2027 baseline around the end of week 8,
  February 2027. Switching snapshots is a separate, explicitly taken decision
  and would restart the fingerprint chain.
- Every downloaded file must be verified against NLM's `.md5` sidecar before
  ingestion; a failed file is re-downloaded, never indexed.

## 2. Target machine (proposed, to be confirmed by the owner)

Two candidate environments exist today:

| | Session sandbox | GitHub-hosted `ubuntu-latest` (measured 2026-12-29) |
| --- | --- | --- |
| CPU | 2 vCPU | 4 vCPU (AMD EPYC 7763) |
| RAM | 7 GB | 16 GB |
| Disk | 8 GB free | ~86 GB free |
| Network control | none (sandbox is isolated) | `--network none` in the CI container job |
| Cost | free | free (public repository) |

The GitHub runner is the only environment that satisfies the task's
full-corpus and Docker requirements today; the sandbox demonstrably cannot
hold the TREC PMC corpus (8 GB < 10.3 GB archives). **Decision needed:** which
environment is the reference "target machine" for the caps and the frozen run.

## 3. Resource caps (initial, proposed — final after Phase-1 measurements)

| Resource | Initial cap | Basis |
| --- | --- | --- |
| p95 question latency | 5 s | proposal, unmeasured |
| Peak RSS | 16 GB | matches the runner's RAM |
| Index size | 100 GB | proposal, unmeasured |

The TREC PMC full run gives real anchor points to calibrate against: a
733,328-document SQLite/FTS5 store measured 24.5 GB (17.5 GB documents +
7.05 GB FTS5 index) and imported at ~157 docs/s in one transaction per bundle.
Those numbers do not transfer to the Segments engine or to the multi-million
baseline; they only show the caps are in a plausible range.

## 4. Index delivery location (open decision)

The delivery specification was not provided. The options with their concrete
consequences: (a) index inside the image — image grows to the index size, no
version skew, rebuild per index release; (b) external read-only file with a
fingerprint — smaller image, explicit versioning, a mismatched pair must fail
closed at startup. **Decision needed from the owner.**

## 5. Data contract (implemented in `spark.task_contract`, pinned by tests)

- **Input** (one JSON object per line): `record_ID` (non-empty string, ≤256
  chars, unique per file) and `request.info_need` (non-empty string, ≤4096
  chars, mirroring `spark.retrieval.MAX_QUERY_CHARS`). Any other shape is
  refused with the offending line number; blank separator lines are ignored;
  an empty file is refused.
- **Output** (one JSON object per line): `record_ID` echoed, `documents` =
  1–5 entries, each `{"doc_id": str (non-empty, no whitespace), "rank": int}`
  with ranks exactly 1..n in order and no duplicate `doc_id`.
- **Empty-result policy — open decision:** the task specification has not
  ruled whether an empty list is acceptable when nothing matches. Default
  (`allow_empty=True`) emits `{"documents": [], "status": "no_match"}`; strict
  mode raises instead of padding with non-matching documents. **Decision
  needed.**
- **Identity layer — pending materials:** the stable internal ID binding PMID,
  PMCID and DOI must come from an official mapping source with per-relation
  provenance and confidence; title similarity alone is not evidence. The
  mapping file(s) referenced by the planning material are not in this
  environment yet; the layer cannot be built against them until they are
  provided or their official source is named.
- Content safety: every field is opaque text; JSON is parsed, never executed.
  Multilingual text, control characters and embedded JSON survive round-trips
  unchanged (pinned by tests).

## 6. Missing materials (blocking Phase-1's gate)

The planning material references a Segments index over 227,348 documents,
eight data files and a JSONL question sample. The Segments engine itself is
in the repository (`src/spark/segment_index.py`, branches
`feat/segment-index-mmap` / `harden/segment-index-v2`), but the built index,
the eight data files and the question sample are **not in the repository or
this environment**. Phase-1's gate (documented container run from a question
file to an answer file) cannot be executed until they are provided or their
location is named. The Docker no-network smoke evidence that does exist today
is the CI `container` job (`docker run --network none spark-retrieval:ci
--help` / `--version`); a local Docker daemon is not available to this agent.
