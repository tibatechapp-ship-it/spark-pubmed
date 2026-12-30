# SPARK — Performance, Memory & Scalability Report

- **Local Audit Hardware:** Linux `4.19.0-gvisor x86_64`, **2 vCPU**, **4.0 GiB RAM**, Python `3.11.2`, SQLite `3.40.1` **[LOCAL-VERIFIED]**
- **CI Reference Hardware (`trec-cds-2015-pmc-full`):** GitHub Actions `ubuntu-latest` (4 vCPU, 16 GiB RAM, ~86 GiB disk, run `52427678905`) **[PRIOR-ARTIFACT]**

## 1. Local Synthetic PubMed Benchmark (2,000 docs) **[LOCAL-VERIFIED]**

| Metric | Value | Notes |
|---|---:|---|
| Raw XML size | `1,307,684 B` (1.25 MiB) | 2,000 synthetic PubMed articles + 4 edge cases |
| Gzipped XML size | `30,563 B` | Highly repetitive synthetic text |
| SQLite v3 DB size | `2,748,416 B` (2.62 MiB) | Includes `docs`, `docs_fts`, `docs_fts_ar`, `docs_meta`, provenance |
| `SegmentIndex` size | `1,113,527 B` (1.06 MiB) | `n_docs=1999`, `n_terms=2165`, `nnz=52458`, `n_positions=66445` |
| Ingest wall time | `0.2897 s` | ~6,900 docs/s single-process on 2 vCPU |
| Process peak RSS (ingest) | `32,504 → 33,332 KB` | ~0.8 MiB RSS delta |
| Segment build time | `0.4196 s` | Deep validation passed (`validate_index(deep=True)`) |

### Query Latency — SQLite FTS5 vs `SegmentIndex` (10 medical queries, `limit=10`) **[LOCAL-VERIFIED]**

| Mode | Engine | Median (ms) | Max / p95 (ms) | Top-10 Doc Overlap |
|---|---|---:|---:|---:|
| Cold `and` (10q) | FTS5 | `2.07` | `5.63` (max) | `1.000` |
| Cold `and` (10q) | `SegmentIndex` | **`0.72`** | `3.45` (max) | `1.000` |
| Cold `or` (10q) | FTS5 | `2.00` | `5.86` (max) | `1.000` |
| Cold `or` (10q) | `SegmentIndex` | **`0.76`** | `7.70` (max) | `1.000` |
| Warm `or` (30q) | FTS5 | `2.00` | `5.87` (p95) | — |
| Warm `or` (30q) | `SegmentIndex` | **`0.71`** | `3.76` (p95) | — |

`SegmentIndex` achieves **2.6×–2.9× lower median latency** with **exact 1.000 top-10 ID agreement** against FTS5 on this corpus.

## 2. Large-Scale Full PMC Run (`733,328` NXML) **[PRIOR-ARTIFACT]**
Source: `docs/e0/results/trec-cds-2015-pmc-full/README.md` (run `52427678905`)

| Stage | Wall Time | Peak RSS | Storage |
|---|---:|---:|---:|
| Download + SHA-256 verify | `25 min 56 s` | `352 MB` | 4 bundles |
| Ingest (733,328 docs) | `2 h 10 m` | `388 MB` | **`24.52 GB` DB** (`docs` 17.46 GB + `docs_fts` 7.05 GB; WAL 0 B) |
| Eval `--mode and` (30 topics) | `18 min` | — | gate `1,056 s` + search **`19 s`** |
| Eval `--mode or` (30 topics) | `2 h 49 m` | — | gate `1,282 s` + search **`8,844 s` (~295 s/q)** |

## 3. Bottlenecks & Scalability Risks
1. **Severe FTS5 `OR` Latency at Scale:** ~295 s/query on 733k full-text PMC articles makes interactive/real-time exploratory search unusable on SQLite FTS5 alone. Benchmarking `SegmentIndex` on the 733k PMC corpus (and verifying PR #62's comparator fixes) is the highest-impact performance experiment remaining.
2. **No Full PubMed Baseline Run (G-043):** PubMed (~37–39M citations, 1,334 baseline files) is ~50× larger in doc count (smaller per doc than full-text PMC). Memory stays bounded (~388 MB RSS during streaming ingest), but build time, disk footprint, and multi-segment sharding strategy remain **unverified**.
3. **Evaluation Gate Overhead:** Notice `gate` alone took `1,056 s`–`1,282 s` (~18–21 min) in the 733k PMC run. Optimizing integrity/hash gate caching without weakening verification would materially shorten iteration cycles.
