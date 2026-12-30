# SPARK — Competitive Landscape & Scientific Positioning

All external system descriptions below are derived from published primary literature and official benchmarks — **no fabricated comparisons** are made.

## 1. Established Systems Compared

| System | Primary Source | Architecture & Core Strengths | Relationship / Gap vs SPARK |
|---|---|---|---|
| **OpenScholar** | Asai et al., *arXiv:2411.14199* (Nov 2024); *Nature* 650, 857–863 (Feb 2026) | 45M open-access papers, specialized retriever + reranker + self-feedback synthesis loop, *ScholarQABench*, open-source weights/code/datastore | SPARK has stronger low-level ingest/provenance guarantees (exact offsets, SHA-256, deletion ledger), but lacks integrated dense retrieval, reranking, and open-ended synthesis. |
| **PaperQA2** | Skarlinski et al., *arXiv:2409.13740* (Sep 2024); `Future-House/paper-qa` | Agentic iterative query expansion, citation graph traversal, RCS reranking/summarization, LitQA2; SOTA on Contextual.ai RAG-QA Arena science (Mar 2025) | SPARK operates strictly deterministically and offline without external LLM APIs, trading iterative agentic recall for reproducibility and auditable known-item provenance. |
| **MedCPT** | Jin, Lu et al., NCBI/NLM (2023); `ncbi/MedCPT` | PubMedBERT bi-encoder + cross-encoder trained on 255M PubMed click logs / 18M pairs; strong BEIR biomedical zero-shot performance over BM25 and `cpt-text-XL` | **High-value reuse candidate** for SPARK's existing optional `semantic.py` / `vector_index.py` / `rerank.py` adapters (fully offline once weights are locally staged). |
| **BioASQ Task b (12–14)** | BioASQ 2024–2026 overview tracks | Dominant trend: hybrid dense+sparse + RRF + cross-encoder quality gates + multi-source retrieval | SPARK already ships BM25 + `reciprocal_rank_fusion()` + optional `CrossEncoder` wrapper, but lacks end-to-end integration and measured BioASQ runs. |
| **TREC CDS 2015 Task A** | Balaneshin-kordan et al. (**WSU-IR**: `infNDCG = 0.2928`, follow-up ~`0.3159`); Ben Abacha & Khelifi (**LIST**: `infNDCG = 0.2894`) | MRF + latent/explicit medical concepts + PRF; DBpedia expansion + rank fusion on 733k PMC OA articles | SPARK's frozen 733k PMC lexical `OR` run achieved **`nDCG@10 = 0.28598`** (**NOT** directly comparable to `infNDCG` — requires computing `infNDCG`). |
| **Elicit / Semantic Scholar / Europe PMC / ASReview LAB v2 (2025)** | Published product & OSS docs | Decoupled pipeline: Europe PMC XML + S2/OpenAlex citation graph → semantic discovery → active-learning screening → structured extraction | Demonstrates value of combining structured biomedical XML ingestion with citation graphs and semantic reranking; SPARK lacks citation-graph ingestion today. |

## 2. Where SPARK Differentiates
- **Auditability & Data Provenance:** Stream-bound SHA-256 ingestion hashes, immutable deletion/rejection ledgers, retraction/erratum notice tracking, exact character-offset quote verification, and content-addressed run capsules exceed typical RAG prototypes.
- **Zero-API, Offline-First Design:** Core engine uses Python stdlib only — directly aligned with strict air-gapped reproducibility requirements.
- **Transparent Failure Handling:** Explicit `INVALID.md` marking on bad prior runs, fail-closed `manifest_audit.py`, and read-only diagnostics (`doctor`).

## 3. Competitive Gaps to Close
1. **Retrieval Quality:** Wire offline MedCPT bi-encoder + FAISS + CrossEncoder reranker into a single measured hybrid pipeline with RRF.
2. **Concept Expansion:** Upgrade `mesh.py` from exact full-query matching to multi-span phrase matching + tree-number expansion + SCRs/qualifiers.
3. **Latency:** Validate `SegmentIndex` (or equivalent memory-mapped/inverted index) at 733k+ full-text PMC scale and 37M+ PubMed citation scale.
4. **Standard Metrics:** Report official `infNDCG` / `infAP` on TREC CDS 2015 alongside `nDCG@10` / `MRR@10` / `Recall@100`.
