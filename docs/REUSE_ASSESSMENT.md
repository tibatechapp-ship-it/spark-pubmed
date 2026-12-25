# External Reuse Audit — SPARK PubMed/PMC

**Audit date:** 2026-12-25  
**Scope:** public repository metadata, tracked file trees, README/architecture, dependency manifests, selected implementation files, tests, Docker/CI declarations, and published model licence metadata.  
**Audit type:** static source review. No third-party repository was cloned or executed in this environment. Therefore no third-party tests, offline runs, container builds, or performance measurements are claimed.

## Executive decision

Do not import any of the five repositories wholesale into SPARK.

The strongest reusable candidates are:
1. **MedCPT** as an optional dense-retrieval/reranking experiment, after pinning model revisions and caching all weights for offline execution.
2. **Pyserini/Anserini** as a BM25/Lucene comparison candidate, not yet the selected production engine.
3. **EvidenceRAG** as a source of design patterns for article-level licence checks and provenance, not as the Task 1 solution.

MedicalRAG and RAG² are useful research references but are not currently approved for code reuse: the GitHub repository metadata did not expose a licence for either repository, and both have substantial environment/data/resource assumptions.

No component is accepted for the SPARK submission until it passes SPARK's own corpus, frozen query set, no-network, provenance, and metric gates.

## Candidate matrix

| Candidate | What it contributes | Licence status observed | Offline / environment | Task 1 fit | Decision |
|---|---|---|---|---|---|
| [MedCPT](https://github.com/ncbi/MedCPT) | Biomedical query/article encoders and cross-encoder reranker | Repository carries NCBI Public Domain Notice; Hugging Face model cards mark the three models public-domain | Weights must be downloaded/cached before isolation; Transformers/PyTorch runtime; model footprint is material | Potentially useful dense baseline/reranker; not a corpus index or full solution | **Keep as optional experiment** |
| [Pyserini](https://github.com/castorini/pyserini) | Reproducible sparse retrieval via Anserini/Lucene; also dense integrations | Apache-2.0 | Python >=3.12 and Java 21; current project manifest includes a broad dependency set, including Torch/Transformers/ONNX; package and JVM artifacts must be staged for offline use | Strong BM25 candidate; no SPARK-specific schema or evaluation built in | **Benchmark against FTS5/Tantivy before choosing** |
| [MedicalRAG](https://github.com/jdaltonll02/medicalragsys) | Hybrid Elasticsearch BM25 + MedCPT/FAISS + cross-encoder + MMR | No licence file/declared SPDX licence found in inspected repository metadata | Elasticsearch service; GPU strongly recommended; large prebuilt embeddings/index; Dockerfile not found in inspected tree | BioASQ question-answering pipeline, not the SPARK Task 1 protocol | **Study architecture only; no code reuse yet** |
| [RAG²](https://github.com/dmis-lab/RAG2) | Balanced multi-corpus MedCPT/FAISS retrieval and reranking | No licence file/declared SPDX licence found in inspected repository metadata | Pinned older CUDA/PyTorch/FAISS environment; GPU required by retriever docs; corpora/embeddings/checkpoint absent | Multi-corpus medical QA with rationale/filter/generation stages; over-scoped for Task 1 | **Study retrieval idea only; no code reuse yet** |
| [EvidenceRAG](https://github.com/mrbounatsos/evidence-rag-assistant) | Licence-aware ingestion, provenance, hybrid retrieval, citation validation and abstention | No licence file/declared SPDX licence found in inspected repository metadata | Docker build pre-caches BGE embedding model and sets HF offline flags; Ollama model is a separate service/volume and must be preloaded; local operation depends on prepared assets | LitQA2 over a small curated corpus, not PubMed baseline retrieval | **Use as design reference only pending licence** |

## Detailed findings

### 1. MedCPT — highest-value model candidate

Repository: https://github.com/ncbi/MedCPT  
Model repositories:
- https://huggingface.co/ncbi/MedCPT-Query-Encoder
- https://huggingface.co/ncbi/MedCPT-Article-Encoder
- https://huggingface.co/ncbi/MedCPT-Cross-Encoder

The project provides two first-stage encoders (query and article) and a cross-encoder reranker. Its README reports training on 255 million PubMed query/article pairs for the retriever and 18 million semantic pairs for the reranker. The Hugging Face model pages currently identify the three models as public-domain; the GitHub repository includes the NCBI Public Domain Notice.

Important constraints:
- This is a model family, not an indexing engine or complete submission.
- The weights are large (the model pages list approximately 438 MB model files per encoder/reranker); measure actual downloaded artifacts and runtime memory.
- A default `from_pretrained("ncbi/...")` call may attempt network access. SPARK must pin immutable revisions, pre-stage every required tokenizer/config/weight file, verify hashes, and use local-only loading under the no-network test.
- Dense retrieval requires a corpus encoding/index stage. That cost must be measured independently; it must not be hidden inside query latency.
- A cross-encoder is a reranker, not a substitute for a first-stage candidate generator.

**Proposed experiment:** compare lexical BM25 top-100, MedCPT dense top-100, and BM25+MedCPT reranking on the same frozen E0 set. Do not make MedCPT a mandatory dependency until its MRR/Recall gain justifies its storage, memory, and CPU/GPU cost.

### 2. Pyserini / Anserini — strongest sparse retrieval candidate

Repository: https://github.com/castorini/pyserini  
Licence observed: Apache-2.0.

Pyserini exposes Lucene-backed sparse retrieval through Anserini and is designed for reproducible first-stage retrieval. Its current project metadata specifies Python >=3.12 and a Java 21 dependency through PyJNIus/Anserini. The current dependency manifest also declares substantial optional-to-SPARK functionality (including Torch, Transformers, ONNX Runtime, datasets, and API-related packages).

**Advantages**
- Mature information-retrieval toolkit and established evaluation ecosystem.
- Lucene BM25 is a credible comparison against SQLite FTS5 and Tantivy.
- Apache-2.0 provides a clear software licence path, subject to retaining required notices and reviewing transitive dependencies.

**Risks**
- Java/JVM and native/runtime dependency packaging increases offline container complexity.
- Installing the full current Pyserini dependency set may be excessive if SPARK only needs BM25.
- No evidence yet that Pyserini improves SPARK's frozen evaluation over a smaller engine.

**Proposed experiment:** evaluate a pinned Pyserini/Anserini version as a separate benchmark environment. Compare index size, indexing throughput, peak RAM, query latency, MRR@10, and Recall@100 with FTS5 and Tantivy. Investigate whether a smaller Anserini/Lucene integration is viable before including the full Python dependency tree.

### 3. MedicalRAG — useful hybrid architecture, not an importable solution

Repository: https://github.com/jdaltonll02/medicalragsys

The README describes MedCPT dense retrieval, Elasticsearch BM25, cross-encoder reranking, MMR, and optional LLM answer generation over a claimed approximately 40-million-document PubMed corpus. It documents BioASQ-specific evaluation and corpus/index download paths.

Observed blockers:
- No licence file or declared SPDX licence was found in the inspected repository metadata. Public visibility is not permission to copy code.
- The documented BM25 path requires an Elasticsearch 8.x service.
- The documented dense corpus artifacts are very large: the architecture describes approximately 61 GB float16 embeddings and an approximately 122 GB FAISS index for the full corpus.
- GPU is strongly recommended; CPU fallback is described as significantly slower.
- The inspected repository tree did not show a Dockerfile or GitHub Actions workflow.
- The inspected `tests/test_cpu.py` contains only a print statement, not a meaningful CPU retrieval assertion. Other unit/integration tests exist, but were not executed here.
- BioASQ evaluation files and reported BioASQ metrics are not SPARK relevance judgments and must not be treated as SPARK benchmark evidence.

**Decision:** do not copy code or depend on its reported scores. Study its candidate-generation/fusion architecture only. Ask for licence clarification before any code reuse.

### 4. RAG² — useful balanced retrieval idea, unsuitable as a complete Task 1 stack

Repository: https://github.com/dmis-lab/RAG2

RAG² combines rationale generation, MedCPT/FAISS retrieval across PubMed, PMC, guidelines and textbooks, a learned helpfulness filter, and answer generation. Its own README explicitly says it is not a one-command reproduction: the full corpora, precomputed embeddings, and exact filter checkpoint are not distributed.

Observed blockers:
- No licence file or declared SPDX licence was found in the inspected repository metadata.
- The environment file pins an older Python 3.10/CUDA/PyTorch/FAISS stack and a long list of dependencies.
- The retriever README says FAISS-GPU and CUDA-enabled PyTorch are required.
- Source files hard-code GPU device IDs (for example, `cuda:7` and device `2`), as the README itself warns.
- Retrieval expects precomputed embeddings and article JSON files to be supplied; these are not a ready-to-run corpus.
- The rationale, filtering, and generation stages are outside the first SPARK retrieval/provenance milestone.

**Decision:** retain the concept of balanced retrieval only if SPARK later searches multiple corpora. Do not import the pipeline or its environment into Task 1.

### 5. EvidenceRAG — strongest provenance/licensing design reference

Repository: https://github.com/mrbounatsos/evidence-rag-assistant

The repository documents Europe PMC ingestion, licence checks against article XML, source-file provenance, section-aware extraction, hybrid retrieval, and citation/abstention checks. It includes tests for licence parsing and hybrid retrieval, a Dockerfile, Compose configuration, and a CI workflow.

Its own report limits its evaluation to a closed corpus of 138 papers and a 38-question LitQA2 tuning split. It reports 90% accuracy and 96% precision for a hybrid configuration, but explicitly warns that this is not evidence of general PubMed discovery performance.

Observed blockers:
- No licence file or declared SPDX licence was found in the inspected repository metadata. Do not copy its code until clarified.
- It uses Europe PMC and LitQA2, not the official SPARK/PubMed baseline and relevance protocol.
- Docker pre-caches the BGE embedding model and sets Hugging Face offline flags for the API container, but the Ollama model is a separate service and must be downloaded/preloaded into its volume before a true no-network run.
- Its current task is passage retrieval plus answer generation, while SPARK Task 1 is record retrieval and provenance.

**Decision:** independently implement the principles: inspect article-level licence evidence, preserve source identifiers and hashes, record ingestion decisions, and validate evidence references. Do not copy implementation until licence permission is established.

## What is and is not verified

### Verified by static inspection
- Public repository existence, default branch and current GitHub metadata for the five candidates.
- Presence/absence of licence declarations in inspected repository metadata and tracked licence files.
- Readme-stated architecture, setup requirements, model names, and data expectations.
- Selected dependency manifests, Docker/Compose declarations, and selected test source files.

### Not verified
- Third-party tests passing.
- Actual Docker builds or execution with `--network none`.
- Actual CPU/GPU memory use, indexing time, index size, or query latency.
- Actual SPARK MRR@10 or Recall@100 improvement.
- Full transitive licence compliance, including all Python, Java, model, and dataset dependencies.
- Whether external maintainers would grant additional permissions for repositories with no licence.

## SPARK implementation plan derived from this audit

1. **Keep E0 first.** Freeze the independent query set and relevance judgments before any retrieval tuning.
2. **Build a small, auditable lexical baseline.** Keep the engine behind an interface so FTS5, Tantivy, and Pyserini can be compared without changing evaluation code.
3. **Benchmark engines on identical inputs.** Record MRR@10, Recall@100, indexing time, peak RAM, index size, p50/p95/worst query latency, and failure cases.
4. **Add MedCPT as an optional experiment.** Pin model revisions and hashes; cache all assets; prove no-egress execution before benchmarking.
5. **Implement SPARK provenance natively.** Preserve PMID/PMCID/DOI, source record checksum, source release identity, parser version, and evidence offsets/quotes where applicable.
6. **Separate Task 1 from future RAG.** No answer generation, rationale generation, or scientific-support claim is needed to prove that a PubMed record was retrieved correctly.
7. **Gate all reuse by licence.** Pyserini and MedCPT have a clear licence signal in the inspected sources. For MedicalRAG, RAG², and EvidenceRAG, obtain explicit licence clarification before copying source code.

## Recommendation

Proceed with **SPARK-native E0 + a minimal lexical baseline**, then compare FTS5, Tantivy, and Pyserini. Keep MedCPT as an optional second-stage experiment after the lexical baseline is measured. Use EvidenceRAG's provenance and licence-checking ideas as requirements, not copied code.

No external project is currently certified as a ready-made SPARK Task 1 solution.
