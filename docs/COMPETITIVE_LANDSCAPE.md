# SPARK competitive landscape and reuse decisions

Status: verified against public sources on 2026-12-26. Star counts move over time and are recorded as context, not as quality evidence. This document records what comparable projects do, what SPARK can learn or reuse later, and where SPARK deliberately does not compete. It does not authorize any dependency adoption; every external component still passes the version, license, offline, security, resource and quality gates in `docs/TECHNICAL_ASSETS.md` before it can enter a supported profile.

## 1. Method

Categories are derived from what each project actually ships, not from marketing labels. For each relevant project the review records: public URL, language, approximate stars as of the review date, what it does, what SPARK can take from it, and what SPARK will not take from it. Everything is limited to the biomedical and scientific-literature retrieval domain that SPARK targets.

## 2. Market map

| # | Project | Lang | Stars (2026-12-26) | What it does | SPARK reuse stance |
|---|---|---|---|---|---|
| 1 | [biopython/biopython](https://github.com/biopython/biopython) | Python | ~5300 | General bioinformatics; the `Entrez` module is the most widely used Python client for NCBI E-utilities. | Reference for E-utilities parameter coverage, rate-limit etiquette and edge cases. SPARK keeps its own standard-library client so the core stays dependency-free. |
| 2 | [jannisborn/paperscraper](https://github.com/jannisborn/paperscraper) | Python | ~550 | Publication metadata and full-text files from PubMed, arXiv, medRxiv, bioRxiv, chemRxiv; citation analyses. | Pattern for multi-source metadata acquisition and preprint coverage in a later stage; not adopted because SPARK v1 is PubMed-only by scope. |
| 3 | [gijswobben/pymed](https://github.com/gijswobben/pymed) (archived) | Python | ~210 | PubMed API wrapper, widely cited but archived; community forks continue it. | Historical reference; confirms the market wants simple PubMed access, but adds no capability SPARK lacks. |
| 4 | [metapub/metapub](https://github.com/metapub/metapub) | Python | ~160 | Python objects over NCBI eutils; PubMed article metadata and concept mining. | Reference for object-model ergonomics (PubMedArticle fields) and for which summary fields practitioners actually rely on. |
| 5 | [cyanheads/pubmed-mcp-server](https://github.com/cyanheads/pubmed-mcp-server) | TypeScript | ~180 | MCP server over PubMed, Europe PMC and PMC full text (Unpaywall, citations, MeSH terms); STDIO and HTTP transports. | Closest functional competitor in the agent/MCP ecosystem. Validates demand for SPARK's future MCP server surface; its Unpaywall and citation-resolution ideas belong on the later-research backlog. |
| 6 | [JackKuo666/PubMed-MCP-Server](https://github.com/JackKuo666/PubMed-MCP-Server) | Python | ~130 | MCP server for PubMed search and article access. | Confirms MCP is the de-facto integration channel for AI assistants; informs SPARK tool-schema design when the MCP server stage starts. |
| 7 | [u9401066/pubmed-search-mcp](https://github.com/u9401066/pubmed-search-mcp) | Python | ~30 | Agent plugin with multi-source search (PubMed, OpenAlex), PICO strategies, citation tracing, and a persisted research chronicle. | Conceptually closest to SPARK's Capsule/trace philosophy. Study its research-chronicle and PICO strategy templates as prior art for SPARK workflow tooling. |
| 8 | [wavelovey/pubmed_search](https://github.com/wavelovey/pubmed_search) | Python | ~45 | MCP PubMed search server. | Secondary reference; no unique capability beyond #5 and #6. |
| 9 | [AkariAsai/OpenScholar](https://github.com/AkariAsai/OpenScholar) | Python | ~1700 | Ai2 research assistant that synthesizes scientific literature with retrieval-augmented LMs over its OpenCorpus, with verifiable-citation evaluation. | The strongest open academic benchmark for what a trustworthy literature assistant looks like. Align SPARK E0/E1 evaluation reporting style (factuality, citation verification) with this line of work; not a dependency. |
| 10 | [asreview/asreview](https://github.com/asreview/asreview) | Python | ~1100 | Active-learning screening for systematic reviews (Utrecht University). | Future integration partner: SPARK retrieval could serve as a candidate provider for ASReview screening runs once E1 baseline numbers exist. |
| 11 | [JonasHeinickeBio/pyEuropePMC](https://github.com/JonasHeinickeBio/pyEuropePMC) | Python | ~10 | Europe PMC client: search, open-access full-text download, JATS XML parsing, optional MCP server. | Primary prior art for the planned Europe PMC adapter and JATS parsing stage; license and rate-limit review required at the adoption gate. |
| 12 | [EuropePMC/epmc-tools](https://github.com/EuropePMC/epmc-tools) | Python | ~1 | Official Europe PMC Python CLI for searches, grants and annotations. | Authoritative endpoint reference for the Europe PMC adapter, independent of community wrappers. |

## 3. Commercial assistants (non-open, tracked for positioning only)

- **Elicit** — commercial AI research assistant. A 2025 independent evaluation in *Cochrane Evidence Synthesis and Methods* (PMID: 41035533) measured average sensitivity of 39.5% (range 25.5–69.2%) against traditional searches at 94.5%, with higher precision (41.8% vs 7.55%). It was recommended as a supplementary tool, not a replacement. This is the strongest published evidence that **measurable sensitivity/precision against a frozen benchmark is the trust moat** SPARK is building toward with E0/E1.
- **Semantic Scholar** (Ai2) — free AI-powered search over ~243M papers with a developer API; spans all fields, not biomedicine-specific.
- **SciSpace, Ai2 Asta, Undermind, Google Scholar** — closed assistants; none publishes a reproducible, checksum-verified local retrieval pipeline, which is SPARK's differentiator.

## 4. Benchmarks SPARK should stay aligned with

- **BioASQ** — the international biomedical semantic-indexing and QA challenge (bioasq.org). Its document-retrieval task is the community standard for biomedical query style; E0 query authoring should mirror its format so results are comparable.
- **LitSearch** — a retrieval benchmark of 597 realistic literature-search queries for recent scientific papers; a useful secondary reference for metric design (MRR, Recall@k).
- **BEIR** — general IR benchmark suite; retained only as methodology background, since its domains are not biomedical.

SPARK's own E0 protocol remains independent: external benchmarks inform query format and metrics, they do not replace the frozen SPARK benchmark or its dual-judgment rules.

## 5. Where SPARK stands (honest positioning)

**Ahead of the open-source field on:** fail-closed security posture (quoted FTS5 expressions, bounded response sizes, HTTPS origin pinning, no execution of remote content), provenance primitives (SHA-256 evidence, exact quote offsets, Capsule manifests), deterministic reproducible ranking order, and a documented evaluation protocol before any quality claim.

**Behind on:** community adoption (no stars, no release, no PyPI package yet), corpus breadth (PubMed only; Europe PMC and PMC full text not yet ingested), a usable MCP **server** (SPARK currently only discovers registry metadata), full-text handling, and any measured retrieval-quality numbers — E0/E1 measurements are the top priority precisely because every competitor publishes results while SPARK deliberately publishes none yet.

## 6. Reuse decisions

| Decision | Item | Gate |
|---|---|---|
| Reference now | E-utilities etiquette (biopython Entrez docs), Europe PMC endpoint behavior (epmc-tools) | none — documentation only |
| Study now | OpenScholar evaluation methodology; u9401066 research-chronicle and PICO patterns | none — design study only |
| Adapter later | Europe PMC metadata adapter (prior art: pyEuropePMC, epmc-tools) | E1 baseline complete + license/rate-limit review |
| Adapter later | JATS/PMC full-text ingestion | separate approved milestone |
| Integration later | ASReview candidate-provider bridge | E0 frozen + measured Recall@100 |
| Not planned | Unpaywall/full-text scraping, generic multi-source scraping | out of scope until separately approved |
| Not planned | Running or installing third-party MCP servers | permanently restricted by SPARK security posture |

## 7. Sources

All URLs in the tables were opened during the 2026-12-26 review. Star counts from the GitHub API on that date. Elicit evaluation: Lau O, Golder S. *Comparison of Elicit AI and Traditional Literature Searching in Evidence Syntheses Using Four Case Studies*. Cochrane Evid Synth Methods. 2025;3(6):e70050 (PMID: 41035533). Benchmark references: bioasq.org; LitSearch (597-query scientific retrieval benchmark).
