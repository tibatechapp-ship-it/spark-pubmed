# Third-party notices

SPARK's core has no third-party runtime dependencies: it uses only the Python
standard library. Optional extras, when installed, bring third-party packages
under their own licenses. This file records where those licenses apply; it does
not replace each package's license text.

| Optional extra | Package | License | Notes |
|---|---|---|---|
| `.[mcp]` | `mcp` (MCP Python SDK) | MIT | Pinned `mcp[cli]==2.4.1`; not imported by the core CLI. |
| `.[semantic]` | `sentence-transformers` | Apache-2.0 | Pinned 6.3.0; models must be staged locally. |
| `.[vector]` | `faiss-cpu` | MIT | Pinned 1.16.1; native CPU bindings. |
| `.[eval]` | `ir-measures` | MIT | Pinned 0.4.3; optional evaluation metrics dependency. |

SPARK source data comes from the U.S. National Library of Medicine (PubMed,
MeSH). Data use follows NLM policies; article reuse follows per-article rights.
Model, dataset, and source-vocabulary licenses (including MeSH and UMLS terms)
are audited separately from software licenses; see
[docs/SPARK_TECHNICAL_ASSET_REGISTER.md](docs/SPARK_TECHNICAL_ASSET_REGISTER.md)
and [docs/SPARK_ASSET_AUDIT_METHOD.md](docs/SPARK_ASSET_AUDIT_METHOD.md).
