# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Security — executed evidence

| Check | Outcome |
|---|---|
| SEC-01 XML entity expansion (billion laughs) | refused before parsing (`xml_guard`) |
| SEC-02 injection payloads (`heart" OR "1`, `NEAR/2`, `'; DROP TABLE docs; --`, 5000-char query) | contained; `docs` table intact; no driver error leaked |
| SEC-03 non-loopback bind without opt-in / without token | both refused |
| SEC-04 capsule integrity | same-size tamper → `hash_mismatch`; resized → `size_mismatch`; out-of-folder → `path_escape`; opt-in → clean |

Static: no `shell=True`, no `eval/exec`, no `pickle`, `trust_remote_code=False` in both model adapters.

## Offline execution — **Verified end-to-end** (container, `--network none`)

```text
ingest  : generation 000001, mode fresh, promoted true, docs_count 200, validation.ok true
search  : ranked JSON returned (pmid 128, 39, ...) with editorial_status
doctor  : ok true, python 3.15.3, sqlite 3.46.1, expat 2.11.0, extras all false
network : pubmed-search -> {"error": "DNS resolution failed for 'eutils.ncbi.nlm.nih.gov'"}
```

This proves ingestion → index promotion → retrieval → diagnostics run with **no network egress**,
and that an outbound attempt fails closed. Semantic/rerank stages were **not** exercised offline
because their optional extras are not installed in the image (**Incomplete**).

## Open
- SBOM generation, image digest pinning and dependency CVE scanning: **Incomplete**.
- Symlink/FIFO handling and path-traversal fuzzing beyond the capsule case: **Incomplete**.
