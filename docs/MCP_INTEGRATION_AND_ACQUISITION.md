# SPARK MCP Discovery, Acquisition and Execution Controls

**Status:** metadata discovery is implemented; no MCP server is automatically installed or executed by SPARK.

## Tooling inventory

| Category | Role | Policy |
|---|---|---|
| Official MCP Python SDK v2 (`mcp[cli]`) | Build clients/servers; STDIO and Streamable HTTP | Optional, pinned 2.4.1 |
| Official MCP Registry API | Search/retrieve server metadata | Implemented metadata-only; never treated as trust approval |
| Registry pagination/search | Enumerate candidates | Bounded pages, opaque cursor handling, schema checks |
| MCP Inspector | Development-time inspection | Dev-only; no production credentials |
| Protocol discovery | Determine protocol version/capabilities | Reject incompatible/unknown versions |
| Tool/resource/prompt listing | Discover server capabilities | Treat descriptions and content as untrusted |
| STDIO | Local server transport | Launch only pinned reviewed package inside sandbox |
| Streamable HTTP | Remote/local endpoint transport | Disabled in offline evaluation; TLS/OAuth/egress controls |
| OCI/Docker | Stage/run server packages | Pin digest; verify provenance, SBOM and license |
| Docker MCP CLI/catalog tooling | Operator discovery and management of containerized MCP servers | Optional operator tooling only; inspect catalog source, server manifest, digest and sandbox flags |
| JSON Schema | Validate tool arguments/results | Strict schemas, bounded payloads |
| Audit/provenance | Record invocations | Hash inputs/outputs and record server digest |

## Implemented discovery boundary

`spark mcp-search "three-or-more-character query"` calls the official HTTPS registry list endpoint with `version=latest`, follows a bounded number of opaque cursors, and returns only records whose official metadata says both `status=active` and `isLatest=true`.

Safety properties:

- Fixed registry HTTPS origin; redirects to another host are rejected.
- Response body is capped at 2 MiB.
- Search text must contain at least three characters.
- Page size is bounded to 100 and page count to 10.
- Repeated cursors and malformed response envelopes are rejected.
- Returned entries include `execution_authorized=false`.
- Discovery does not download package artifacts, invoke the MCP SDK client, spawn subprocesses, or execute servers.

A registry listing is still untrusted metadata. Active/latest status is not a security or license review.

## Acquisition flow

`registry search -> metadata validation -> source/license/security review -> immutable version/digest -> staged download -> sandboxed execution -> allowlisted tool calls -> audit record`

Never execute a registry result directly. Never install `latest` or unpinned package ranges in production.

## Container controls

- Non-root UID/GID; read-only root; `no-new-privileges`; drop all Linux capabilities.
- No Docker socket, host PID/IPC namespaces, host network or broad host mounts.
- Network disabled unless a connector has explicit approval and narrowly scoped egress.
- CPU, memory, PID, file-size, wall-time and output-size limits.
- Secrets only through approved secret delivery; never image layers or command arguments.
- Record image digest, signature/provenance and SBOM before launch.

## Protocol controls

- Discover and record protocol version/capabilities.
- Validate tool schemas before exposure; use explicit tool allowlists.
- Enforce timeout, cancellation, rate limits and output bounds.
- Preserve server identity, package digest, tool schema and invocation provenance.
- Treat all server-provided text as untrusted; tool output cannot change SPARK policy or grant permissions.

## Compatibility

- Python 3.12–3.15 core CI; 3.15 development default.
- Optional SDK: `mcp[cli]==2.4.1`; SDK v2 requires Python 3.11+.
- Protocol baseline: 2026-07-28.
- Docker Engine/Compose are host prerequisites, not Python package dependencies.

## Commands

`spark mcp-search "biomedical"`

`python -m pip install -e '.[mcp]'`

Installing the SDK does not authorize a server or grant execution permissions.

## Remaining verification gates

- [ ] MCP SDK import and in-memory client/server tests pass on supported Python.
- [ ] Full registry pagination integration test against a recorded response fixture.
- [ ] Artifact package/license/dependency/SBOM review.
- [ ] Sandboxed execution design and adversarial tests.
- [ ] No automatic server execution after discovery.
- [ ] Calls are schema-validated, bounded and auditable.

## References

- https://modelcontextprotocol.io/specification/2026-07-28/basic
- https://registry.modelcontextprotocol.io
- https://github.com/modelcontextprotocol/registry/blob/main/docs/reference/api/official-registry-api.md
- https://github.com/modelcontextprotocol/python-sdk/releases
- https://py.sdk.modelcontextprotocol.io/v2/
- https://modelcontextprotocol.io/docs/tools/inspector
- https://docs.docker.com/compose/how-tos/networking/
