# SPARK MCP Discovery, Acquisition and Execution Controls

**Status:** architecture and security contract; no MCP server is automatically installed or executed by SPARK.

## Tooling inventory

| Category | Role | Policy |
|---|---|---|
| Official MCP Python SDK v2 (`mcp[cli]`) | Build clients/servers; STDIO and Streamable HTTP | Optional, pinned 2.4.1 |
| Official MCP Registry API | Search/retrieve server metadata | Metadata only; listing is not trust approval |
| Registry pagination/search | Enumerate candidates | Validate schema, pagination and source identity |
| MCP Inspector | Development-time inspection | Dev-only; no production credentials |
| Protocol discovery | Determine protocol version/capabilities | Reject incompatible/unknown versions |
| Tool/resource/prompt listing | Discover server capabilities | Treat descriptions and content as untrusted |
| STDIO | Local server transport | Launch only pinned reviewed package inside sandbox |
| Streamable HTTP | Remote/local endpoint transport | Disabled in offline evaluation; TLS/OAuth/egress controls |
| OCI/Docker | Stage/run server packages | Pin digest; verify provenance, SBOM and license |
| Docker MCP CLI/catalog tooling | Operator discovery and management of containerized MCP servers | Optional operator tooling only; inspect catalog source, server manifest, digest and sandbox flags; never grant blanket trust |
| JSON Schema | Validate tool arguments/results | Strict schemas, bounded payloads |
| Audit/provenance | Record invocations | Hash inputs/outputs and record server digest |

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

- Python 3.12–3.15 in CI; 3.15 development default.
- Optional SDK: `mcp[cli]==2.4.1`; SDK v2 requires Python 3.11+.
- Protocol baseline: 2026-07-28; test older protocol versions only if SPARK explicitly supports them.
- Docker Engine/Compose are host prerequisites, not Python package dependencies. The current Engine 29 release line includes 29.10.2 (2026-12-10); Docker Desktop release notes list Compose 5.7.0 and Docker MCP CLI 0.44.3. Confirm the latest patch for the host OS before installation.

## Commands

`docker build -t spark-pubmed:local .`

`docker compose up --build`

`python -m pip install -e '.[mcp]'`

Installing the SDK does not mean a SPARK MCP adapter exists; adapter implementation and contract tests remain separate work.

## Verification checklist

- [ ] Docker image builds on a clean CI runner.
- [ ] Container starts and `spark --help` succeeds with `--network none`.
- [ ] Runtime image contains only required runtime artifacts.
- [ ] `docker compose config` validates.
- [ ] MCP SDK import and in-memory client/server tests pass on supported Python.
- [ ] Registry parser handles pagination, missing fields and malformed responses.
- [ ] No automatic server execution after discovery.
- [ ] Sandbox cannot access network, host paths, Docker socket or secrets by default.
- [ ] Calls are schema-validated, bounded and auditable.

## References

- https://modelcontextprotocol.io/specification/2026-07-28/basic
- https://registry.modelcontextprotocol.io
- https://github.com/modelcontextprotocol/registry/blob/main/docs/reference/api/official-registry-api.md
- https://github.com/modelcontextprotocol/python-sdk/releases
- https://py.sdk.modelcontextprotocol.io/v2/
- https://modelcontextprotocol.io/docs/tools/inspector
- https://docs.docker.com/compose/how-tos/networking/
