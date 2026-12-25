"""Command-line interface for SPARK."""
from __future__ import annotations

import argparse
import json

from spark import __version__
from spark.ingest import ingest_file
from spark.mcp_registry import search_servers
from spark.mesh import ingest_mesh
from spark.provenance import verify_evidence
from spark.run_capsule import create_capsule, verify_capsule
from spark.retrieval import search


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="spark", description="SPARK literature retrieval.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command")
    ingest = commands.add_parser("ingest", help="stream PubMed XML into a local SQLite index")
    ingest.add_argument("xml_file")
    ingest.add_argument("--db", required=True)
    mesh = commands.add_parser("mesh-ingest", help="import a staged MeSH XML descriptor file")
    mesh.add_argument("xml_file")
    mesh.add_argument("--db", required=True)
    lookup = commands.add_parser("search", help="search the local lexical index")
    lookup.add_argument("query")
    lookup.add_argument("--db", required=True)
    lookup.add_argument("--limit", type=int, default=100)
    lookup.add_argument(
        "--mesh-expand",
        action="store_true",
        help="expand an exact MeSH preferred term or synonym from the local MeSH index",
    )
    registry = commands.add_parser(
        "mcp-search", help="search MCP server metadata without installing or executing servers"
    )
    registry.add_argument("query")
    registry.add_argument("--limit", type=int, default=25)
    registry.add_argument("--pages", type=int, default=2)
    capsule = commands.add_parser("capsule", help="create or verify a reproducibility capsule")
    capsule_commands = capsule.add_subparsers(dest="capsule_command", required=True)
    capsule_create = capsule_commands.add_parser("create", help="hash run inputs and artifacts")
    capsule_create.add_argument("--input", action="append", required=True)
    capsule_create.add_argument("--artifact", action="append", default=[])
    capsule_create.add_argument("--config-json", default="{}")
    capsule_create.add_argument("--evaluation-id")
    capsule_create.add_argument("--revision")
    capsule_create.add_argument("--output", required=True)
    capsule_verify = capsule_commands.add_parser("verify", help="verify a capsule and its files")
    capsule_verify.add_argument("manifest")
    evidence = commands.add_parser("verify-evidence", help="verify an exact quote in an abstract")
    evidence.add_argument("pmid")
    evidence.add_argument("--quote", required=True)
    evidence.add_argument("--db", required=True)
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.command == "ingest":
        result = ingest_file(args.xml_file, args.db)
    elif args.command == "mesh-ingest":
        result = ingest_mesh(args.xml_file, args.db)
    elif args.command == "search":
        result = search(args.db, args.query, args.limit, mesh_expand=args.mesh_expand)
    elif args.command == "mcp-search":
        result = search_servers(args.query, limit=args.limit, max_pages=args.pages)
    elif args.command == "capsule":
        if args.capsule_command == "create":
            try:
                config = json.loads(args.config_json)
            except json.JSONDecodeError as exc:
                raise ValueError("--config-json must contain valid JSON") from exc
            result = create_capsule(
                args.output, inputs=args.input, artifacts=args.artifact, config=config,
                evaluation_id=args.evaluation_id, code_revision=args.revision,
            )
        else:
            result = verify_capsule(args.manifest)
    elif args.command == "verify-evidence":
        result = verify_evidence(args.db, args.pmid, args.quote)
    else:
        build_parser().print_help()
        return 0
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
