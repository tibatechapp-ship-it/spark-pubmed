"""Command-line interface for SPARK."""
from __future__ import annotations

import argparse
import json

from spark import __version__
from spark.ingest import ingest_file
from spark.provenance import verify_evidence
from spark.retrieval import search


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="spark", description="SPARK literature retrieval.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command")
    ingest = commands.add_parser("ingest", help="stream PubMed XML into a local SQLite index")
    ingest.add_argument("xml_file")
    ingest.add_argument("--db", required=True)
    lookup = commands.add_parser("search", help="search the local lexical index")
    lookup.add_argument("query")
    lookup.add_argument("--db", required=True)
    lookup.add_argument("--limit", type=int, default=100)
    evidence = commands.add_parser("verify-evidence", help="verify an exact quote in an abstract")
    evidence.add_argument("pmid")
    evidence.add_argument("--quote", required=True)
    evidence.add_argument("--db", required=True)
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.command == "ingest":
        result = ingest_file(args.xml_file, args.db)
    elif args.command == "search":
        result = search(args.db, args.query, args.limit)
    elif args.command == "verify-evidence":
        result = verify_evidence(args.db, args.pmid, args.quote)
    else:
        build_parser().print_help()
        return 0
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
