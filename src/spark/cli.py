"""Command-line interface for SPARK.

Exit-code contract: 0 on success (including the bare help path), 1 when a
command fails or a validation reports findings. Failures print a single JSON
error object to stderr instead of a raw traceback, so automation can parse
the outcome.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import xml.etree.ElementTree as ET
import zlib
from pathlib import Path
from typing import Any

from spark import __version__, eval_harness
from spark.api_server import serve as serve_api
from spark.baseline import DEFAULT_MD5_SAMPLE_COUNT, build_baseline_manifest
from spark.benchmark import run_benchmark
from spark.config import Settings, load_settings
from spark.doctor import run_doctor
from spark.e0_corpus import validate_e0_corpus
from spark.e0_queries import validate_e0_judgments, validate_query_set
from spark.evaluation import compare_runs, evaluate_run
from spark.fetch import search_pubmed
from spark.hybrid import hybrid_search
from spark.ingest import ingest_file
from spark.mcp_registry import search_servers
from spark.mesh import ingest_mesh
from spark.provenance import verify_evidence
from spark.retrieval import search
from spark.run_capsule import create_capsule, verify_capsule
from spark.schema_v3 import migrate_to_v3
from spark.snapshot_manager import SnapshotStore
from spark.task_runner import run_task
from spark.update_coordinator import resolve_database, run_ingestion


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="spark", description="SPARK literature retrieval.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command")
    ingest = commands.add_parser("ingest", help="stream PubMed XML into a local SQLite index")
    ingest.add_argument("xml_file")
    ingest.add_argument(
        "--db",
        required=True,
        help=(
            "snapshot store root directory (created if missing) for the coordinator "
            "default; with --legacy, the path of a plain single SQLite database"
        ),
    )
    ingest.add_argument(
        "--legacy",
        action="store_true",
        help=(
            "write a plain single SQLite database (no snapshots, journal or "
            "validation gate); transitional compatibility, no ordering guarantees"
        ),
    )
    ingest.add_argument(
        "--allow-reinstate",
        action="store_true",
        help="explicitly reinstate tombstoned PMIDs only from a verified newer source release",
    )
    mesh = commands.add_parser("mesh-ingest", help="import a staged MeSH XML descriptor file")
    mesh.add_argument("xml_file")
    mesh.add_argument("--db", required=True)
    mesh.add_argument(
        "--dictionary-version",
        default=None,
        help=(
            "record this import as a named dictionary version; an older version "
            "than the stored one is rejected"
        ),
    )
    update = commands.add_parser(
        "update",
        help=(
            "apply PubMed files through the ordered update coordinator "
            "(planning, gating, snapshots and journaling)"
        ),
    )
    update.add_argument("files", nargs="+", help="PubMed baseline/update XML(.gz) files")
    update.add_argument(
        "--store",
        required=True,
        help="snapshot store root directory holding snapshots/, staging/ and the current pointer",
    )
    update.add_argument(
        "--update-start",
        action="append",
        default=[],
        metavar="RELEASE=SEQUENCE",
        help="register a continuation-numbering boundary, e.g. 26=1335 (repeatable)",
    )
    update.add_argument(
        "--no-verify-md5",
        action="store_true",
        help="skip the official NLM .md5 sidecar cross-check",
    )
    update.add_argument(
        "--allow-reinstate",
        action="store_true",
        help="explicitly reinstate tombstoned PMIDs only from a verified newer source release",
    )
    update.add_argument(
        "--gate-sample",
        type=int,
        default=None,
        metavar="N",
        help=(
            "bound the content-alignment gate to a deterministic N-document "
            "sample (default: compare the full corpus)"
        ),
    )
    lookup = commands.add_parser("search", help="search the local lexical index")
    lookup.add_argument("query")
    lookup.add_argument("--db", required=True)
    lookup.add_argument("--limit", type=int, default=None)
    lookup.add_argument(
        "--mesh-expand",
        action="store_true",
        help="expand an exact MeSH preferred term or synonym from the local MeSH index",
    )
    lookup.add_argument(
        "--match-mode",
        choices=("and", "or", "narrow"),
        default=None,
        help=(
            "token conjunction: 'or' (default, adopted E1 relaxed match), "
            "'and' (frozen baseline strict match), 'narrow' (E4 generic-word-filtered "
            "AND); with --mesh-expand the default resolves to 'and'"
        ),
    )
    lookup.add_argument("--year-from", type=int, default=None)
    lookup.add_argument("--year-to", type=int, default=None)
    lookup.add_argument("--language", default=None)
    lookup.add_argument("--journal", default=None)
    lookup.add_argument("--pub-type", default=None)
    lookup.add_argument(
        "--vector-index",
        default=None,
        help=(
            "path of a saved FAISS vector generation; switches the command to "
            "the unified hybrid path (lexical + dense channel, weighted RRF). "
            "The generation's corpus identity must match the search database"
        ),
    )
    lookup.add_argument(
        "--vector-model",
        default=None,
        help="locally staged embedding model directory (required with --vector-index)",
    )
    lookup.add_argument("--fusion-k", type=int, default=60)
    lookup.add_argument("--fusion-weight-lexical", type=float, default=1.0)
    lookup.add_argument("--fusion-weight-vector", type=float, default=1.0)
    lookup.add_argument("--candidate-depth", type=int, default=None)
    lookup.add_argument(
        "--rerank-model",
        default=None,
        help="locally staged cross-encoder model directory for bounded reranking",
    )
    lookup.add_argument("--rerank-top-k", type=int, default=None)
    hybrid = commands.add_parser(
        "hybrid-search",
        help="run offline-first hybrid lexical/vector/RRF/rerank search",
    )
    hybrid.add_argument("query")
    hybrid.add_argument("--db", required=True)
    hybrid.add_argument("--limit", type=int, default=10)
    hybrid.add_argument("--candidate-pool", type=int, default=50)
    hybrid.add_argument("--match-mode", choices=("and", "or", "narrow"), default="or")
    hybrid.add_argument("--segment-index", default=None)
    hybrid.add_argument("--vector-index", default=None)
    hybrid.add_argument("--embed-model", default=None)
    hybrid.add_argument("--rerank-model", default=None)
    hybrid.add_argument("--mesh-expand", action="store_true")
    hybrid.add_argument("--mesh-phrases", action="store_true")
    hybrid.add_argument("--mesh-descendants", action="store_true")
    hybrid.add_argument("--rrf-k", type=int, default=60)
    hybrid.add_argument("--device", default="cpu")
    task_run = commands.add_parser(
        "task-run",
        help=(
            "run the end-to-end JSONL task path: validated questions in, "
            "retrieval through the unified hybrid path, validated answers out"
        ),
    )
    task_run.add_argument(
        "--questions", required=True, help="questions JSONL file (task contract input)"
    )
    task_run.add_argument(
        "--db", required=True, help="answer database the doc_ids must exist in"
    )
    task_run.add_argument(
        "--output", required=True, help="answers JSONL path; never overwritten"
    )
    task_run.add_argument(
        "--segment-index",
        default=None,
        help=(
            "segment index directory for the lexical channel; its recorded "
            "corpus identity must match --db (fail closed on mismatch)"
        ),
    )
    task_run.add_argument("--vector-index", default=None)
    task_run.add_argument("--embed-model", default=None)
    task_run.add_argument("--rerank-model", default=None)
    task_run.add_argument("--match-mode", choices=("and", "or", "narrow"), default="or")
    task_run.add_argument(
        "--limit",
        type=int,
        default=5,
        help="documents per answer (1-5, contract maximum; default 5)",
    )
    task_run.add_argument(
        "--allow-empty-result",
        action="store_true",
        help=(
            "permissive empty-result policy: record 'status': 'no_match' "
            "instead of failing a question that matched nothing (strict is the "
            "pinned contract default)"
        ),
    )
    task_run.add_argument("--candidate-pool", type=int, default=50)
    task_run.add_argument("--rrf-k", type=int, default=60)
    evaluate = commands.add_parser(
        "evaluate", help="evaluate frozen rankings against adjudicated judgments"
    )
    evaluate.add_argument("--rankings", required=True)
    evaluate.add_argument("--judgments", required=True)
    evaluate.add_argument("--mrr-cutoff", type=int, default=10)
    evaluate.add_argument("--recall-cutoff", type=int, default=100)
    evaluate.add_argument("--ndcg-cutoff", type=int, default=10)
    evaluate_trec = commands.add_parser(
        "evaluate-trec",
        help="score a TREC runfile (or a --db/--topics retrieval run) against TREC qrels",
    )
    evaluate_trec.add_argument("--runfile", help="existing TREC runfile to score")
    evaluate_trec.add_argument("--qrels", required=True)
    evaluate_trec.add_argument("--db", help="local SQLite index to retrieve from")
    evaluate_trec.add_argument("--topics", help="TREC CDS topics XML")
    evaluate_trec.add_argument("--limit", type=int, default=100)
    evaluate_trec.add_argument("--run-name", default="spark-lexical")
    evaluate_trec.add_argument("--ndcg-cutoff", type=int, default=10)
    evaluate_trec.add_argument("--mrr-cutoff", type=int, default=10)
    evaluate_trec.add_argument("--precision-cutoff", type=int, default=5)
    evaluate_trec.add_argument("--recall-cutoff", type=int, default=100)
    evaluate_trec.add_argument(
        "--output-dir", help="write runfile, metrics.json and freeze_manifest.json here"
    )
    evaluate.add_argument(
        "--require-topn-coverage",
        action="store_true",
        help="fail closed if any top-N result lacks an adjudicated judgment",
    )
    validate = commands.add_parser(
        "validate-e0", help="validate a populated E0 query CSV against the freeze criteria"
    )
    validate.add_argument("query_csv")
    validate.add_argument("--target", type=int, default=50)
    validate.add_argument("--min-strata", type=int, default=4)
    validate.add_argument("--max-stratum-share", type=float, default=0.5)
    validate_judgments = commands.add_parser(
        "validate-e0-judgments",
        help="validate a populated E0 judgments CSV against the freeze criteria",
    )
    validate_judgments.add_argument("judgment_csv")
    validate_judgments.add_argument(
        "--queries", required=True, help="the populated E0 query CSV the judgments refer to"
    )
    validate_judgments.add_argument("--target", type=int, default=50)
    validate_corpus = commands.add_parser(
        "validate-e0-corpus",
        help="check that every restricted E0 anchor exists in an imported SQLite corpus",
    )
    validate_corpus.add_argument("--db", required=True, help="read-only SQLite index database")
    validate_corpus.add_argument("--queries", required=True, help="populated E0 query CSV")
    validate_corpus.add_argument("--pool", required=True, help="E0 anchor candidate-pool CSV")
    baseline = commands.add_parser(
        "baseline-manifest",
        help=(
            "record the official NLM baseline release identity"
            " (metadata only; never downloads corpus files)"
        ),
    )
    baseline.add_argument(
        "--year",
        type=int,
        default=None,
        help="full release year such as 2026 for pubmed26; default auto-detects the newest",
    )
    baseline.add_argument(
        "--md5-sample",
        type=int,
        default=DEFAULT_MD5_SAMPLE_COUNT,
        help="number of published MD5 sidecars to fetch as verification samples",
    )
    baseline.add_argument("--output", default=None, help="optional path for the manifest JSON")
    registry = commands.add_parser(
        "mcp-search", help="search MCP server metadata without installing or executing servers"
    )
    registry.add_argument("query")
    registry.add_argument("--limit", type=int, default=25)
    registry.add_argument("--pages", type=int, default=2)
    pubmed = commands.add_parser(
        "pubmed-search",
        help="bounded metadata-only PubMed search through NCBI E-utilities",
    )
    pubmed.add_argument("query")
    pubmed.add_argument("--limit", type=int, default=20)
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
    capsule_verify.add_argument(
        "--allow-outside-paths",
        action="store_true",
        help=(
            "open entries whose paths escape the manifest directory; only for "
            "trusted manifests that deliberately reference sibling directories"
        ),
    )
    notices_backfill = commands.add_parser(
        "notices-backfill",
        help=(
            "re-extract editorial notices for already-indexed records from "
            "source XML (databases indexed before notice tracking)"
        ),
    )
    notices_backfill.add_argument(
        "xml_files", nargs="+", help="source PubMed XML/GZIP file(s) to re-extract from"
    )
    notices_backfill.add_argument(
        "--db",
        required=True,
        help="path of a plain single SQLite database (legacy layout)",
    )
    evidence = commands.add_parser("verify-evidence", help="verify an exact quote in an abstract")
    evidence.add_argument("pmid")
    evidence.add_argument("--quote", required=True)
    evidence.add_argument("--db", required=True)
    evidence.add_argument(
        "--field",
        choices=("abstract", "title", "any"),
        default="abstract",
        help="record text the quote is matched against (default: abstract)",
    )
    compare = commands.add_parser(
        "compare-eval",
        help="paired bootstrap significance comparison of two evaluate JSON reports",
    )
    compare.add_argument("--baseline", required=True)
    compare.add_argument("--candidate", required=True)
    compare.add_argument(
        "--metric",
        choices=("mrr", "recall", "ndcg", "precision_at_mrr_cutoff"),
        default="mrr",
    )
    compare.add_argument("--resamples", type=int, default=2000)
    compare.add_argument("--seed", type=int, default=42)
    compare.add_argument(
        "--centered",
        action="store_true",
        help="use null-centered two-sided paired bootstrap p-value",
    )
    compare.add_argument(
        "--verify-means",
        action="store_true",
        help="fail if per_query means disagree with reported summary means",
    )
    doctor = commands.add_parser(
        "doctor", help="read-only health, environment and integrity diagnostics"
    )
    doctor.add_argument("--db", default=None, help="optional database or store path")
    doctor.add_argument("--verify-integrity", action="store_true")
    bench = commands.add_parser(
        "benchmark", help="run a self-contained deterministic SPARK benchmark"
    )
    bench.add_argument("--docs", type=int, default=1000)
    bench.add_argument("--iterations", type=int, default=20)
    bench.add_argument("--limit", type=int, default=20)
    api = commands.add_parser(
        "serve", help="run the read-only local HTTP JSON API server"
    )
    api.add_argument("--db", required=True, help="database or snapshot store path")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8080)
    api.add_argument(
        "--allow-public-bind",
        action="store_true",
        help=(
            "explicitly allow a non-loopback bind; requires a bearer token in the "
            "environment variable named by --auth-token-env"
        ),
    )
    api.add_argument(
        "--auth-token-env",
        default="SPARK_API_TOKEN",
        help="environment variable holding the bearer token (never pass tokens as arguments)",
    )
    api.add_argument("--request-timeout", type=float, default=30.0)
    api.add_argument("--max-concurrent-requests", type=int, default=16)
    api.add_argument("--rate-limit-per-minute", type=int, default=600)
    migrate = commands.add_parser(
        "migrate-v3",
        help="safely migrate a v2 SPARK database to Schema v3",
    )
    migrate.add_argument("--db", required=True, help="database or snapshot store path")
    migrate.add_argument("--no-vacuum", action="store_true")
    return parser


def _resolve_cli_database(argument: str) -> str:
    """Accept a snapshot store root or a plain database path for read commands.

    A store root (or a path inside one) resolves to its active generation's
    database; a plain database path is returned verbatim (ADR-0002).
    """
    store_root = resolve_database(argument)
    if store_root is None:
        return argument
    active = SnapshotStore(store_root).active_path()
    if active is None:
        raise ValueError(f"snapshot store {store_root} has no active generation")
    return str(active)


def _parse_update_starts(entries: list[str]) -> dict[str, int] | None:
    """Parse repeatable ``RELEASE=SEQUENCE`` boundary entries."""
    if not entries:
        return None
    update_starts: dict[str, int] = {}
    for entry in entries:
        release, separator, sequence = entry.partition("=")
        if not separator or not release.strip() or not sequence.strip().isdigit():
            raise ValueError(
                f"--update-start must look like 26=1335, got {entry!r}"
            )
        update_starts[release.strip()] = int(sequence)
    return update_starts


def _dispatch(args: argparse.Namespace, settings: Settings) -> Any:
    if args.command == "notices-backfill":
        from spark.notices import backfill_notices

        database = Path(args.db)
        if not database.is_file():
            raise ValueError(f"database not found: {database}")
        connection = sqlite3.connect(database)
        try:
            result = backfill_notices(connection, args.xml_files)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
        return result
    if args.command == "ingest":
        if args.legacy:
            return ingest_file(args.xml_file, args.db, allow_reinstate=args.allow_reinstate)
        store_path = Path(args.db)
        if store_path.is_file():
            raise ValueError(
                f"--db {args.db} is an existing plain database file; the coordinator "
                "default ingests into a snapshot store root directory — pass --legacy "
                "to keep the legacy single-database behavior"
            )
        result = run_ingestion(
            SnapshotStore(store_path),
            [args.xml_file],
            allow_reinstate=args.allow_reinstate,
        )
        return result.as_dict()
    if args.command == "update":
        result = run_ingestion(
            SnapshotStore(args.store),
            args.files,
            update_starts=_parse_update_starts(args.update_start),
            verify_md5=not args.no_verify_md5,
            allow_reinstate=args.allow_reinstate,
            content_sample_size=args.gate_sample,
        )
        return result.as_dict()
    if args.command == "mesh-ingest":
        return ingest_mesh(args.xml_file, args.db, dictionary_version=args.dictionary_version)
    if args.command == "search":
        limit = args.limit if args.limit is not None else settings.default_search_limit
        if args.vector_index:
            if not args.vector_model:
                raise ValueError("--vector-model is required with --vector-index")
            if args.mesh_expand:
                raise ValueError("--mesh-expand is not supported on the hybrid path")
            from spark import hybrid as hybrid_module
            from spark.hybrid import load_vector_channel
            from spark.rerank import rerank as rerank_passages
            from spark.semantic import encode_texts

            hybrid_db = _resolve_cli_database(args.db)
            channel = load_vector_channel(args.vector_index, hybrid_db)
            reranker = None
            if args.rerank_model:
                model_path = args.rerank_model

                def reranker(query, passages, top_k):
                    return rerank_passages(
                        model_path, query, passages, top_k=top_k
                    )

            return hybrid_module.hybrid_search(
                hybrid_db,
                args.query,
                limit,
                match_mode=args.match_mode,
                vector_channel=channel,
                embed_query=lambda text: encode_texts(args.vector_model, [text])[0],
                fusion_weights={
                    "lexical_fts5": args.fusion_weight_lexical,
                    "dense_vector": args.fusion_weight_vector,
                },
                fusion_k=args.fusion_k,
                candidate_depth=args.candidate_depth,
                reranker=reranker,
                rerank_top_k=args.rerank_top_k,
            )
        return search(
            _resolve_cli_database(args.db),
            args.query,
            limit,
            mesh_expand=args.mesh_expand,
            match_mode=args.match_mode,
            year_from=args.year_from,
            year_to=args.year_to,
            language=args.language,
            journal=args.journal,
            pub_type=args.pub_type,
        )
    if args.command == "evaluate":
        rankings = json.loads(Path(args.rankings).read_text(encoding="utf-8"))
        judgments = json.loads(Path(args.judgments).read_text(encoding="utf-8"))
        return evaluate_run(
            rankings,
            judgments,
            mrr_cutoff=args.mrr_cutoff,
            recall_cutoff=args.recall_cutoff,
            ndcg_cutoff=args.ndcg_cutoff,
            require_topn_coverage=args.require_topn_coverage,
        )
    if args.command == "evaluate-trec":
        if args.runfile and (args.db or args.topics):
            raise ValueError("--runfile cannot be combined with --db/--topics")
        qrels = eval_harness.load_trec_qrels(args.qrels)
        artifacts: dict[str, Path] = {"qrels": Path(args.qrels)}
        if args.runfile:
            rankings = eval_harness.read_trec_runfile(args.runfile)
            artifacts["runfile"] = Path(args.runfile)
        elif args.db and args.topics:
            topics = eval_harness.load_cds_topics(args.topics)
            artifacts["topics"] = Path(args.topics)
            trec_db = _resolve_cli_database(args.db)
            rankings = {
                topic["number"]: [
                    str(hit["pmid"])
                    for hit in search(trec_db, eval_harness.topic_query(topic), args.limit)
                ]
                for topic in topics
            }
        else:
            raise ValueError("provide either --runfile or both --db and --topics")
        metrics = eval_harness.evaluate_trec_run(
            rankings,
            qrels,
            ndcg_cutoff=args.ndcg_cutoff,
            mrr_cutoff=args.mrr_cutoff,
            precision_cutoff=args.precision_cutoff,
            recall_cutoff=args.recall_cutoff,
        )
        crosscheck = eval_harness.crosscheck_with_ir_measures(
            rankings, qrels, ndcg_cutoff=args.ndcg_cutoff
        )
        if crosscheck is not None:
            metrics["ir_measures_crosscheck"] = crosscheck
        if args.output_dir:
            out_dir = Path(args.output_dir)
            out_dir.mkdir(parents=True, exist_ok=True)
            if not args.runfile:
                artifacts["runfile"] = eval_harness.write_trec_runfile(
                    out_dir / "runfile.trec", args.run_name, rankings
                )
            eval_harness.write_json(out_dir / "metrics.json", metrics)
            eval_harness.write_json(
                out_dir / "freeze_manifest.json",
                eval_harness.freeze_evaluation_manifest(
                    artifacts,
                    extra={
                        "kind": "evaluation-freeze",
                        "run_name": args.run_name,
                        "metrics_summary": {
                            key: value
                            for key, value in metrics.items()
                            if not isinstance(value, dict)
                        },
                    },
                ),
            )
        return metrics
    if args.command == "validate-e0":
        return validate_query_set(
            args.query_csv,
            target=args.target,
            min_strata=args.min_strata,
            max_stratum_share=args.max_stratum_share,
        )
    if args.command == "validate-e0-judgments":
        return validate_e0_judgments(args.judgment_csv, args.queries, target=args.target)
    if args.command == "validate-e0-corpus":
        return validate_e0_corpus(args.db, args.queries, args.pool)
    if args.command == "baseline-manifest":
        manifest = build_baseline_manifest(year=args.year, md5_sample_count=args.md5_sample)
        if args.output:
            Path(args.output).write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
        return manifest
    if args.command == "mcp-search":
        return search_servers(args.query, limit=args.limit, max_pages=args.pages)
    if args.command == "pubmed-search":
        return search_pubmed(args.query, limit=args.limit)
    if args.command == "capsule":
        if args.capsule_command == "create":
            try:
                config = json.loads(args.config_json)
            except json.JSONDecodeError as exc:
                raise ValueError("--config-json must contain valid JSON") from exc
            return create_capsule(
                args.output, inputs=args.input, artifacts=args.artifact, config=config,
                evaluation_id=args.evaluation_id, code_revision=args.revision,
            )
        return verify_capsule(args.manifest, allow_outside_paths=args.allow_outside_paths)
    if args.command == "verify-evidence":
        return verify_evidence(
            _resolve_cli_database(args.db), args.pmid, args.quote, field=args.field
        )
    if args.command == "hybrid-search":
        hybrid_db = _resolve_cli_database(args.db)
        return hybrid_search(
            hybrid_db,
            args.query,
            limit=args.limit,
            candidate_depth=args.candidate_pool,
            match_mode=args.match_mode,
            segment_index=args.segment_index,
            vector_index=args.vector_index,
            embed_model=args.embed_model,
            rerank_model=args.rerank_model,
            mesh_expand=args.mesh_expand,
            mesh_phrases=args.mesh_phrases,
            mesh_descendants=args.mesh_descendants,
            fusion_k=args.rrf_k,
            device=args.device,
        )
    if args.command == "task-run":
        return run_task(
            args.questions,
            _resolve_cli_database(args.db),
            args.output,
            segment_index=args.segment_index,
            vector_index=args.vector_index,
            embed_model=args.embed_model,
            rerank_model=args.rerank_model,
            match_mode=args.match_mode,
            limit=args.limit,
            allow_empty_result=args.allow_empty_result,
            candidate_depth=args.candidate_pool,
            fusion_k=args.rrf_k,
        )
    if args.command == "compare-eval":
        base_eval = json.loads(Path(args.baseline).read_text(encoding="utf-8"))
        cand_eval = json.loads(Path(args.candidate).read_text(encoding="utf-8"))
        return compare_runs(
            base_eval,
            cand_eval,
            metric=args.metric,
            n_resamples=args.resamples,
            seed=args.seed,
            centered=args.centered,
            verify_means=args.verify_means,
        )
    if args.command == "doctor":
        return run_doctor(args.db, verify_integrity=args.verify_integrity)
    if args.command == "benchmark":
        return run_benchmark(
            doc_count=args.docs,
            query_iterations=args.iterations,
            limit=args.limit,
        )
    if args.command == "serve":
        serve_api(
            args.db,
            host=args.host,
            port=args.port,
            auth_token=os.environ.get(args.auth_token_env) or None,
            allow_public_bind=args.allow_public_bind,
            request_timeout=args.request_timeout,
            max_concurrent_requests=args.max_concurrent_requests,
            rate_limit_per_minute=args.rate_limit_per_minute,
        )
        return None
    if args.command == "migrate-v3":
        return migrate_to_v3(args.db, vacuum=not args.no_vacuum)
    build_parser().print_help()
    return None


def main() -> int:
    args = build_parser().parse_args()
    try:
        result = _dispatch(args, load_settings())
    except (
        ValueError, TypeError, RuntimeError, OSError, sqlite3.Error,
        # Malformed XML and truncated/corrupt gzip are not subclasses of the above.
        ET.ParseError, EOFError, zlib.error,
    ) as exc:
        print(
            json.dumps({"error": str(exc), "command": args.command}, ensure_ascii=False),
            file=sys.stderr,
        )
        return 1
    if result is None:
        return 0
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if isinstance(result, dict) and (result.get("ok") is False or result.get("valid") is False):
        # The documented exit-code contract: a command that reports failed
        # validation findings must exit 1 (covers capsule verify's "valid").
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
