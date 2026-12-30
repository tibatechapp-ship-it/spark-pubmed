#!/usr/bin/env python3
"""Per-query diagnosis of E0-v1 zero-result failures on a frozen pilot slice.

Re-runnable evidence for the Phase-1 retrieval diagnosis (in-conversation plan,
2026-12-27). Every claim in the emitted JSON is backed by a direct FTS5 probe
against the exact pilot database, using the engine's own ``build_fts_query``.

Usage:
  python scripts/diagnose_e0_zero_results.py \
      --db pilot.db --queries docs/e0/queries.csv \
      --judgments docs/e0/judgments.csv --baseline-rankings rankings.json \
      --out diagnosis_out/
"""
from __future__ import annotations

import argparse
import csv
import difflib
import json
import re
import sqlite3
from pathlib import Path

from spark.retrieval import build_fts_query

BRITISH_AMERICAN = [
    ("isation", "ization"), ("ised", "ized"), ("ising", "izing"), ("ise", "ize"),
    ("haemo", "hemo"), ("haemat", "hemat"), ("oesoph", "esoph"), ("paedia", "pedia"),
    ("aemi", "emi"), ("ae", "e"), ("oe", "e"),
]
TOKEN_RE = re.compile(r"[0-9A-Za-z]+")


def naive_variants(term: str) -> set[str]:
    low = term.lower()
    outs: set[str] = set()
    for a, b in BRITISH_AMERICAN:
        if a in low:
            outs.add(low.replace(a, b))
        if b in low:
            outs.add(low.replace(b, a))
    if low.endswith("ies"):
        outs.add(low[:-3] + "y")
    if low.endswith("es"):
        outs.add(low[:-2])
    if low.endswith("s") and not low.endswith(("ss", "us")):
        outs.add(low[:-1])
    else:
        outs.add(low + "s")
    if low.endswith("y") and len(low) > 2:
        outs.add(low[:-1] + "ies")
    return outs - {low}


def load_queries(path: Path) -> dict[str, str]:
    with path.open(encoding="utf-8") as fh:
        return {row["query_id"]: row["query_text"] for row in csv.DictReader(fh)}


def load_qrels(path: Path) -> dict[str, dict[str, str]]:
    qrels: dict[str, dict[str, str]] = {}
    seen: set[tuple[str, str]] = set()
    with path.open(encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            label = (row.get("adjudication_label") or row.get("initial_label") or "").strip()
            if label in {"R", "N", "U"}:
                pair = (row["query_id"], row["pmid"])
                if pair in seen:
                    raise ValueError(
                        f"duplicate judgment for query_id={pair[0]!r} pmid={pair[1]!r}: "
                        "rejecting the file instead of silently dropping a label")
                seen.add(pair)
                qrels.setdefault(row["query_id"], {})[row["pmid"]] = label
    return qrels


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--queries", required=True)
    parser.add_argument("--judgments", required=True)
    parser.add_argument("--baseline-rankings", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    queries = load_queries(Path(args.queries))
    qrels = load_qrels(Path(args.judgments))
    baseline_rankings = json.loads(Path(args.baseline_rankings).read_text())

    con = sqlite3.connect(f"file:{Path(args.db).resolve()}?mode=ro", uri=True)
    con.execute("CREATE VIRTUAL TABLE temp.vocab USING fts5vocab('main','docs_fts','row')")

    def df(expr: str) -> int:
        return con.execute(
            "SELECT COUNT(*) FROM docs_fts WHERE docs_fts MATCH ?", (expr,)
        ).fetchone()[0]

    def q(expr: str) -> str:
        return '"' + expr.replace('"', '""') + '"'

    def docs_with(expr: str, cap: int = 3) -> list[str]:
        rows = con.execute(
            "SELECT pmid FROM docs_fts WHERE docs_fts MATCH ? ORDER BY bm25(docs_fts) LIMIT ?",
            (expr, cap),
        ).fetchall()
        return [r[0] for r in rows]

    def or_reach_anchor(tokens: list[str], pmid: str) -> bool:
        expr = " OR ".join(q(t) for t in tokens)
        return con.execute(
            "SELECT COUNT(*) FROM docs_fts WHERE docs_fts MATCH ? AND docs_fts.pmid=?",
            (expr, pmid),
        ).fetchone()[0] > 0

    def anchor_rank_under_or(tokens: list[str], pmid: str) -> int:
        expr = " OR ".join(q(t) for t in tokens)
        rows = con.execute(
            "SELECT pmid FROM docs_fts WHERE docs_fts MATCH ? "
            "ORDER BY bm25(docs_fts), pmid LIMIT 100",
            (expr,),
        ).fetchall()
        ids = [r[0] for r in rows]
        return ids.index(pmid) + 1 if pmid in ids else 0

    def token_in_anchor(tokens: list[str], pmid: str) -> list[str]:
        hits = []
        for t in tokens:
            n = con.execute(
                "SELECT COUNT(*) FROM docs_fts WHERE docs_fts MATCH ? AND docs_fts.pmid=?",
                (q(t), pmid),
            ).fetchone()[0]
            if n:
                hits.append(t)
        return hits

    def variant_evidence(term: str, anchor_text: str) -> dict[str, object]:
        in_vocab: dict[str, int] = {}
        for v in naive_variants(term):
            row = con.execute("SELECT doc FROM temp.vocab WHERE term=?", (v,)).fetchone()
            if row is not None:
                in_vocab[v] = row[0]
        anchor_tokens = set(TOKEN_RE.findall(anchor_text.lower()))
        close = difflib.get_close_matches(term.lower(), sorted(anchor_tokens), n=3, cutoff=0.75)
        return {
            "term": term,
            "variants_in_vocabulary": in_vocab,
            "close_matches_in_anchor": close,
        }

    per_query: dict[str, dict[str, object]] = {}
    class_counts: dict[str, int] = {}
    determinism_failures: list[str] = []

    for qid in sorted(queries):
        text = queries[qid]
        tokens = text.split()
        anchors_r = sorted(p for p, label in qrels.get(qid, {}).items() if label == "R")

        engine_expr = build_fts_query(text)
        and_count = df(engine_expr)
        token_dfs = {t: df(q(t)) for t in tokens}

        killers: list[dict[str, object]] = []
        if and_count == 0:
            for t in tokens:
                kept = [x for x in tokens if x != t]
                rest = df(build_fts_query(" ".join(kept))) if kept else -1
                if rest > 0:
                    killers.append({
                        "token": t,
                        "df": token_dfs[t],
                        "and_without_token": rest,
                        "docs_containing_it": docs_with(q(t)),
                    })

        anchor_evidence: list[dict[str, object]] = []
        for pmid in anchors_r:
            row = con.execute(
                "SELECT title, abstract, mesh_json FROM docs WHERE pmid=?", (pmid,)
            ).fetchone()
            if row is None:
                anchor_evidence.append({"pmid": pmid, "in_corpus": False})
                continue
            found = token_in_anchor(tokens, pmid)
            missing = [t for t in tokens if t not in set(found)]
            full_text = f"{row[0]} {row[1]} {row[2]}"
            reachable = or_reach_anchor(tokens, pmid)
            anchor_evidence.append({
                "pmid": pmid,
                "in_corpus": True,
                "query_tokens_found_in_anchor": found,
                "query_tokens_missing_from_anchor": missing,
                "or_reachable": reachable,
                "or_rank_of_anchor": (
                    anchor_rank_under_or(tokens, pmid) if reachable else 0
                ),
                "variant_evidence_for_missing_tokens": [
                    variant_evidence(t, full_text) for t in missing
                ],
            })

        live = [
            r[0] for r in con.execute(
                "SELECT d.pmid FROM docs_fts JOIN docs AS d ON d.pmid=docs_fts.pmid "
                "WHERE docs_fts MATCH ? ORDER BY bm25(docs_fts), d.pmid LIMIT 100",
                (engine_expr,),
            ).fetchall()
        ]
        if live != baseline_rankings.get(qid, []):
            determinism_failures.append(qid)

        if and_count > 0:
            primary = "non_zero"
        elif killers and any(k["df"] == 0 for k in killers):
            primary = "oov_term_kills_and"
        elif killers:
            primary = "and_intersection_empty"
        else:
            primary = "and_intersection_empty_no_single_killer"
        class_counts[primary] = class_counts.get(primary, 0) + 1

        per_query[qid] = {
            "query_text": text,
            "token_count": len(tokens),
            "engine_fts_expression": engine_expr,
            "and_result_count": and_count,
            "token_df": token_dfs,
            "killers": killers,
            "anchors_r": anchors_r,
            "anchor_evidence": anchor_evidence,
            "primary_class": primary,
            "generic_tokens_df_over_300": [t for t, n in token_dfs.items() if n > 300],
            "phrase_formed_tokens": [t for t in tokens if "-" in t],
        }

    behavior = {
        "tokenizer": "unicode61 default (no stemming, case folding, punctuation split)",
        "vocabulary_terms": con.execute("SELECT COUNT(*) FROM temp.vocab").fetchone()[0],
        "implicit_and": "build_fts_query joins tokens with spaces == implicit FTS5 AND",
        "case_folding_demo": {"df_Do": df(q("Do")), "df_do": df(q("do"))},
        "stemming_demo": {
            "df_corticosteroid": df(q("corticosteroid")),
            "df_corticosteroids": df(q("corticosteroids")),
        },
        "hyphen_phrase_demo": {
            "df_community_acquired_phrase": df(q("community-acquired")),
            "df_community": df(q("community")),
        },
        "bm25_ordering": "bm25() returns negative scores; ORDER BY score ascending = best first",
        "determinism_failures_vs_committed_rankings": determinism_failures,
    }

    (out / "per_query_diagnosis.json").write_text(
        json.dumps(per_query, indent=2, ensure_ascii=False) + "\n"
    )
    (out / "diagnosis_summary.json").write_text(
        json.dumps({"failure_classes": class_counts, "fts5_behavior": behavior}, indent=2) + "\n"
    )
    print(json.dumps(class_counts, indent=2))
    print("determinism failures:", determinism_failures)


if __name__ == "__main__":
    main()
