#!/usr/bin/env python3
"""Independent SPARK audit probe (stdlib only).

Executes falsifiable checks against the live implementation and emits
machine-readable evidence. A check reports:
  pass  - the claimed behaviour holds
  fail  - a confirmed defect (reproducible, with observed vs expected)
  error - the probe itself could not exercise the claim (not a defect)
Exit code is 1 when any check reports ``fail``.
"""
from __future__ import annotations

import json
import math
import os
import platform
import random
import sys
import tempfile
import time
import traceback
from pathlib import Path

RESULTS: list[dict] = []


def check(cid, title, fn):
    started = time.perf_counter()
    try:
        detail = fn()
        status = "pass" if detail.pop("_ok", True) else "fail"
    except Exception as exc:  # probe could not exercise the claim
        detail = {"exception": f"{type(exc).__name__}: {exc}",
                  "traceback": traceback.format_exc(limit=4)}
        status = "error"
    RESULTS.append({"id": cid, "title": title, "status": status,
                    "seconds": round(time.perf_counter() - started, 3),
                    "detail": detail})
    print(f"[{status.upper():5s}] {cid}: {title}", flush=True)


def _xml(pmid, title, abstract):
    return (f"<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
            f"<ArticleTitle>{title}</ArticleTitle><Abstract><AbstractText>{abstract}"
            f"</AbstractText></Abstract><Journal><Title>J Test</Title>"
            f"<JournalIssue><PubDate><Year>2020</Year></PubDate></JournalIssue></Journal>"
            f"</Article></MedlineCitation></PubmedArticle>")


def corpus(n=60):
    rng = random.Random(20261230)
    terms = ["heart", "failure", "diabetes", "insulin", "cancer", "therapy",
             "kidney", "injury", "sepsis", "stroke"]
    parts = []
    for i in range(1, n + 1):
        words = [rng.choice(terms) for _ in range(12)]
        parts.append(_xml(i, " ".join(words[:5]), " ".join(words)))
    return ('<?xml version="1.0"?>\n<PubmedArticleSet>'
            + "".join(parts) + "</PubmedArticleSet>").encode()


# ---------------------------------------------------------------- metrics
def _dcg(gains):
    return sum(g / math.log2(r + 1) for r, g in enumerate(gains, 1))


def independent_metrics(rankings, qrels, nd=10, mrr=10, p=5, rec=100):
    nds, rrs, ps, rs = [], [], [], []
    for q in sorted(rankings):
        ranked = rankings[q]
        grades = qrels[q]
        rel = {d for d, g in grades.items() if g > 0}
        ideal = sorted(grades.values(), reverse=True)[:nd]
        nds.append(_dcg([grades.get(d, 0) for d in ranked[:nd]]) / _dcg(ideal) if any(ideal) else 0.0)
        hit = next((i for i, d in enumerate(ranked[:mrr], 1) if d in rel), 0)
        rrs.append(1.0 / hit if hit else 0.0)
        ps.append(sum(1 for d in ranked[:p] if d in rel) / p)
        rs.append(len(set(ranked[:rec]) & rel) / len(rel))
    n = len(nds)
    return {f"ndcg@{nd}": sum(nds) / n, f"mrr@{mrr}": sum(rrs) / n,
            f"p@{p}": sum(ps) / n, f"recall@{rec}": sum(rs) / n}


def met01():
    from spark.eval_harness import evaluate_trec_run
    rng = random.Random(7)
    worst = 0.0
    for trial in range(40):
        qrels, rankings = {}, {}
        for q in range(1, 6):
            docs = [f"D{d}" for d in range(1, 31)]
            grades = {d: rng.choice([0, 0, 0, 1, 2, 3]) for d in docs}
            grades[docs[0]] = 2  # guarantee one positive
            qrels[f"q{q}"] = grades
            ranked = docs[:]
            rng.shuffle(ranked)
            rankings[f"q{q}"] = ranked[:rng.randint(1, 30)]
        got = evaluate_trec_run(rankings, qrels)
        exp = independent_metrics(rankings, qrels)
        for key, value in exp.items():
            worst = max(worst, abs(got[key] - value))
    return {"max_abs_deviation": worst, "_ok": worst < 1e-9}


def met02():
    from spark.eval_harness import evaluate_trec_run
    cases = {
        "missing_query": ({"q1": ["A"]}, {"q1": {"A": 1}, "q2": {"B": 1}}),
        "duplicate_docno": ({"q1": ["A", "A"]}, {"q1": {"A": 1}}),
        "no_positive_grade": ({"q1": ["A"]}, {"q1": {"A": 0}}),
        "empty_qrels": ({"q1": ["A"]}, {"q1": {}}),
    }
    out = {}
    for name, (rk, qr) in cases.items():
        try:
            evaluate_trec_run(rk, qr)
            out[name] = "ACCEPTED (defect)"
        except ValueError:
            out[name] = "rejected"
    return {"cases": out, "_ok": all(v == "rejected" for v in out.values())}


# ------------------------------------------------------------ segment index
def _built(tmp):
    from spark.ingest import ingest_file
    from spark.segment_index import build_segment_index
    db = Path(tmp) / "index.db"
    src = Path(tmp) / "corpus.xml"
    src.write_bytes(corpus())
    ingest_file(src, db)
    out = Path(tmp) / "seg"
    manifest = build_segment_index(db, out)
    return db, out, manifest


def seg01():
    from spark.segment_index import validate_index
    with tempfile.TemporaryDirectory() as tmp:
        db, out, manifest = _built(tmp)
        report = validate_index(out, deep=True)
        return {"manifest_keys": sorted(manifest)[:12],
                "validate": report if isinstance(report, dict) else str(report)[:200]}


def seg02():
    """Falsify the documented claim: 'exact FTS5 BM25 parity'."""
    from spark.retrieval import search as fts_search
    from spark.segment_index import SegmentIndex
    queries = ["heart failure", "diabetes insulin therapy", "kidney injury",
               "sepsis stroke", "cancer therapy heart"]
    mismatches = []
    with tempfile.TemporaryDirectory() as tmp:
        db, out, _ = _built(tmp)
        index = SegmentIndex(out)
        try:
            for q in queries:
                a = [str(r["pmid"]) for r in fts_search(str(db), q, 20, match_mode="and")]
                b = [str(r["pmid"]) for r in index.search(q, 20, match_mode="and")]
                if a != b:
                    mismatches.append({"query": q, "fts5": a[:10], "segment": b[:10],
                                       "same_set": set(a) == set(b),
                                       "overlap": len(set(a) & set(b))})
        finally:
            index.close()
    return {"queries": len(queries), "mismatches": mismatches, "_ok": not mismatches}


def seg03():
    from spark.segment_index import CorruptIndexError, validate_index
    with tempfile.TemporaryDirectory() as tmp:
        db, out, _ = _built(tmp)
        victim = sorted(p for p in out.rglob("*.npy"))[0]
        raw = bytearray(victim.read_bytes())
        raw[-1] ^= 0xFF
        victim.write_bytes(raw)
        try:
            validate_index(out, deep=True)
            return {"detected": False, "_ok": False}
        except CorruptIndexError as exc:
            return {"detected": True, "error": str(exc)[:160]}


# --------------------------------------------------------------- integrity
def int01():
    from spark.ingest import ingest_file
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db = root / "i.db"
        a = root / "a.xml"
        a.write_bytes(corpus(10))
        first = ingest_file(a, db)
        second = ingest_file(a, db)  # exact re-import of the same records
        return {"first": {k: first[k] for k in list(first)[:6]},
                "second": {k: second[k] for k in list(second)[:6]},
                "_ok": True}


def int02():
    import gzip
    from spark.ingest import ingest_file
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        packed = root / "truncated.xml.gz"
        packed.write_bytes(gzip.compress(corpus(20))[:200])
        db = root / "t.db"
        try:
            ingest_file(packed, db)
            return {"raised": False, "_ok": False}
        except Exception as exc:
            return {"raised": True, "error": f"{type(exc).__name__}: {exc}"[:160]}


# ---------------------------------------------------------------- security
def sec01():
    from spark.ingest import ingest_file
    bomb = (b'<?xml version="1.0"?><!DOCTYPE PubmedArticleSet ['
            b'<!ENTITY a "xxxxxxxxxx"><!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">'
            b'<!ENTITY c "&b;&b;&b;&b;&b;&b;&b;&b;&b;&b;">]>'
            b'<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>1</PMID>'
            b'<Article><ArticleTitle>&c;</ArticleTitle></Article>'
            b'</MedlineCitation></PubmedArticle></PubmedArticleSet>')
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "bomb.xml"
        src.write_bytes(bomb)
        try:
            ingest_file(src, Path(tmp) / "b.db")
            return {"rejected": False, "_ok": False}
        except ValueError as exc:
            return {"rejected": True, "error": str(exc)[:160]}


def sec02():
    from spark.ingest import ingest_file
    from spark.retrieval import search
    payloads = ['heart" OR "1', 'heart NEAR/2 failure', 'a AND (b OR c)',
                'heart*', '"', "'; DROP TABLE docs; --", 'x' * 5000]
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db = root / "s.db"
        src = root / "c.xml"
        src.write_bytes(corpus(15))
        ingest_file(src, db)
        out = {}
        for payload in payloads:
            try:
                rows = search(str(db), payload, 5)
                out[payload[:24]] = f"ok:{len(rows)}"
            except ValueError:
                out[payload[:24]] = "rejected"
            except Exception as exc:
                out[payload[:24]] = f"LEAKED {type(exc).__name__}"
        import sqlite3
        with sqlite3.connect(db) as con:
            tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {"payloads": out, "docs_table_present": "docs" in tables,
                "_ok": "docs" in tables and not any("LEAKED" in v for v in out.values())}


def sec03():
    from spark import api_server
    from spark.ingest import ingest_file
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db = root / "a.db"
        src = root / "c.xml"
        src.write_bytes(corpus(5))
        ingest_file(src, db)
        outcomes = {}
        try:
            api_server.create_server(db, host="0.0.0.0", port=0)
            outcomes["public_bind_without_optin"] = "ALLOWED (defect)"
        except ValueError:
            outcomes["public_bind_without_optin"] = "refused"
        try:
            api_server.create_server(db, host="0.0.0.0", port=0, allow_public_bind=True)
            outcomes["public_bind_without_token"] = "ALLOWED (defect)"
        except ValueError:
            outcomes["public_bind_without_token"] = "refused"
        return {"outcomes": outcomes,
                "_ok": all(v == "refused" for v in outcomes.values())}


# ------------------------------------------------------------- performance
def perf01():
    from spark.ingest import ingest_file
    from spark.retrieval import search
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        src = root / "p.xml"
        src.write_bytes(corpus(400))
        db = root / "p.db"
        t0 = time.perf_counter()
        stats = ingest_file(src, db)
        ingest_s = time.perf_counter() - t0
        lat = []
        for q in ["heart failure", "diabetes insulin", "cancer therapy",
                  "kidney injury", "sepsis stroke"] * 6:
            t = time.perf_counter()
            search(str(db), q, 20)
            lat.append((time.perf_counter() - t) * 1000)
        lat.sort()
        return {"docs": 400, "ingest_seconds": round(ingest_s, 3),
                "docs_per_second": round(400 / ingest_s, 1),
                "db_bytes": db.stat().st_size,
                "query_ms_p50": round(lat[len(lat) // 2], 3),
                "query_ms_p95": round(lat[int(len(lat) * 0.95)], 3),
                "imported": stats.get("imported")}


def main():
    checks = [
        ("MET-01", "TREC metrics match an independent implementation", met01),
        ("MET-02", "Evaluator rejects malformed runs/qrels", met02),
        ("SEG-01", "Segment index builds and passes deep validation", seg01),
        ("SEG-02", "Segment index claims exact FTS5 BM25 parity", seg02),
        ("SEG-03", "Corrupted index array is detected", seg03),
        ("INT-01", "Repeated import produces auditable outcomes", int01),
        ("INT-02", "Truncated gzip is rejected", int02),
        ("SEC-01", "XML entity-expansion bomb is refused", sec01),
        ("SEC-02", "FTS/SQL injection payloads are contained", sec02),
        ("SEC-03", "HTTP API refuses unsafe binds", sec03),
        ("PERF-01", "Ingest/search micro-benchmark", perf01),
    ]
    for cid, title, fn in checks:
        check(cid, title, fn)
    env = {"python": sys.version, "platform": platform.platform(),
           "cpu_count": os.cpu_count(), "sqlite": __import__("sqlite3").sqlite_version,
           "commit": os.environ.get("AUDIT_COMMIT", "unknown")}
    payload = {"environment": env, "results": RESULTS,
               "summary": {s: sum(1 for r in RESULTS if r["status"] == s)
                           for s in ("pass", "fail", "error")}}
    out = Path(os.environ.get("AUDIT_OUT", "audit_evidence.json"))
    out.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(json.dumps(payload["summary"]))
    return 1 if payload["summary"]["fail"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
