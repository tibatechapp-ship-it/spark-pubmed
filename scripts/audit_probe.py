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



# ============================ ROUND 2: adversarial checks ====================
def _xml_multi(pmid, title, abstract):
    return _xml(pmid, title, abstract)


def corpus_mixed(n=300):
    import random as _r
    rng = _r.Random(4242)
    en = ["heart", "failure", "diabetes", "insulin", "cancer", "therapy",
          "kidney", "injury", "sepsis", "stroke", "lung", "fibrosis"]
    ar = ["\u0642\u0644\u0628", "\u0633\u0643\u0631\u064a", "\u0643\u0644\u0649",
          "\u0639\u0644\u0627\u062c", "\u0631\u0626\u0629", "\u0623\u0648\u0631\u0627\u0645"]
    parts = []
    for i in range(1, n + 1):
        if i % 5 == 0:
            title = " ".join(rng.choice(ar) for _ in range(4))
            body = " ".join(rng.choice(ar + en) for _ in range(14))
        else:
            title = " ".join(rng.choice(en) for _ in range(5))
            body = " ".join(rng.choice(en) for _ in range(14))
        parts.append(_xml_multi(i, title, body))
    return ('<?xml version="1.0" encoding="UTF-8"?>\n<PubmedArticleSet>'
            + "".join(parts) + "</PubmedArticleSet>").encode("utf-8")


def seg04():
    """Parity across default (OR-relaxed) and strict AND, incl. Arabic/unicode."""
    from spark.ingest import ingest_file
    from spark.retrieval import search as fts_search
    from spark.segment_index import SegmentIndex, build_segment_index
    # segment_index documents "ranking core only: no MeSH expansion, meta
    # filters or Arabic path"; parity is therefore asserted in-scope only.
    queries = ["heart failure", "diabetes", "cancer therapy insulin", "kidney injury sepsis",
               "the heart of failure", "a cancer", "lung fibrosis therapy", "stroke",
               "heart OR cancer", "therapy treatment", "insulin resistance", "sepsis",
               "fibrosis lung injury", "heart kidney", "cancer stroke therapy"]
    mismatches = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db, src, out = root / "m.db", root / "m.xml", root / "seg"
        src.write_bytes(corpus_mixed())
        ingest_file(src, db)
        build_segment_index(db, out)
        index = SegmentIndex(out)
        try:
            for mode in (None, "and"):
                for q in queries:
                    a = [str(r["pmid"]) for r in fts_search(str(db), q, 25, match_mode=mode)]
                    b = [str(r["pmid"]) for r in index.search(q, 25, match_mode=mode)]
                    if a != b:
                        mismatches.append({"mode": mode or "default", "query": q,
                                           "fts5_top": a[:8], "segment_top": b[:8],
                                           "same_set": set(a) == set(b),
                                           "len_fts": len(a), "len_seg": len(b)})
        finally:
            index.close()
    return {"comparisons": len(queries) * 2, "mismatch_count": len(mismatches),
            "mismatches": mismatches[:12], "_ok": not mismatches}


def evid01():
    """Evidence offsets must index the stored text exactly (unicode-safe)."""
    from spark.ingest import ingest_file
    from spark.provenance import verify_evidence
    from spark.retrieval import fetch_document
    abstract = ("\u0623\u0638\u0647\u0631\u062a \u0627\u0644\u0646\u062a\u0627\u0626\u062c "
                "improvement in cardiac output \u2014 \u062a\u062d\u0633\u0646 \u0645\u0644\u062d\u0648\u0638 "
                "\U0001F600 end.")
    quote = "improvement in cardiac output"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        src, db = root / "u.xml", root / "u.db"
        src.write_bytes(('<?xml version="1.0" encoding="UTF-8"?><PubmedArticleSet>'
                         + _xml(9001, "\u0642\u0644\u0628 study", abstract)
                         + "</PubmedArticleSet>").encode("utf-8"))
        ingest_file(src, db)
        result = verify_evidence(str(db), "9001", quote)
        doc = fetch_document(str(db), "9001")
        stored = doc["abstract"]
        start = result.get("start_offset")
        sliced = stored[start:start + len(quote)] if isinstance(start, int) else None
        return {"quote_found": result.get("quote_found"), "start_offset": start,
                "slice_matches": sliced == quote, "stored_prefix": stored[:40],
                "_ok": bool(result.get("quote_found")) and sliced == quote}


def int03():
    """Coordinator: delete, out-of-order re-apply and gated reinstatement."""
    import dataclasses
    import gzip
    from spark.snapshot_manager import SnapshotStore
    from spark.update_coordinator import run_ingestion

    def write(path, body):
        with gzip.open(path, "wb") as fh:
            fh.write(('<?xml version="1.0"?><PubmedArticleSet>' + body
                      + "</PubmedArticleSet>").encode())
        return path

    def dump(res):
        try:
            return dataclasses.asdict(res)
        except Exception:
            return {k: getattr(res, k) for k in dir(res) if not k.startswith("_")
                    and isinstance(getattr(res, k), (int, str, bool, list, dict))}

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        store = SnapshotStore(root / "store")
        base = write(root / "pubmed26n0001.xml.gz",
                     "".join(_xml(i, f"heart {i}", "cardiac therapy") for i in range(1, 6)))
        first = dump(run_ingestion(store, [base], update_starts={"26": 2}, verify_md5=False))
        upd = write(root / "pubmed26n0002.xml.gz",
                    "<DeleteCitation><PMID>3</PMID></DeleteCitation>"
                    + _xml(6, "kidney 6", "renal therapy"))
        second = dump(run_ingestion(store, [upd], update_starts={"26": 2}, verify_md5=False))
        # out-of-order: re-apply the older baseline after a newer update
        try:
            third = dump(run_ingestion(store, [base], update_starts={"26": 2}, verify_md5=False))
            out_of_order = "accepted"
        except Exception as exc:
            third, out_of_order = {"error": str(exc)[:200]}, "refused"
        # reinstatement of a tombstoned PMID without the explicit gate
        rein = write(root / "pubmed26n0003.xml.gz", _xml(3, "heart 3 again", "cardiac therapy"))
        try:
            dump(run_ingestion(store, [rein], update_starts={"26": 2}, verify_md5=False))
            reinstate_default = "ACCEPTED (defect)"
        except Exception as exc:
            reinstate_default = "refused"
        try:
            gated = dump(run_ingestion(store, [rein], update_starts={"26": 2},
                                       verify_md5=False, allow_reinstate=True))
            reinstate_gated = "accepted"
        except Exception as exc:
            gated, reinstate_gated = {"error": str(exc)[:200]}, "REFUSED (defect)"
        return {"first": first, "second": second, "out_of_order": out_of_order,
                "out_of_order_detail": third, "reinstate_default": reinstate_default,
                "reinstate_gated": reinstate_gated, "gated_detail": gated,
                "_ok": reinstate_default == "refused" and reinstate_gated == "accepted"}


def sec04():
    """Capsule verifier must REPORT tampering and path escapes (report API)."""
    from spark.run_capsule import create_capsule, verify_capsule
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cap_dir = root / "capsule"
        cap_dir.mkdir()
        inside = cap_dir / "source.xml"
        inside.write_bytes(corpus(3))
        outside = root / "outside.bin"
        outside.write_bytes(b"external")
        manifest = cap_dir / "run.capsule.json"
        create_capsule(manifest, inputs=[inside], config={"k": 1}, code_revision="deadbeef")
        clean = verify_capsule(manifest)
        raw = bytearray(inside.read_bytes())
        raw[len(raw) // 2] ^= 0x01  # same-size tamper: must be caught by hash
        inside.write_bytes(raw)
        tampered = verify_capsule(manifest)
        inside.write_bytes(corpus(9))  # size-changing tamper
        resized = verify_capsule(manifest)
        create_capsule(manifest, inputs=[inside, outside], config={"k": 1})
        escaped = verify_capsule(manifest)
        opted_in = verify_capsule(manifest, allow_outside_paths=True)

        def kinds(report):
            return sorted({i.get("status") for i in report.get("issues", [])})

        return {"clean_issues": kinds(clean), "tamper_same_size": kinds(tampered),
                "tamper_resized": kinds(resized), "escape_issues": kinds(escaped),
                "optin_issues": kinds(opted_in),
                "_ok": (not clean.get("issues"))
                       and "hash_mismatch" in kinds(tampered)
                       and bool(kinds(resized))
                       and "path_escape" in kinds(escaped)
                       and not opted_in.get("issues")}



def ar01():
    """Document the segment-index Arabic gap (declared limitation, not parity)."""
    from spark.ingest import ingest_file
    from spark.retrieval import search as fts_search
    from spark.segment_index import SegmentIndex, build_segment_index
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        db, src, out = root / "ar.db", root / "ar.xml", root / "seg"
        src.write_bytes(corpus_mixed())
        ingest_file(src, db)
        build_segment_index(db, out)
        index = SegmentIndex(out)
        try:
            for q in ["\u0642\u0644\u0628 \u0639\u0644\u0627\u062c",
                      "\u0633\u0643\u0631\u064a",
                      "\u0643\u0644\u0649 \u0631\u0626\u0629"]:
                a = [str(r["pmid"]) for r in fts_search(str(db), q, 25)]
                b = [str(r["pmid"]) for r in index.search(q, 25)]
                rows.append({"query": q, "fts5_hits": len(a), "segment_hits": len(b),
                             "identical_order": a == b,
                             "set_overlap": len(set(a) & set(b))})
        finally:
            index.close()
    return {"arabic_queries": rows,
            "note": "segment_index declares no Arabic path; FTS5 uses a normalized "
                    "Arabic shadow index. Any engine switch must preserve the Arabic path."}


def perf02():
    from spark.ingest import ingest_file
    from spark.retrieval import search
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        src, db = root / "big.xml", root / "big.db"
        src.write_bytes(corpus_mixed(2000))
        t0 = time.perf_counter()
        stats = ingest_file(src, db)
        ingest_s = time.perf_counter() - t0
        lat = []
        for q in ["heart failure", "\u0642\u0644\u0628 \u0639\u0644\u0627\u062c",
                  "kidney injury", "cancer therapy"] * 8:
            t = time.perf_counter()
            search(str(db), q, 50)
            lat.append((time.perf_counter() - t) * 1000)
        lat.sort()
        return {"docs": 2000, "imported": stats.get("imported"),
                "ingest_seconds": round(ingest_s, 3),
                "docs_per_second": round(2000 / ingest_s, 1),
                "db_bytes": db.stat().st_size,
                "bytes_per_doc": round(db.stat().st_size / 2000, 1),
                "query_ms_p50": round(lat[len(lat) // 2], 3),
                "query_ms_p95": round(lat[int(len(lat) * 0.95)], 3)}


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
        ("SEG-04", "Parity: default OR + AND, Arabic/unicode, generic words", seg04),
        ("EVID-01", "Evidence offsets are unicode-exact against stored text", evid01),
        ("INT-03", "Coordinator delete / out-of-order / gated reinstatement", int03),
        ("SEC-04", "Capsule refuses outside paths and detects tampering", sec04),
        ("AR-01", "Arabic capability gap between FTS5 and segment index", ar01),
        ("PERF-02", "2000-document ingest and query benchmark", perf02),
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
