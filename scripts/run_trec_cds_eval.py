"""Self-contained TREC CDS 2015/2016 evaluation on the judged pool (needs network).

Documents are PubMed title/abstract records for judged PMCIDs, so this is a
condensed-pool measurement and is not comparable with official full-text runs.
"""
from __future__ import annotations

import hashlib
import json
import platform
import shutil
import sqlite3
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from e0_common import load_qrels, load_topics  # noqa: E402
from trec_pmc_ids import load_pmc_to_pmid, remap_qrels  # noqa: E402

from spark import eval_harness, retrieval  # noqa: E402
from spark.ingest import ingest_file  # noqa: E402

NIST = "https://trec.nist.gov/data/clinical/"
FILES = {
    "topics-2015.xml": NIST + "topics-2015-A.xml",
    "topics-2016.xml": NIST + "topics2016.xml",
    "qrels-2015.txt": NIST + "qrels-treceval-2015.txt",
    "qrels-2016.txt": NIST + "qrels-treceval-2016.txt",
    "PMC-ids.csv.gz": "https://ftp.ncbi.nlm.nih.gov/pub/pmc/PMC-ids.csv.gz",
}
EFETCH = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"
BUILDERS = {
    "and": retrieval.build_fts_query,
    "or": retrieval.build_fts_query_relaxed,
    "narrow": retrieval.build_fts_query_narrow,
}


def fetch(url: str, data: bytes | None = None) -> bytes:
    for attempt in range(4):
        try:
            request = urllib.request.Request(url, data, {"User-Agent": "spark-trec-eval"})
            with urllib.request.urlopen(request, timeout=300) as response:
                return response.read()
        except OSError:
            if attempt == 3:
                print(f"failed: {url}", flush=True)
                raise
            time.sleep(10)
    raise AssertionError("unreachable")


def fetch_corpus(pmids: list[str], target: Path) -> None:
    root = ET.Element("PubmedArticleSet")
    for start in range(0, len(pmids), 200):
        body = urllib.parse.urlencode(
            {"db": "pubmed", "retmode": "xml", "id": ",".join(pmids[start : start + 200])}
        ).encode()
        root.extend(ET.fromstring(fetch(EFETCH, body)).findall("PubmedArticle"))
        time.sleep(0.4)
    target.write_bytes(ET.tostring(root, encoding="utf-8"))


def main(out: Path) -> None:
    work = Path("trec-work")
    work.mkdir(exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    input_manifest: dict[str, dict[str, object]] = {}
    archived_inputs = out / "inputs"
    archived_inputs.mkdir(parents=True, exist_ok=True)
    for name, url in FILES.items():
        payload = fetch(url)
        (work / name).write_bytes(payload)
        archived_path = archived_inputs / name
        shutil.copy2(work / name, archived_path)
        input_manifest[name] = {
            "url": url,
            "archive_path": str(archived_path.relative_to(out)),
            "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }
    mapping = load_pmc_to_pmid(work / "PMC-ids.csv.gz")

    years = {}
    report: dict[str, object] = {}
    for year in ("2015", "2016"):
        raw = load_qrels(work / f"qrels-{year}.txt")
        all_topics = load_topics(work / f"topics-{year}.xml")
        topics = [t for t in all_topics if t.get("summary", "").strip()]
        excluded_empty_summary = [
            t["number"] for t in all_topics if not t.get("summary", "").strip()
        ]
        missing_qrels = [t["number"] for t in topics if t["number"] not in raw]
        if missing_qrels:
            raise ValueError(
                f"CDS {year} topics missing qrels: {', '.join(missing_qrels)}"
            )
        raw = {t["number"]: raw[t["number"]] for t in topics}
        qrels, unmapped = remap_qrels(raw, mapping)
        raw_judgments = sum(map(len, raw.values()))
        mapped_judgment_pairs = sum(
            1
            for judged in raw.values()
            for pmcid in judged
            if pmcid in mapping
        )
        mapped_qrel_judgments = sum(map(len, qrels.values()))
        judged_pmids = {pmid for judged in qrels.values() for pmid in judged}
        report[f"cds{year}"] = {
            "official_topics_in_source": len(all_topics),
            "topics_evaluated": len(topics),
            "topics_excluded_empty_summary": excluded_empty_summary,
            "topics": len(topics),
            "raw_judgments": raw_judgments,
            "mapped_judgment_pairs": mapped_judgment_pairs,
            "mapped_qrel_judgments": mapped_qrel_judgments,
            "unmapped_judgments": unmapped,
            "collapsed_duplicate_pmid_judgments": (
                mapped_judgment_pairs - mapped_qrel_judgments
            ),
            "judged_unique_pmids": len(judged_pmids),
        }
        years[year] = (topics, qrels)

    pmids = sorted({p for _, q in years.values() for judged in q.values() for p in judged})
    fetch_corpus(pmids, work / "corpus.xml")
    corpus_bytes = (work / "corpus.xml").read_bytes()
    corpus_archive = out / "corpus.xml"
    shutil.copy2(work / "corpus.xml", corpus_archive)
    report["corpus"] = {
        "requested_unique_pmids": len(pmids),
        "archive_path": corpus_archive.name,
        "bytes": len(corpus_bytes),
        "sha256": hashlib.sha256(corpus_bytes).hexdigest(),
    }
    database = work / "eval.db"
    report["ingest"] = ingest_file(work / "corpus.xml", database)

    connection = sqlite3.connect(database)
    connection.execute(
        "CREATE VIRTUAL TABLE porter USING fts5(pmid UNINDEXED,title,abstract,mesh,"
        "tokenize='porter unicode61')"
    )
    connection.execute("INSERT INTO porter SELECT * FROM docs_fts")
    present = {row[0] for row in connection.execute("SELECT pmid FROM docs")}
    report["docs"] = len(present)

    for year, (topics, qrels) in years.items():
        restricted = {
            t: {p: label for p, label in judged.items() if p in present}
            for t, judged in qrels.items()
        }
        judged_pmids = {pmid for judged in qrels.values() for pmid in judged}
        present_judged_pmids = judged_pmids & present
        report[f"cds{year}"]["judged_unique_pmids_in_corpus"] = len(present_judged_pmids)
        report[f"cds{year}"]["judged_unique_pmids_missing_from_corpus"] = len(
            judged_pmids - present
        )
        report[f"cds{year}"]["judgments_in_corpus"] = sum(map(len, restricted.values()))
        for table in ("docs_fts", "porter"):
            for mode, build in BUILDERS.items():
                rankings = {}
                for topic in topics:
                    rows = connection.execute(
                        f"SELECT pmid FROM {table} WHERE {table} MATCH ? "
                        f"ORDER BY bm25({table}), pmid LIMIT 100",
                        (build(topic["summary"]),),
                    )
                    rankings[topic["number"]] = [row[0] for row in rows]
                metrics = eval_harness.evaluate_trec_run(rankings, restricted)
                summary = {k: v for k, v in metrics.items() if not isinstance(v, dict)}
                summary["topics_with_results"] = sum(bool(v) for v in rankings.values())
                tokenizer = "porter" if table == "porter" else "unicode61"
                report[f"cds{year}"][f"{tokenizer}-{mode}"] = summary
    connection.close()
    report["reproducibility"] = {
        "python": sys.version,
        "platform": platform.platform(),
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "inputs": input_manifest,
        "selection": {
            "topic_inclusion": "all official topics with a non-empty summary",
            "topic_exclusion": "empty summary only; recorded per year",
            "topic_qrels_coverage": "evaluation fails if any included topic lacks qrels",
            "topic_order": "official source order",
            "topic_count_caps": null,
            "ranking_depth": 100,
            "query_builders": sorted(BUILDERS),
            "document_tables": ["docs_fts", "porter"],
        },
    }
    text = json.dumps(report, indent=2, sort_keys=True)
    (out / "summary.json").write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
