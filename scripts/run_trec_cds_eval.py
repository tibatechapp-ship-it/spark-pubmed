"""Self-contained TREC CDS 2015/2016 evaluation on the judged pool (needs network).

Documents are PubMed title/abstract records for judged PMCIDs, so this is a
condensed-pool measurement and is not comparable with official full-text runs.
"""
from __future__ import annotations

import json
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
    for name, url in FILES.items():
        (work / name).write_bytes(fetch(url))
    mapping = load_pmc_to_pmid(work / "PMC-ids.csv.gz")

    years = {}
    report: dict[str, object] = {}
    for year in ("2015", "2016"):
        raw = load_qrels(work / f"qrels-{year}.txt")
        topics = [
            t for t in load_topics(work / f"topics-{year}.xml")
            if len(t.get("summary", "").split()) <= 64
        ][: 30 if year == "2015" else 20]
        raw = {t["number"]: raw[t["number"]] for t in topics}
        qrels, unmapped = remap_qrels(raw, mapping)
        report[f"cds{year}"] = {
            "topics": len(topics),
            "judgments": sum(map(len, raw.values())),
            "without_pmid": unmapped,
        }
        years[year] = (topics, qrels)

    pmids = sorted({p for _, q in years.values() for judged in q.values() for p in judged})
    fetch_corpus(pmids, work / "corpus.xml")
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
    text = json.dumps(report, indent=2)
    (out / "summary.json").write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
