"""Build the FULL-JUDGED E0 corpus: every PMID judged (0/1/2) for the 50 E0
topics in the official TREC qrels, fetched as real PubMed records.

This is evaluation TOOLING (SPARK itself stays metadata-only). Compared with
the e0-sample corpus, this variant removes the N_CAP: the corpus contains the
complete judged pool for all 50 topics, so recall is measured against every
official relevant judgment with no sampling distortion.

Outputs:
  e0-build/corpus-fulljudged/batches/pubmed97nNNNN.xml.gz   (fetch batches)
  e0-build/corpus-fulljudged/ingest/pubmed97nNNNN.xml.gz    (2,000-doc ingest files)
  docs/e0/results/e0-fulljudged-2026-12-26/qrels-*.txt      (fetched-restricted)
  e0-build/corpus-fulljudged-manifest.json                  (idempotent plan)

Idempotent and manifest-based, like the sample builder.
"""
from __future__ import annotations

import gzip
import json
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

sys.path.insert(0, "/home/z/my-project/scripts")

from e0_common import (  # noqa: E402
    BUILD,
    load_qrels,
    select_pmids,
    select_topics_2015,
    select_topics_2016,
)
from trec_pmc_ids import load_pmc_to_pmid, remap_qrels  # noqa: E402

ROOT = BUILD / "corpus-fulljudged"
BATCH_DIR = ROOT / "batches"
INGEST_DIR = ROOT / "ingest"
MANIFEST = BUILD / "corpus-fulljudged-manifest.json"
ARTIFACTS = BUILD.parent / "spark-pubmed" / "docs/e0/results/e0-fulljudged-2026-12-26"
FETCH_BATCH = 400
INGEST_DOCS_PER_FILE = 2000
EFETCH_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"
REQUEST_INTERVAL = 0.45
TAG_RELEASE = "97"


def fetch_batch(pmid_batch: list[str], attempt: int = 0) -> bytes:
    from spark.http_safe import safe_open

    params = urllib.parse.urlencode({
        "db": "pubmed", "id": ",".join(pmid_batch),
        "retmode": "xml", "rettype": "abstract",
        "tool": "spark-e0-fulljudged-corpus",
    })
    url = f"{EFETCH_URL}?{params}"
    try:
        with safe_open(
            url,
            trusted_host="eutils.ncbi.nlm.nih.gov",
            timeout=180,
            headers={"User-Agent": "spark-e0-fulljudged-corpus/1.0"},
        ) as response:
            return response.read()
    except OSError as exc:
        if attempt >= 2:
            raise
        print(f"  batch fetch failed ({exc}); retrying", flush=True)
        time.sleep(5.0)
        return fetch_batch(pmid_batch, attempt + 1)


def iter_articles_from_batch(xml_bytes: bytes) -> tuple[list[ET.Element], list[str], list[str]]:
    """Return (valid_articles, fetched_pmids, dropped_pmids) using SPARK's parser."""
    from io import BytesIO

    from spark_ingest_helper import validate_article

    fetched: list[str] = []
    dropped: list[str] = []
    kept: list[ET.Element] = []
    import io

    from spark import xml_guard

    root = ET.parse(xml_guard.guard(io.BytesIO(xml_bytes))).getroot()
    for article in root.iter("PubmedArticle"):
        pmid, valid = validate_article(article)
        if valid and pmid is not None:
            fetched.append(pmid)
            kept.append(article)
        else:
            dropped.append(pmid or "?")
    del BytesIO
    return kept, fetched, dropped


def main() -> int:
    BATCH_DIR.mkdir(parents=True, exist_ok=True)
    INGEST_DIR.mkdir(parents=True, exist_ok=True)
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    qrels_2015 = load_qrels(BUILD / "qrels-2015.txt")
    qrels_2016 = load_qrels(BUILD / "qrels-2016.txt")
    mapping = load_pmc_to_pmid(BUILD / "PMC-ids.csv.gz")
    qrels_2015, unmapped_2015 = remap_qrels(qrels_2015, mapping)
    qrels_2016, unmapped_2016 = remap_qrels(qrels_2016, mapping)
    print(f"judgments without PMID: 2015={unmapped_2015} 2016={unmapped_2016}", flush=True)
    topics_2015 = [t["number"] for t in select_topics_2015()]
    topics_2016 = [t["number"] for t in select_topics_2016()]

    ordered: list[str] = []
    seen: set[str] = set()
    for qrels, topics in ((qrels_2015, topics_2015), (qrels_2016, topics_2016)):
        for pmid in select_pmids(qrels, topics, n_cap=None):
            if pmid not in seen:
                seen.add(pmid)
                ordered.append(pmid)
    print(f"full judged pool: {len(ordered)} unique PMIDs", flush=True)

    manifest: dict[str, object] = {}
    if MANIFEST.is_file():
        try:
            manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            manifest = {}
    previous: dict[str, list[str]] = manifest.get("batches", {})  # type: ignore[assignment]

    batches: dict[str, list[str]] = {}
    for start in range(0, len(ordered), FETCH_BATCH):
        index = start // FETCH_BATCH + 1
        batches[f"pubmed{TAG_RELEASE}f{index:04d}.xml.gz"] = ordered[start : start + FETCH_BATCH]

    fetched_pmids: set[str] = set()
    report: dict[str, object] = {"reused": 0, "fetched": 0, "dropped": []}
    for name, planned in batches.items():
        batch_file = BATCH_DIR / name
        if previous.get(name) == planned and batch_file.is_file():
            with gzip.open(batch_file, "rb") as stream:
                _kept, fetched, _dropped = iter_articles_from_batch(stream.read())
            fetched_pmids.update(fetched)
            report["reused"] = int(report["reused"]) + 1  # type: ignore[operator]
            print(f"{name}: reused ({len(fetched)})", flush=True)
            continue
        raw = fetch_batch(planned)
        kept, fetched, dropped = iter_articles_from_batch(raw)
        root = ET.Element("PubmedArticleSet")
        for element in kept:
            root.append(element)
        with gzip.open(batch_file, "wb") as stream:
            stream.write(
                b'<?xml version="1.0" encoding="UTF-8"?>\n'
                + ET.tostring(root, encoding="utf-8")
            )
        fetched_pmids.update(fetched)
        report["fetched"] = int(report["fetched"]) + 1  # type: ignore[operator]
        if dropped:
            report["dropped"].extend(dropped)
        print(f"{name}: fetched={len(planned)} valid={len(fetched)} dropped={len(dropped)}", flush=True)
        time.sleep(REQUEST_INTERVAL)

    MANIFEST.write_text(json.dumps({"plan_total": len(ordered), "batches": batches}), encoding="utf-8")

    # Concatenate fetch batches into bounded ingest files (release 97, contiguous).
    batch_files = [BATCH_DIR / name for name in batches]
    ingest_index = 0
    article_buffer: list[ET.Element] = []
    ingest_files: list[str] = []
    for batch_file in batch_files:
        with gzip.open(batch_file, "rb") as stream:
            kept, _fetched, _dropped = iter_articles_from_batch(stream.read())
        article_buffer.extend(kept)
        while len(article_buffer) >= INGEST_DOCS_PER_FILE:
            ingest_index += 1
            _write_ingest_file(ingest_index, article_buffer[:INGEST_DOCS_PER_FILE])
            ingest_files.append(f"pubmed{TAG_RELEASE}n{ingest_index:04d}.xml.gz")
            article_buffer = article_buffer[INGEST_DOCS_PER_FILE:]
    if article_buffer:
        ingest_index += 1
        _write_ingest_file(ingest_index, article_buffer)
        ingest_files.append(f"pubmed{TAG_RELEASE}n{ingest_index:04d}.xml.gz")
    print(f"ingest files written: {len(ingest_files)}", flush=True)

    # qrels restricted to actually fetched PMIDs
    for name, qrels, topics in (
        ("cds2015", qrels_2015, topics_2015),
        ("cds2016", qrels_2016, topics_2016),
    ):
        lines: list[str] = []
        kept_judgments = 0
        dropped_judgments = 0
        for topic_id in topics:
            for pmid, label in sorted(qrels.get(topic_id, {}).items()):
                if pmid in fetched_pmids:
                    lines.append(f"{topic_id} 0 {pmid} {label}")
                    kept_judgments += 1
                else:
                    dropped_judgments += 1
        target = ARTIFACTS / f"qrels-{name}-fulljudged.txt"
        target.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
        print(f"{name}: qrels kept={kept_judgments} dropped={dropped_judgments}", flush=True)
        report[f"qrels_{name}_kept"] = kept_judgments
        report[f"qrels_{name}_dropped"] = dropped_judgments

    report["fetched_unique"] = len(fetched_pmids)
    report["ingest_files"] = ingest_files
    (BUILD / "corpus-fulljudged-report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"full-judged corpus build complete: {len(ingest_files)} ingest files", flush=True)
    return 0


def _write_ingest_file(index: int, articles: list[ET.Element]) -> None:
    root = ET.Element("PubmedArticleSet")
    for element in articles:
        root.append(element)
    target = INGEST_DIR / f"pubmed{TAG_RELEASE}n{index:04d}.xml.gz"
    with gzip.open(target, "wb") as stream:
        stream.write(
            b'<?xml version="1.0" encoding="UTF-8"?>\n'
            + ET.tostring(root, encoding="utf-8")
        )


if __name__ == "__main__":
    sys.exit(main())
