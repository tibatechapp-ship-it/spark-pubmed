"""Fetch the full-judged E0 corpus (46,336 PMIDs) from PubMed E-utilities.

Source of truth for the PMID list: the two committed, fetched-restricted
qrels files under docs/e0/results/e0-fulljudged-2026-12-26/. This mirrors the
repo's own build_e0_fulljudged_corpus.py conventions (batch size 400, 0.45s
interval, same tool tag) but sources PMIDs directly from the committed qrels,
because the original e0-build working directory is not part of the repo.

Outputs (outside the repo, under /home/z/my-project/e0-build/):
  corpus-fulljudged/batches/raw-NNNN.xml.gz     raw efetch responses
  corpus-fulljudged/ingest/pubmed97nNNNN.xml.gz 2000-doc ingest files
  corpus-fulljudged-manifest.json               idempotent plan + counts
"""
from __future__ import annotations

import gzip
import json
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

REPO = Path("/home/z/my-project/spark-pubmed")
BUILD = Path("/home/z/my-project/e0-build")
ROOT = BUILD / "corpus-fulljudged"
BATCH_DIR = ROOT / "batches"
INGEST_DIR = ROOT / "ingest"
MANIFEST = BUILD / "corpus-fulljudged-manifest.json"
ARTIFACTS = REPO / "docs/e0/results/e0-fulljudged-2026-12-26"
FETCH_BATCH = 400
INGEST_DOCS_PER_FILE = 2000
EFETCH_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"
REQUEST_INTERVAL = 0.45
TAG_RELEASE = "97"

sys.path.insert(0, "/home/z/my-project/spark-pubmed/scripts")
sys.path.insert(0, "/home/z/my-project/spark-pubmed/src")


def judged_pmids() -> list[str]:
    pmids: set[str] = set()
    for name in ("qrels-cds2015-fulljudged.txt", "qrels-cds2016-fulljudged.txt"):
        for line in (ARTIFACTS / name).read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if len(parts) == 4 and parts[2].isdigit():
                pmids.add(parts[2])
    return sorted(pmids, key=int)


def fetch_batch(pmid_batch: list[str], attempt: int = 0) -> bytes:
    params = urllib.parse.urlencode({
        "db": "pubmed", "id": ",".join(pmid_batch),
        "retmode": "xml", "rettype": "abstract",
        "tool": "spark-e0-fulljudged-corpus",
    }).encode()
    request = urllib.request.Request(
        EFETCH_URL, data=params, headers={"User-Agent": "spark-e0-fulljudged-corpus/1.0"}
    )
    try:
        with urllib.request.urlopen(request, timeout=180) as response:
            return response.read()
    except Exception as exc:  # network flakiness: retry with backoff
        if attempt >= 4:
            raise
        print(f"  batch fetch failed ({exc}); retrying", flush=True)
        time.sleep(8.0 * (attempt + 1))
        return fetch_batch(pmid_batch, attempt + 1)


def main() -> int:
    BATCH_DIR.mkdir(parents=True, exist_ok=True)
    INGEST_DIR.mkdir(parents=True, exist_ok=True)
    from spark.ingest import _record

    pmids = judged_pmids()
    print(f"judged pmids: {len(pmids)}", flush=True)

    fetched: dict[str, int] = {}
    raw_files: list[Path] = []
    total_batches = (len(pmids) + FETCH_BATCH - 1) // FETCH_BATCH
    kept_articles: list[ET.Element] = []
    ingest_files: list[dict] = []
    missing: list[str] = []

    def flush_ingest_file() -> None:
        if not kept_articles:
            return
        file_index = len(ingest_files) + 1
        target = INGEST_DIR / f"pubmed{TAG_RELEASE}n{file_index:04d}.xml.gz"
        with gzip.open(target, "wt", encoding="utf-8", compresslevel=6) as stream:
            stream.write('<?xml version="1.0" encoding="UTF-8"?>\n<PubmedArticleSet>\n')
            for article in kept_articles:
                stream.write(ET.tostring(article, encoding="unicode"))
                stream.write("\n")
            stream.write("</PubmedArticleSet>\n")
        ingest_files.append({
            "file": target.name, "docs": len(kept_articles),
            "batch_range": [kept_articles[0].findtext(".//PMID"), kept_articles[-1].findtext(".//PMID")],
        })
        print(f"  wrote {target.name}: {len(kept_articles)} docs", flush=True)
        kept_articles.clear()

    for batch_index in range(total_batches):
        batch = pmids[batch_index * FETCH_BATCH:(batch_index + 1) * FETCH_BATCH]
        raw_path = BATCH_DIR / f"raw-{batch_index + 1:04d}.xml.gz"
        if raw_path.is_file() and raw_path.stat().st_size > 0:
            xml_bytes = gzip.open(raw_path, "rb").read()
        else:
            xml_bytes = fetch_batch(batch)
            with gzip.open(raw_path, "wb", compresslevel=6) as stream:
                stream.write(xml_bytes)
            time.sleep(REQUEST_INTERVAL)
        raw_files.append(raw_path)
        root = ET.fromstring(xml_bytes)
        seen: set[str] = set()
        for article in root.iter("PubmedArticle"):
            record = _record(article)
            if record is None:
                continue
            pmid = str(record["pmid"])
            if pmid in seen:
                continue
            seen.add(pmid)
            fetched[pmid] = fetched.get(pmid, 0) + 1
            kept_articles.append(article)
            if len(kept_articles) >= INGEST_DOCS_PER_FILE:
                flush_ingest_file()
        got = set(fetched)
        missing_now = [p for p in batch if p not in got]
        missing.extend(missing_now)
        print(f"batch {batch_index + 1}/{total_batches}: asked {len(batch)} "
              f"got {len(seen)} (cumulative {len(fetched)})", flush=True)
    flush_ingest_file()

    manifest = {
        "source": "committed qrels docs/e0/results/e0-fulljudged-2026-12-26/",
        "requested_pmids": len(pmids),
        "fetched_valid": len(fetched),
        "missing_after_fetch": len(missing),
        "missing_sample": missing[:20],
        "ingest_files": ingest_files,
        "raw_batches": len(raw_files),
        "tag_release": TAG_RELEASE,
    }
    MANIFEST.write_text(json.dumps(manifest, indent=2))
    print(f"DONE fetched={len(fetched)} missing={len(missing)} files={len(ingest_files)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
