"""Streaming PubMed XML ingestion using the Python standard library."""
from __future__ import annotations

import gzip
import hashlib
import json
import sqlite3
import xml.etree.ElementTree as ET
from pathlib import Path
from collections.abc import Iterator
from typing import BinaryIO


def _open_xml(path: Path) -> BinaryIO:
    return gzip.open(path, "rb") if path.suffix.lower() == ".gz" else path.open("rb")


def _text(node: ET.Element | None) -> str:
    if node is None:
        return ""
    return " ".join("".join(node.itertext()).split())


def _record(article: ET.Element) -> dict[str, object] | None:
    medline = article.find("MedlineCitation")
    citation = medline.find("Article") if medline is not None else None
    pmid_node = medline.find("PMID") if medline is not None else None
    pmid = _text(pmid_node)
    if not pmid or citation is None:
        return None

    title = _text(citation.find("ArticleTitle"))
    abstract = " ".join(
        filter(None, (_text(x) for x in citation.findall("Abstract/AbstractText")))
    )
    ids: dict[str, str] = {}
    for item in article.findall(".//PubmedData/ArticleIdList/ArticleId"):
        kind = item.attrib.get("IdType", "").lower()
        value = _text(item)
        if kind and value:
            ids[kind] = value
    mesh = [
        _text(x.find("DescriptorName"))
        for x in article.findall(".//MeshHeading")
        if x.find("DescriptorName") is not None
    ]
    return {
        "pmid": pmid,
        "title": title,
        "abstract": abstract,
        "doi": ids.get("doi", ""),
        "pmcid": ids.get("pmc", ""),
        "mesh": mesh,
    }


def iter_pubmed_records(path: str | Path) -> Iterator[dict[str, object]]:
    """Yield normalized records with memory bounded to one PubMed article."""
    source = Path(path)
    stack: list[ET.Element] = []
    with _open_xml(source) as stream:
        for event, element in ET.iterparse(stream, events=("start", "end")):
            if event == "start":
                stack.append(element)
                continue
            if element.tag == "PubmedArticle":
                record = _record(element)
                if len(stack) > 1:
                    stack[-2].remove(element)
                element.clear()
                stack.pop()
                if record is not None:
                    yield record
                continue
            stack.pop()


def initialize_database(connection: sqlite3.Connection) -> None:
    """Create the durable document, metadata and full-text schema."""
    connection.executescript(
        """
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS docs (
            pmid TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            abstract TEXT NOT NULL,
            doi TEXT NOT NULL DEFAULT '',
            pmcid TEXT NOT NULL DEFAULT '',
            mesh_json TEXT NOT NULL DEFAULT '[]',
            content_sha256 TEXT NOT NULL
        );
        CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts USING fts5(
            pmid UNINDEXED, title, abstract, mesh
        );
        """
    )


def ingest_file(path: str | Path, database: str | Path) -> dict[str, int]:
    """Import one PubMed baseline/update XML file transactionally.

    Empty inputs are rejected so a wrong path, empty archive or invalid feed
    cannot be mistaken for a successful corpus import.
    """
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(source)
    db = Path(database)
    db.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db)
    imported = skipped = parsed = 0
    try:
        initialize_database(connection)
        with connection:
            for record in iter_pubmed_records(source):
                parsed += 1
                title = str(record["title"])
                abstract = str(record["abstract"])
                if not title and not abstract:
                    skipped += 1
                    continue
                mesh = list(record["mesh"])
                payload = json.dumps(
                    [record["pmid"], title, abstract, record["doi"], record["pmcid"], mesh],
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode()
                digest = hashlib.sha256(payload).hexdigest()
                connection.execute(
                    """INSERT INTO docs VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(pmid) DO UPDATE SET
                    title=excluded.title, abstract=excluded.abstract, doi=excluded.doi,
                    pmcid=excluded.pmcid, mesh_json=excluded.mesh_json,
                    content_sha256=excluded.content_sha256""",
                    (record["pmid"], title, abstract, record["doi"], record["pmcid"],
                     json.dumps(mesh, ensure_ascii=False), digest),
                )
                connection.execute("DELETE FROM docs_fts WHERE pmid=?", (record["pmid"],))
                connection.execute(
                    "INSERT INTO docs_fts(pmid,title,abstract,mesh) VALUES(?,?,?,?)",
                    (record["pmid"], title, abstract, " ".join(mesh)),
                )
                imported += 1
            if parsed == 0:
                raise ValueError(f"No PubMedArticle records found in {source}")
    finally:
        connection.close()
    return {"parsed": parsed, "imported": imported, "skipped_empty": skipped}
