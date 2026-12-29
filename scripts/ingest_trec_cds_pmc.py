"""Build a PMCID-native SQLite/FTS5 index from the verified TREC CDS PMC NXML set.

This is an evaluation adapter, not the PubMed ingestion path. It preserves the
TREC PMCID as the primary document key and indexes full NXML body text.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import sqlite3
import sys
import tarfile
import time
import xml.etree.ElementTree as ET
from contextlib import closing
from pathlib import Path, PurePosixPath
from typing import Any

from spark.xml_guard import guard

# Sibling module holding the pinned collection identity shared by the three
# TREC PMC tools; bootstrapped because the script runs as a plain file.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from trec_cds_pmc_contract import (  # noqa: E402
    BUNDLES as EXPECTED_BUNDLES,
)
from trec_cds_pmc_contract import (
    EXPECTED_ARTICLES,
    EXPECTED_VALID_PMCIDS,
    is_numeric_pmcid,
    peak_rss_bytes,
)

MAX_NXML_BYTES = 128 * 1024 * 1024
PMC_ID_RE = re.compile(r"^(?:PMC)?([0-9]+)$", re.IGNORECASE)


class PmcIngestError(RuntimeError):
    """Raised when a TREC PMC source or document violates its contract."""


class MalformedNxmlError(PmcIngestError):
    """An official member that is not well-formed XML (recorded, indexed empty)."""


def _node_text(node: ET.Element | None) -> str:
    if node is None:
        return ""
    return " ".join("".join(node.itertext()).split())


def parse_pmc_nxml(payload: bytes, *, member_name: str) -> dict[str, str]:
    """Parse one bounded NXML article, preserving its PMCID identity."""
    if len(payload) > MAX_NXML_BYTES:
        raise PmcIngestError(f"NXML exceeds safety limit: {member_name}")
    path = Path(member_name)
    if path.is_absolute() or ".." in path.parts or path.suffix.lower() != ".nxml":
        raise PmcIngestError(f"unsafe or unexpected NXML member path: {member_name}")
    if not is_numeric_pmcid(path.stem):
        raise PmcIngestError(f"NXML filename must be its numeric PMCID: {member_name}")
    try:
        with guard(io.BytesIO(payload)) as safe_stream:
            root = ET.parse(safe_stream).getroot()
    except ValueError as exc:  # spark.xml_guard: entity declarations etc.
        raise PmcIngestError(f"unsafe NXML {member_name}: {exc}") from exc
    except ET.ParseError as exc:
        raise MalformedNxmlError(f"malformed NXML {member_name}: {exc}") from exc

    ids: set[str] = set()
    # One pass over the tree instead of four: the extraction picks the first
    # article-title, abstract and body in document order, exactly like the
    # previous next(iter(...)) filters. Parity was checked on 4,000 real
    # pmc-text-00 members (0 differences) and the extraction cost is
    # performance-neutral versus ElementTree parsing (measured 0.98x), so
    # extracted text — and therefore every fingerprint — is unchanged.
    title_node: ET.Element | None = None
    abstract_node: ET.Element | None = None
    body_node: ET.Element | None = None
    for node in root.iter():
        tag = node.tag.rsplit("}", 1)[-1]
        if tag == "article-id":
            kind = (node.attrib.get("pub-id-type") or "").lower()
            if kind in {"pmc", "pmcid"}:
                match = PMC_ID_RE.fullmatch(_node_text(node))
                if match:
                    ids.add(match.group(1))
        elif tag == "article-title" and title_node is None:
            title_node = node
        elif tag == "abstract" and abstract_node is None:
            abstract_node = node
        elif tag == "body" and body_node is None:
            body_node = node
    if len(ids) != 1:
        raise PmcIngestError(f"{member_name} must contain exactly one PMCID; found {sorted(ids)}")
    # Document key is the member filename PMCID (the verifier's rule). The
    # official bundles contain members whose text carries another valid PMCID;
    # that value is stored beside the document instead of rejecting it.
    embedded_pmcid = next(iter(ids))
    pmcid = path.stem

    title = _node_text(title_node)
    abstract = _node_text(abstract_node)
    body = _node_text(body_node)
    # Members with no title, abstract or body exist in the official bundles
    # (measured in pmc-text-00; see the runbook). They are still documents of
    # the collection, so they are indexed with empty text and counted, never
    # rejected: refusing them would abort a full import after tens of minutes
    # and would make the corpus count impossible to reconcile.
    return {
        "pmcid": pmcid,
        "embedded_pmcid": embedded_pmcid,
        "title": title,
        "abstract": abstract,
        "body": body,
    }


def initialize_database(connection: sqlite3.Connection) -> None:
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=FULL")
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS pmc_docs (
            id INTEGER PRIMARY KEY,
            pmcid TEXT NOT NULL UNIQUE CHECK(length(pmcid) > 0 AND pmcid NOT GLOB '*[^0-9]*'),
            title TEXT NOT NULL,
            abstract TEXT NOT NULL,
            body TEXT NOT NULL,
            doc_sha256 TEXT NOT NULL,
            embedded_pmcid TEXT NOT NULL,
            source_bundle TEXT NOT NULL
        );
        CREATE VIRTUAL TABLE IF NOT EXISTS pmc_fts USING fts5(
            pmcid UNINDEXED, title, abstract, body,
            content='pmc_docs', content_rowid='id'
        );
        CREATE TRIGGER IF NOT EXISTS pmc_docs_ai AFTER INSERT ON pmc_docs BEGIN
            INSERT INTO pmc_fts(rowid, pmcid, title, abstract, body)
            VALUES (new.id, new.pmcid, new.title, new.abstract, new.body);
        END;
        CREATE TABLE IF NOT EXISTS pmc_ingest_state (
            bundle TEXT PRIMARY KEY,
            sha256 TEXT NOT NULL,
            nxml_count INTEGER NOT NULL,
            committed_at_epoch INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pmc_corpus_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """
    )
    connection.commit()


def ingest_archive(connection: sqlite3.Connection, archive_path: Path) -> dict[str, Any]:
    """Ingest one archive in a single transaction; reruns are hash-idempotent."""
    archive_hash = _sha256_file(archive_path)
    existing = connection.execute(
        "SELECT sha256, nxml_count FROM pmc_ingest_state WHERE bundle=?",
        (archive_path.name,),
    ).fetchone()
    if existing:
        if existing[0] != archive_hash:
            raise PmcIngestError(
                f"archive changed after ingestion: {archive_path.name}; use a new database"
            )
        return {
            "bundle": archive_path.name,
            "sha256": archive_hash,
            "nxml_count": existing[1],
            "already_ingested": True,
        }

    count = 0
    embedded_mismatches = 0
    connection.execute("BEGIN IMMEDIATE")
    try:
        with tarfile.open(archive_path, mode="r|gz") as archive:
            for member in archive:
                if member.isdir():
                    continue
                if not member.isfile():
                    raise PmcIngestError(f"non-regular archive member rejected: {member.name}")
                if not member.name.lower().endswith(".nxml"):
                    continue
                if member.size > MAX_NXML_BYTES:
                    raise PmcIngestError(f"NXML exceeds safety limit: {member.name}")
                stream = archive.extractfile(member)
                if stream is None:
                    raise PmcIngestError(f"cannot read archive member: {member.name}")
                with stream:
                    payload = stream.read(MAX_NXML_BYTES + 1)
                try:
                    record = parse_pmc_nxml(payload, member_name=member.name)
                except MalformedNxmlError:
                    # Official bundles contain not-well-formed members. The
                    # document still exists in the collection: index it with
                    # no text and no embedded PMCID (never a valid value), so
                    # the corpus count stays reconcilable and it is countable.
                    record = {
                        "pmcid": PurePosixPath(member.name).stem, "embedded_pmcid": "",
                        "title": "", "abstract": "", "body": "",
                    }
                connection.execute(
                    """INSERT INTO pmc_docs(
                           pmcid, title, abstract, body, doc_sha256,
                           embedded_pmcid, source_bundle
                       ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (
                        record["pmcid"], record["title"], record["abstract"],
                        record["body"], hashlib.sha256(payload).hexdigest(),
                        record["embedded_pmcid"], archive_path.name,
                    ),
                )
                count += 1
                embedded_mismatches += record["embedded_pmcid"] != record["pmcid"]
        connection.execute(
            """INSERT INTO pmc_ingest_state(bundle, sha256, nxml_count, committed_at_epoch)
               VALUES (?, ?, ?, ?)""",
            (archive_path.name, archive_hash, count, int(time.time())),
        )
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    return {
        "bundle": archive_path.name,
        "sha256": archive_hash,
        "nxml_count": count,
        "embedded_pmcid_mismatches": embedded_mismatches,
        "already_ingested": False,
    }


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _logical_document_sha256(connection: sqlite3.Connection) -> str:
    """Fingerprint canonical indexed content, independent of SQLite page layout."""
    digest = hashlib.sha256()
    cursor = connection.execute(
        """SELECT pmcid, title, abstract, body, doc_sha256, embedded_pmcid, source_bundle
           FROM pmc_docs ORDER BY pmcid"""
    )
    while rows := cursor.fetchmany(1000):
        for row in rows:
            for value in row:
                payload = str(value).encode("utf-8")
                digest.update(len(payload).to_bytes(8, "big"))
                digest.update(payload)
    return digest.hexdigest()


def _pmcid_set_sha256(connection: sqlite3.Connection) -> str:
    """Fingerprint the canonical sorted PMCID inventory stored in the index."""
    digest = hashlib.sha256()
    cursor = connection.execute("SELECT pmcid FROM pmc_docs ORDER BY pmcid")
    while rows := cursor.fetchmany(1000):
        for (pmcid,) in rows:
            digest.update(str(pmcid).encode("ascii"))
            digest.update(b"\n")
    return digest.hexdigest()


def _load_official_pmcid_inventory(
    archives_dir: Path, expected_sha256: str, *, expected_count: int | None = None
) -> set[str]:
    """Validate and load the exact organizer inventory used during acquisition."""
    if expected_count is None:
        expected_count = EXPECTED_VALID_PMCIDS
    inventory_path = archives_dir / "pmcid.list.txt"
    if not inventory_path.is_file():
        raise PmcIngestError(f"official PMCID inventory is missing: {inventory_path}")
    payload = inventory_path.read_bytes()
    actual_sha256 = hashlib.sha256(payload).hexdigest()
    if not expected_sha256 or actual_sha256 != expected_sha256:
        raise PmcIngestError("official PMCID inventory SHA-256 does not match manifest")
    identifiers: set[str] = set()
    try:
        lines = payload.decode("utf-8-sig").splitlines()
    except UnicodeDecodeError as exc:
        raise PmcIngestError("official PMCID inventory is not valid UTF-8") from exc
    for line_number, raw in enumerate(lines, 1):
        value = raw.strip()
        if value.upper().startswith("PMC"):
            value = value[3:]
        if not value:
            continue
        if not is_numeric_pmcid(value):
            raise PmcIngestError(
                f"invalid official PMCID at inventory line {line_number}: {raw!r}"
            )
        if value in identifiers:
            raise PmcIngestError(f"duplicate official PMCID in inventory: {value}")
        identifiers.add(value)
    if len(identifiers) != expected_count:
        raise PmcIngestError(
            f"official PMCID inventory count mismatch: {len(identifiers)} != {expected_count}"
        )
    return identifiers


def _storage_footprint(database: Path, connection: sqlite3.Connection) -> dict[str, Any]:
    """Measure on-disk files and, when dbstat is available, index vs. table bytes."""
    sizes = {
        "database_bytes": database.stat().st_size if database.exists() else 0,
    }
    for suffix, key in (("-wal", "wal_bytes"), ("-shm", "shm_bytes")):
        sidecar = Path(str(database) + suffix)
        sizes[key] = sidecar.stat().st_size if sidecar.exists() else 0
    sizes["fts_index_bytes"] = None
    sizes["document_table_bytes"] = None
    try:
        rows = connection.execute(
            "SELECT name, SUM(pgsize) FROM dbstat GROUP BY name"
        ).fetchall()
    except sqlite3.Error:
        sizes["dbstat"] = "unavailable in this SQLite build"
        return sizes
    # FTS5 shadow tables (pmc_fts_data/_idx/_docsize/_config) are the index.
    sizes["fts_index_bytes"] = sum(size for name, size in rows if name.startswith("pmc_fts_"))
    sizes["document_table_bytes"] = sum(size for name, size in rows if name == "pmc_docs")
    sizes["dbstat"] = "available"
    return sizes


def _source_identity_sha256(manifest: dict[str, Any]) -> str:
    """Hash immutable corpus identity, excluding volatile transfer/verification fields."""
    bundle_entries = manifest.get("bundles", [])
    bundles = {item.get("file"): item for item in bundle_entries}
    if len(bundle_entries) != len(EXPECTED_BUNDLES) or set(bundles) != set(EXPECTED_BUNDLES):
        raise PmcIngestError("manifest does not contain exactly the four official bundles")
    stable_bundles = []
    for name in EXPECTED_BUNDLES:
        item = bundles[name]
        archive_hash = item.get("archive_sha256")
        if (
            not isinstance(archive_hash, str)
            or len(archive_hash) != 64
            or any(char not in "0123456789abcdef" for char in archive_hash.lower())
        ):
            raise PmcIngestError(f"manifest has an invalid archive SHA-256: {name}")
        stable_bundles.append({
            "file": name,
            "archive_sha256": archive_hash.lower(),
            "nxml_members": item.get("nxml_members"),
            "unique_pmcids": item.get("unique_pmcids"),
        })
    identity = {
        "schema": manifest.get("schema"),
        "collection": manifest.get("collection"),
        "snapshot_date": manifest.get("snapshot_date"),
        "official_document_count": manifest.get("official_document_count"),
        "official_pmcid_list_sha256": manifest.get("official_pmcid_list_sha256"),
        "bundles": stable_bundles,
    }
    payload = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def ingest_verified_collection(manifest_path: Path, archives_dir: Path, database: Path) -> dict[str, Any]:
    started = time.perf_counter()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("schema") != "spark.trec-cds-pmc-snapshot/v1":
        raise PmcIngestError("unsupported or missing TREC PMC manifest schema")
    if manifest.get("verification") != "passed":
        raise PmcIngestError("TREC PMC collection manifest is not verified")
    if manifest.get("official_document_count") != EXPECTED_ARTICLES:
        raise PmcIngestError("unexpected official TREC CDS 2015 article count")
    bundle_entries = manifest.get("bundles", [])
    by_name = {item.get("file"): item for item in bundle_entries}
    if len(bundle_entries) != len(EXPECTED_BUNDLES) or set(by_name) != set(EXPECTED_BUNDLES):
        raise PmcIngestError("manifest does not contain exactly the four official bundles")

    if manifest.get("snapshot_date") != "2014-01-21":
        raise PmcIngestError("unexpected TREC CDS 2015 snapshot date")
    official_ids = _load_official_pmcid_inventory(
        archives_dir, str(manifest.get("official_pmcid_list_sha256", ""))
    )
    database.parent.mkdir(parents=True, exist_ok=True)
    manifest_sha256 = _sha256_file(manifest_path)
    source_identity_sha256 = _source_identity_sha256(manifest)
    metadata = {
        "collection": str(manifest["collection"]),
        "snapshot_date": str(manifest["snapshot_date"]),
        "official_document_count": str(manifest["official_document_count"]),
        "official_pmcid_list_sha256": str(manifest["official_pmcid_list_sha256"]),
        "source_identity_sha256": source_identity_sha256,
    }
    with closing(sqlite3.connect(database)) as connection:
        initialize_database(connection)
        for key, value in metadata.items():
            previous = connection.execute(
                "SELECT value FROM pmc_corpus_meta WHERE key=?", (key,)
            ).fetchone()
            if previous and previous[0] != value:
                raise PmcIngestError(
                    f"database corpus identity differs for {key}; use a new database"
                )
            connection.execute(
                "INSERT OR IGNORE INTO pmc_corpus_meta(key, value) VALUES (?, ?)",
                (key, value),
            )
        connection.execute(
            """INSERT INTO pmc_corpus_meta(key, value)
               VALUES ('source_manifest_sha256', ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (manifest_sha256,),
        )
        connection.commit()
        results = []
        for name in EXPECTED_BUNDLES:
            path = archives_dir / name
            if not path.is_file():
                raise PmcIngestError(f"verified archive is missing: {path}")
            expected_hash = by_name[name].get("archive_sha256")
            if not expected_hash or _sha256_file(path) != expected_hash:
                raise PmcIngestError(f"archive SHA-256 does not match manifest: {name}")
            result = ingest_archive(connection, path)
            expected_members = by_name[name].get("nxml_members")
            expected_unique = by_name[name].get("unique_pmcids")
            if (
                expected_members is None
                or expected_unique is None
                or result["nxml_count"] != expected_members
                or result["nxml_count"] != expected_unique
            ):
                raise PmcIngestError(
                    f"archive document count does not match verified manifest: {name}"
                )
            results.append(result)
        total = connection.execute("SELECT COUNT(*) FROM pmc_docs").fetchone()[0]
        fts_total = connection.execute("SELECT COUNT(*) FROM pmc_fts").fetchone()[0]
        if total != EXPECTED_ARTICLES or fts_total != total:
            raise PmcIngestError(
                f"corpus count gate failed: docs={total}, fts={fts_total}, "
                f"expected={EXPECTED_ARTICLES}"
            )
        indexed_ids = {
            row[0] for row in connection.execute("SELECT pmcid FROM pmc_docs")
        }
        # Every indexed document must be in the organizers' valid-PMCID list;
        # the list and the archives were measured to hold the same 733,328
        # PMCIDs. Any difference is reported, never hidden.
        unexpected = indexed_ids - official_ids
        if unexpected:
            raise PmcIngestError(
                "indexed documents outside the organizers' valid-PMCID list: "
                f"unexpected={len(unexpected)}"
            )
        valid_without_article = len(official_ids - indexed_ids)
        logical_content_sha256 = _logical_document_sha256(connection)
        pmcid_set_sha256 = _pmcid_set_sha256(connection)
        for key, value in (
            ("logical_content_sha256", logical_content_sha256),
            ("official_pmcid_set_sha256", pmcid_set_sha256),
        ):
            previous = connection.execute(
                "SELECT value FROM pmc_corpus_meta WHERE key=?", (key,)
            ).fetchone()
            if previous and previous[0] != value:
                raise PmcIngestError(
                    f"database content fingerprint changed for {key}; use a new database"
                )
            connection.execute(
                "INSERT OR IGNORE INTO pmc_corpus_meta(key, value) VALUES (?, ?)",
                (key, value),
            )
        connection.commit()
        connection.execute(
            "INSERT INTO pmc_fts(pmc_fts, rank) VALUES ('integrity-check', 1)"
        )
        quick_check = connection.execute("PRAGMA quick_check").fetchone()[0]
        embedded_mismatches_total = connection.execute(
            "SELECT COUNT(*) FROM pmc_docs WHERE embedded_pmcid != pmcid"
        ).fetchone()[0]
        unparseable_total = connection.execute(
            "SELECT COUNT(*) FROM pmc_docs WHERE embedded_pmcid=''"
        ).fetchone()[0]
        without_text_total = connection.execute(
            "SELECT COUNT(*) FROM pmc_docs WHERE title='' AND abstract='' AND body=''"
        ).fetchone()[0]
        if quick_check != "ok":
            raise PmcIngestError(f"SQLite quick_check failed: {quick_check}")
    # Deterministic hand-off to the read-only evaluator: after the writing
    # connection is closed, fold the WAL into the main file on a fresh
    # connection (the gate cursors above still hold read locks on the old one)
    # and measure the files. A busy checkpoint is reported, never hidden.
    with closing(sqlite3.connect(database)) as connection:
        checkpoint = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        storage = _storage_footprint(database, connection)
    storage["wal_checkpoint_busy"] = int(checkpoint[0])
    return {
        "timing_seconds": round(time.perf_counter() - started, 3),
        "peak_rss_bytes": peak_rss_bytes(),
        "storage": storage,
        "database": str(database),
        "documents": total,
        "fts_documents": fts_total,
        "bundles": results,
        "status": "passed",
        "valid_pmcids_without_article": valid_without_article,
        "embedded_pmcid_mismatches": embedded_mismatches_total,
        "documents_without_searchable_text": without_text_total,
        "documents_with_unparseable_nxml": unparseable_total,
        "source_manifest_sha256": manifest_sha256,
        "source_identity_sha256": source_identity_sha256,
        "official_pmcid_list_sha256": metadata["official_pmcid_list_sha256"],
        "official_pmcid_set_sha256": pmcid_set_sha256,
        "logical_content_sha256": logical_content_sha256,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--archives-dir", type=Path, required=True)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = ingest_verified_collection(args.manifest, args.archives_dir, args.db)
    except (PmcIngestError, OSError, sqlite3.Error, tarfile.TarError, json.JSONDecodeError) as exc:
        parser.exit(2, f"error: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
