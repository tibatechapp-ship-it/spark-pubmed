"""Ordered update coordination over verified PubMed manifests.

The coordinator is the only writer of snapshot content. Given a manifest
it plans one decision per file (apply, skip duplicate, reject stale,
reject gap, supersede), applies the planned files in canonical order
inside per-file transactions, records every outcome in the ingest
journal, runs the validation gate and promotes the staging snapshot
atomically. An old, duplicate, corrupt or interrupted feed therefore can
never replace the last good snapshot with an incomplete one: all writes
land in a staging copy, and the active pointer moves only after every
gate check passes.

Runs that would change nothing (pure duplicates) return a no-op result
without promoting a new generation; their decisions are returned for
caller-side audit instead of copying the whole snapshot.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import sqlite3
import xml.etree.ElementTree as ET
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from spark import ingest_journal, integrity, notices, source_manifest
from spark.ingest import (
    DEFAULT_MAX_DECOMPRESSED_BYTES,
    INVALID_PMID_REASON,
    _book_record,
    _book_rejection_of,
    _CappedStream,
    _extract_article_meta,
    _extract_book_meta,
    _fts_delete,
    _fts_insert,
    _HashingReader,
    _record,
    _stat_identity,
    _sync_arabic_fts,
    _upsert_docs_meta,
    fts_rowid,
    initialize_database,
    open_xml,
    record_rejection,
    rejection_of,
)
from spark.integrity import CheckResult, ValidationReport
from spark.provenance import is_schema_v3, read_only_uri, record_source_event
from spark.snapshot_manager import POINTER_NAME, SnapshotStore
from spark.xml_guard import guard as guard_xml_prolog

DECISION_APPLY = "apply"
DECISION_SKIP_DUPLICATE = "skip_duplicate"
DECISION_REJECT_STALE = "reject_stale"
DECISION_REJECT_GAP = "reject_gap"
DECISION_SUPERSEDED = "superseded"

REJECT_DECISIONS = frozenset({DECISION_REJECT_STALE, DECISION_REJECT_GAP})


class IngestAbortedError(RuntimeError):
    """Raised when a run cannot produce a complete, validated snapshot."""


def iter_pubmed_events(
    path: str | Path, *, stream: Any = None
) -> Iterator[tuple[str, Any]]:
    """Yield PubMed upsert, reject and delete events in source order.

    A caller-supplied stream is already bounded and owns its own lifecycle.
    The default path retains the standard capped XML opener.
    """
    stack: list[ET.Element] = []
    if stream is None:
        with open_xml(Path(path), DEFAULT_MAX_DECOMPRESSED_BYTES) as opened:
            yield from _iter_pubmed_events(opened, stack)
    else:
        # Caller-supplied streams clear the same prolog guard as open_xml;
        # no coordinator path may reach a parser unguarded.
        yield from _iter_pubmed_events(guard_xml_prolog(stream), stack)


def _iter_pubmed_events(
    stream: Any, stack: list[ET.Element]
) -> Iterator[tuple[str, Any]]:
    article_position = 0
    root_seen = False
    for event, element in ET.iterparse(stream, events=("start", "end")):
        if event == "start":
            if not root_seen:
                root_seen = True
                if element.tag != "PubmedArticleSet":
                    raise ValueError(
                        f"expected PubmedArticleSet root, found {element.tag!r}"
                    )
            stack.append(element)
            continue
        if element.tag in ("PubmedArticle", "PubmedBookArticle"):
            article_position += 1
            meta: dict[str, Any] | None = None
            if element.tag == "PubmedArticle":
                rejection = rejection_of(element)
                if not rejection:
                    record = _record(element)
                    meta = _extract_article_meta(element) if record is not None else None
                    if meta is not None:
                        meta["notices"] = notices.extract_notices(element)
                else:
                    record = None
            else:
                rejection = _book_rejection_of(element)
                if not rejection:
                    record = _book_record(element)
                    meta = _extract_book_meta(element) if record is not None else None
                else:
                    record = None
            if len(stack) > 1:
                stack[-2].remove(element)
            element.clear()
            stack.pop()
            if record is not None:
                record["_source_position"] = article_position
                record["_meta"] = meta
                yield "upsert", record
            else:
                assert rejection is not None
                yield "reject", {**rejection, "position": article_position}
            continue
        if element.tag == "DeleteCitation":
            pmids = [
                "".join(child.itertext()).strip()
                for child in element
                if child.tag == "PMID"
            ]
            if len(stack) > 1:
                stack[-2].remove(element)
            element.clear()
            stack.pop()
            for pmid in pmids:
                if pmid:
                    yield "delete", pmid
            continue
        stack.pop()


@dataclass(frozen=True)
class PlannedFile:
    """One manifest file and the decision the coordinator made about it."""

    source: source_manifest.SourceFile
    decision: str
    reason: str


@dataclass(frozen=True)
class CoordinatorPlan:
    """Mode, target baseline and per-file decisions for one run."""

    mode: str
    target_baseline_release: str | None
    actions: tuple[PlannedFile, ...]

    @property
    def applications(self) -> tuple[PlannedFile, ...]:
        return tuple(action for action in self.actions if action.decision == DECISION_APPLY)


def plan_manifest(
    manifest: source_manifest.SourceManifest,
    journal_connection: sqlite3.Connection | None,
) -> CoordinatorPlan:
    """Decide the fate of every manifest file against the journal state.

    ``journal_connection`` may be ``None`` (fresh store): no file is
    considered applied yet. A new baseline release switches the run to a
    fresh rebuild; everything from older releases is superseded.
    """
    baselines = [f for f in manifest.files if f.kind == source_manifest.BASELINE]
    applied_baseline = ingest_journal.applied_baseline_release(journal_connection)
    if baselines and (applied_baseline is None or baselines[-1].release > applied_baseline):
        mode = "fresh"
        target_release: str | None = baselines[-1].release
    else:
        mode, target_release = "incremental", applied_baseline

    actions: list[PlannedFile] = []
    expected: dict[tuple[str, str], int] = {}
    seen_digests: set[str] = set()
    for source in manifest.files:
        decision, reason = _decide(
            source, journal_connection, mode, target_release, expected, seen_digests,
            manifest.update_starts,
        )
        actions.append(PlannedFile(source=source, decision=decision, reason=reason))
    return CoordinatorPlan(
        mode=mode, target_baseline_release=target_release, actions=tuple(actions)
    )


def _decide(
    source: source_manifest.SourceFile,
    journal_connection: sqlite3.Connection | None,
    mode: str,
    target_release: str | None,
    expected: dict[tuple[str, str], int],
    seen_digests: set[str],
    update_starts: dict[str, int] | None = None,
) -> tuple[str, str]:
    if source.sha256 in seen_digests:
        return DECISION_SKIP_DUPLICATE, "identical content already presented in this manifest"
    seen_digests.add(source.sha256)
    applied = ingest_journal.find_applied_sha(journal_connection, source.sha256)
    if applied is not None:
        return (
            DECISION_SKIP_DUPLICATE,
            f"content already applied as {applied['filename']} (sha256 match)",
        )
    if source.kind == source_manifest.BASELINE:
        if mode == "fresh" and target_release is not None and source.release < target_release:
            return DECISION_SUPERSEDED, f"superseded by baseline release {target_release}"
    elif target_release is None:
        return DECISION_REJECT_GAP, "no baseline release applied yet"
    elif source.release < target_release:
        return (
            DECISION_SUPERSEDED,
            f"release {source.release} superseded by baseline {target_release}",
        )
    elif source.release > target_release:
        return DECISION_REJECT_GAP, f"baseline release {source.release} not applied yet"

    key = (source.kind, source.release)
    if key not in expected:
        last = ingest_journal.last_applied_sequence(journal_connection, *key)
        if last is None:
            expected[key] = source_manifest.first_sequence(
                source.kind, source.release, source.naming, update_starts
            )
        else:
            expected[key] = last + 1
    expected_sequence = expected[key]
    if source.sequence < expected_sequence:
        return (
            DECISION_REJECT_STALE,
            f"sequence {source.sequence} is older than applied {expected_sequence - 1}",
        )
    if source.sequence > expected_sequence:
        return (
            DECISION_REJECT_GAP,
            f"missing {source.kind} release {source.release} sequence {expected_sequence}",
        )
    expected[key] = expected_sequence + 1
    return DECISION_APPLY, "queued for ordered application"


def _upsert_record(connection: sqlite3.Connection, record: dict[str, Any]) -> None:
    """Upsert one document; kept byte-identical to spark.ingest semantics."""
    title, abstract = str(record["title"]), str(record["abstract"])
    mesh = list(record["mesh"])
    payload = json.dumps(
        [record["pmid"], title, abstract, record["doi"], record["pmcid"], mesh],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    digest = hashlib.sha256(payload).hexdigest()
    v3_schema = is_schema_v3(connection)
    rowid = fts_rowid(record["pmid"])
    mesh_json = json.dumps(mesh, ensure_ascii=False)
    mesh_text = " ".join(mesh)
    _fts_delete(connection, rowid, v3=v3_schema)
    connection.execute(
        """INSERT INTO docs VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(pmid) DO UPDATE SET
        title=excluded.title, abstract=excluded.abstract, doi=excluded.doi,
        pmcid=excluded.pmcid, mesh_json=excluded.mesh_json,
        content_sha256=excluded.content_sha256""",
        (
            record["pmid"],
            title,
            abstract,
            record["doi"],
            record["pmcid"],
            mesh_json,
            digest,
        ),
    )
    _fts_insert(
        connection, rowid, str(record["pmid"]), title, abstract,
        mesh_json, mesh_text, v3=v3_schema,
    )
    _sync_arabic_fts(connection, rowid, str(record["pmid"]), title, abstract, mesh_text)
    _upsert_docs_meta(connection, str(record["pmid"]), record.get("_meta"))




def _verify_source_identity(source: source_manifest.SourceFile) -> None:
    """Re-derive the manifest identity from the bytes about to be applied.

    The manifest is hashed before the run lock is taken, so the file can
    change on disk between manifest building and application. Re-hashing
    inside the lock closes that window: the journaled sha256 always names
    the exact bytes that landed in the snapshot, and a replaced, appended
    or truncated file is rejected before a single record is written.
    """
    digest = hashlib.sha256()
    size = 0
    with Path(source.path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    observed = digest.hexdigest()
    if size != source.size_bytes:
        raise ValueError(
            f"source identity drift in {source.filename}: on-disk size {size} does not "
            f"match the verified manifest size {source.size_bytes}"
        )
    if observed != source.sha256:
        raise ValueError(
            f"source identity drift in {source.filename}: on-disk sha256 {observed} does "
            "not match the verified manifest sha256"
        )


def _apply_source_file(
    connection: sqlite3.Connection,
    run_id: int,
    source: source_manifest.SourceFile,
    allow_reinstate: bool = False,
) -> dict[str, int]:
    """Apply one file transactionally, binding its journal identity to parsed bytes."""
    started_at = ingest_journal.utcnow_iso()
    counters = {
        "upserted": 0, "new": 0, "revised": 0, "deleted": 0,
        "skipped_empty": 0, "rejected": 0, "rejected_invalid": 0,
    }
    deletes: list[str] = []
    usable_events = 0
    path = Path(source.path)
    with connection:
        raw = path.open("rb")
        capped = None
        try:
            before_fd = os.fstat(raw.fileno())
            before_path = path.stat()
            if _stat_identity(before_fd) != _stat_identity(before_path):
                raise ValueError(f"source path changed while opening {source.filename}")
            hashing = _HashingReader(raw)
            decoded = (
                gzip.GzipFile(fileobj=hashing, mode="rb")
                if path.suffix.lower() == ".gz"
                else hashing
            )
            capped = _CappedStream(decoded, DEFAULT_MAX_DECOMPRESSED_BYTES)
            for event, payload in iter_pubmed_events(path, stream=capped):
                if event == "upsert":
                    record = payload
                    position = int(record["_source_position"])
                    if not str(record["title"]) and not str(record["abstract"]):
                        counters["skipped_empty"] += 1
                        counters["rejected"] += 1
                        record_rejection(
                            connection, source.filename, position,
                            str(record["pmid"]), "empty title and abstract",
                        )
                        continue
                    usable_events += 1
                    if not allow_reinstate and connection.execute(
                        "SELECT 1 FROM deletion_ledger WHERE pmid=?", (record["pmid"],)
                    ).fetchone() is not None:
                        raise ValueError(
                            f"PMID {record['pmid']} is tombstoned; reinstatement "
                            "requires explicit permission from a verified newer source"
                        )
                    exists = connection.execute(
                        "SELECT 1 FROM docs WHERE pmid=?", (record["pmid"],)
                    ).fetchone() is not None
                    _upsert_record(connection, record)
                    connection.execute(
                        "DELETE FROM deletion_ledger WHERE pmid=?", (record["pmid"],)
                    )
                    content_sha256 = connection.execute(
                        "SELECT content_sha256 FROM docs WHERE pmid=?", (record["pmid"],)
                    ).fetchone()[0]
                    record_source_event(
                        connection,
                        pmid=str(record["pmid"]), action="upsert",
                        content_sha256=str(content_sha256), source_file=source.filename,
                        source_kind=source.kind, source_release=source.release,
                        source_sequence=source.sequence, source_sha256=source.sha256,
                        source_size_bytes=source.size_bytes, recorded_at_utc=started_at,
                    )
                    counters["upserted"] += 1
                    counters["revised" if exists else "new"] += 1
                elif event == "reject":
                    counters["rejected"] += 1
                    if str(payload["reason"]) == INVALID_PMID_REASON:
                        counters["rejected_invalid"] += 1
                    record_rejection(
                        connection, source.filename, int(payload["position"]),
                        str(payload["pmid"]), str(payload["reason"]),
                    )
                else:
                    usable_events += 1
                    deletes.append(str(payload))

            # XML parsers may stop at the root close tag. Drain to EOF so the
            # gzip trailer/CRC and every remaining raw byte are verified.
            while capped.read(1024 * 1024):
                pass
            after_fd = os.fstat(raw.fileno())
            after_path = path.stat()
            if (
                _stat_identity(before_fd) != _stat_identity(after_fd)
                or _stat_identity(after_fd) != _stat_identity(after_path)
            ):
                raise ValueError(f"source identity changed during parsing: {source.filename}")
            observed = hashing.hexdigest()
            if hashing.bytes_read != source.size_bytes or observed != source.sha256:
                raise ValueError(
                    f"source identity drift in {source.filename}: parsed raw bytes "
                    f"({hashing.bytes_read}B, sha256 {observed}) do not match manifest "
                    f"({source.size_bytes}B, sha256 {source.sha256})"
                )
        finally:
            try:
                if capped is not None:
                    capped.close()
            finally:
                raw.close()

        invalid_delete_index = 0
        for pmid in deletes:
            try:
                rowid = fts_rowid(pmid)
            except ValueError:
                usable_events -= 1
                invalid_delete_index += 1
                counters["rejected"] += 1
                counters["rejected_invalid"] += 1
                record_rejection(
                    connection, source.filename, -invalid_delete_index,
                    pmid, INVALID_PMID_REASON,
                )
                continue
            prior = connection.execute(
                "SELECT content_sha256 FROM docs WHERE pmid=?", (pmid,)
            ).fetchone()
            _fts_delete(connection, rowid, v3=is_schema_v3(connection))
            removed = connection.execute("DELETE FROM docs WHERE pmid=?", (pmid,))
            connection.execute("DELETE FROM docs_fts_ar WHERE rowid=?", (rowid,))
            connection.execute("DELETE FROM docs_meta WHERE pmid=?", (pmid,))
            notices.forget(connection, pmid)
            connection.execute(
                """INSERT INTO deletion_ledger VALUES (?, ?, ?)
                ON CONFLICT(pmid) DO UPDATE SET
                source_file=excluded.source_file,
                deleted_at_utc=excluded.deleted_at_utc""",
                (pmid, source.filename, started_at),
            )
            record_source_event(
                connection, pmid=pmid, action="delete",
                content_sha256=str(prior[0]) if prior else "",
                source_file=source.filename, source_kind=source.kind,
                source_release=source.release, source_sequence=source.sequence,
                source_sha256=source.sha256, source_size_bytes=source.size_bytes,
                recorded_at_utc=started_at,
            )
            counters["deleted"] += 1 if removed.rowcount else 0
        if usable_events == 0:
            raise ValueError(
                f"no usable PubMed records found in {source.filename} "
                f"(rejected_invalid={counters['rejected_invalid']}, "
                f"rejected={counters['rejected']}, "
                f"skipped_empty={counters['skipped_empty']})"
            )
        ingest_journal.record_file_applied(connection, run_id, source, counters, started_at)
    return counters


@dataclass(frozen=True)
class CoordinatorResult:
    """Outcome of one coordinated run against a snapshot store."""

    generation: str
    mode: str
    promoted: bool
    applied_files: tuple[str, ...]
    decisions: tuple[dict[str, str], ...]
    docs_count: int
    records: dict[str, int]
    validation: ValidationReport

    def as_dict(self) -> dict[str, Any]:
        return {
            "generation": self.generation,
            "mode": self.mode,
            "promoted": self.promoted,
            "applied_files": list(self.applied_files),
            "decisions": [dict(decision) for decision in self.decisions],
            "docs_count": self.docs_count,
            "records": dict(self.records),
            "validation": self.validation.as_dict(),
        }


def _decisions_of(
    manifest: source_manifest.SourceManifest, plan: CoordinatorPlan
) -> tuple[dict[str, str], ...]:
    decisions = [
        {"filename": action.source.filename, "decision": action.decision, "reason": action.reason}
        for action in plan.actions
    ]
    decisions += [
        {"filename": name, "decision": "reject_unrecognized", "reason": reason}
        for name, reason in manifest.rejected
    ]
    decisions += [
        {"filename": name, "decision": "skip_duplicate", "reason": reason}
        for name, reason in manifest.duplicates
    ]
    return tuple(decisions)


def resolve_database(argument: str | Path) -> Path | None:
    """Resolve a CLI ``--db`` argument to its snapshot store root, if it is one.

    A directory holding the ``current`` pointer is a store root and resolves
    to itself; a database file inside a store (a promoted generation or the
    staging slot) resolves to the owning store root; anything else — notably
    a plain legacy SQLite file — returns ``None``, telling callers to use the
    path verbatim.
    """
    candidate = Path(argument)
    if candidate.is_dir():
        return candidate if (candidate / POINTER_NAME).is_file() else None
    for parent in (candidate.parent, *candidate.parent.parents):
        if (parent / POINTER_NAME).is_file() and (parent / "snapshots").is_dir():
            return parent
    return None


def run_ingestion(
    store: SnapshotStore,
    files: Iterable[str | Path],
    update_starts: dict[str, int] | None = None,
    verify_md5: bool = True,
    allow_reinstate: bool = False,
    content_sample_size: int | None = None,
) -> CoordinatorResult:
    """Plan, apply, validate and promote one coordinated ingestion run.

    ``update_starts`` extends the registered continuation-numbering
    boundaries; ``verify_md5`` toggles the official NLM ``.md5`` sidecar
    cross-check; ``allow_reinstate`` permits upserting PMIDs recorded in
    ``deletion_ledger`` (same contract as ``spark.ingest.ingest_file``).
    ``content_sample_size`` bounds the gate's full-content alignment probe to
    a deterministic evenly-spaced sample (``None`` keeps the full scan).
    """
    manifest = source_manifest.build_source_manifest(
        files, update_starts=update_starts, verify_md5=verify_md5
    )
    with store.locked():
        active = store.active_path()
        probe = None
        if active is not None:
            probe = sqlite3.connect(read_only_uri(active), uri=True)
        try:
            plan = plan_manifest(manifest, probe)
        finally:
            if probe is not None:
                probe.close()

        decisions = _decisions_of(manifest, plan)
        hard_rejects = [d for d in decisions if d["decision"].startswith("reject_")]
        if hard_rejects:
            summary = "; ".join(f"{d['filename']}: {d['reason']}" for d in hard_rejects)
            raise IngestAbortedError(f"run aborted before staging, rejected files: {summary}")
        if plan.mode == "fresh" and not plan.applications:
            raise IngestAbortedError("fresh rebuild produced no applicable files")
        if not plan.applications:
            return _no_op_result(store, plan, decisions)

        store.prepare_staging(plan.mode)
        staging = store.staging_database()
        connection = sqlite3.connect(staging)
        try:
            return _run_staged(
                store, connection, manifest, plan, decisions, allow_reinstate,
                content_sample_size=content_sample_size,
            )
        finally:
            connection.close()


def _run_staged(
    store: SnapshotStore,
    connection: sqlite3.Connection,
    manifest: source_manifest.SourceManifest,
    plan: CoordinatorPlan,
    decisions: tuple[dict[str, str], ...],
    allow_reinstate: bool = False,
    content_sample_size: int | None = None,
) -> CoordinatorResult:
    staging = store.staging_database()
    initialize_database(connection)
    ingest_journal.initialize_journal(connection)
    # WAL profile (G-049): readers see committed state during an open write
    # transaction, and the last clean close checkpoints the journal back into
    # the main file and removes the sidecars, so every promoted generation is
    # a single self-sufficient database file.
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA journal_mode=WAL")
    docs_count_before = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    with connection:
        run_id = ingest_journal.record_run_start(connection, plan.mode, docs_count_before)
    for action in plan.actions:
        if action.decision == DECISION_APPLY:
            continue
        source = action.source
        with connection:
            ingest_journal.record_decision(
                connection,
                run_id,
                source.filename,
                action.decision.replace("skip_", "skipped_"),
                action.reason,
                kind=source.kind,
                release=source.release,
                sequence=source.sequence,
                sha256=source.sha256,
                size_bytes=source.size_bytes,
            )

    totals = {
        "upserted": 0, "new": 0, "revised": 0, "deleted": 0,
        "skipped_empty": 0, "rejected": 0, "rejected_invalid": 0,
    }
    for action in plan.applications:
        try:
            counters = _apply_source_file(
                connection, run_id, action.source, allow_reinstate=allow_reinstate
            )
        except Exception as exc:
            quarantined = store.quarantine(Path(action.source.path), action.source.sha256, str(exc))
            with connection:
                ingest_journal.record_decision(
                    connection, run_id, action.source.filename,
                    ingest_journal.QUARANTINED, f"{exc}; parked at {quarantined.name}",
                    kind=action.source.kind, release=action.source.release,
                    sequence=action.source.sequence, sha256=action.source.sha256,
                    size_bytes=action.source.size_bytes,
                )
            with connection:
                ingest_journal.record_run_finish(connection, run_id, ingest_journal.RUN_ABORTED)
            store.discard_staging()
            raise IngestAbortedError(
                f"file {action.source.filename} failed inside its transaction and was "
                f"quarantined ({exc}); the active snapshot was not touched"
            ) from exc
        for key in totals:
            totals[key] += counters[key]

    with connection:
        ingest_journal.record_run_finish(connection, run_id, ingest_journal.RUN_APPLIED)
    expected_docs = docs_count_before + totals["new"] - totals["deleted"]
    # Close the writer before the gate: on a WAL database the last clean close
    # checkpoints the journal back into the main file and removes the
    # -wal/-shm sidecars, so the gate reads exactly the bytes the pointer will
    # name and the promoted generation is a single self-sufficient file (G-049).
    connection.close()
    readback = sqlite3.connect(read_only_uri(staging), uri=True)
    try:
        docs_count = readback.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    finally:
        readback.close()
    report = integrity.validate_snapshot(
        staging, expected_docs=expected_docs, content_sample_size=content_sample_size
    )
    if not report.ok:
        store.discard_staging()
        failed = "; ".join(f"{c.name} ({c.detail})" for c in report.failures)
        raise IngestAbortedError(f"validation gate failed: {failed}")
    generation = store.promote(report)
    return CoordinatorResult(
        generation=generation,
        mode=plan.mode,
        promoted=True,
        applied_files=tuple(action.source.filename for action in plan.applications),
        decisions=decisions,
        docs_count=docs_count,
        records=totals,
        validation=report,
    )


def _no_op_result(
    store: SnapshotStore,
    plan: CoordinatorPlan,
    decisions: tuple[dict[str, str], ...],
) -> CoordinatorResult:
    generation = store.active_generation() or ""
    active = store.active_path()
    docs_count = 0
    report = ValidationReport(
        (CheckResult("no_op", True, "no files to apply; active snapshot untouched"),)
    )
    if active is not None:
        connection = sqlite3.connect(read_only_uri(active), uri=True)
        try:
            docs_count = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
        finally:
            connection.close()
    return CoordinatorResult(
        generation=generation,
        mode=plan.mode,
        promoted=False,
        applied_files=(),
        decisions=decisions,
        docs_count=docs_count,
        records={
            "upserted": 0, "new": 0, "revised": 0, "deleted": 0,
            "skipped_empty": 0, "rejected": 0, "rejected_invalid": 0,
        },
        validation=report,
    )
