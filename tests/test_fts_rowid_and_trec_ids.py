import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

from spark.ingest import fts_rowid, ingest_file, initialize_database
from spark.update_coordinator import iter_pubmed_events

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from trec_pmc_ids import remap_qrels  # noqa: E402


class FtsRowidTests(unittest.TestCase):
    def test_legacy_index_is_rekeyed_by_pmid(self) -> None:
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        initialize_database(connection)
        connection.execute("DELETE FROM spark_meta")
        mesh = '["Mesh"]'
        connection.execute("INSERT INTO docs VALUES('900','heart','a','','',?,'x')", (mesh,))
        connection.execute(
            "INSERT INTO docs_fts(pmid,title,abstract,mesh) VALUES('900','heart','a','')"
        )
        initialize_database(connection)
        rows = connection.execute("SELECT rowid,pmid,mesh FROM docs_fts").fetchall()
        self.assertEqual(rows, [(900, "900", "Mesh")])

    def test_non_canonical_pmid_is_rejected(self) -> None:
        for bad in ("", "0", "0123", "12a", "-5"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                fts_rowid(bad)


class RejectionLedgerTests(unittest.TestCase):
    def test_both_ingest_paths_record_rejected_records(self) -> None:
        article = (
            "<PubmedArticle><MedlineCitation><PMID>{}</PMID><Article>"
            "<ArticleTitle>{}</ArticleTitle></Article></MedlineCitation></PubmedArticle>"
        )
        xml = "<PubmedArticleSet>{}{}{}</PubmedArticleSet>".format(
            article.format("1", "ok"), article.format("x", "bad"), article.format("2", "")
        )
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "a.xml"
            source.write_text(xml, encoding="utf-8")
            database = Path(directory) / "a.db"
            ingest_file(source, database)
            connection = sqlite3.connect(database)
            rows = connection.execute(
                "SELECT pmid FROM rejected_records ORDER BY position"
            ).fetchall()
            connection.close()
            events = [kind for kind, _ in iter_pubmed_events(source)]
        self.assertEqual(rows, [("x",), ("2",)])
        self.assertEqual(events, ["upsert", "reject", "upsert"])


class RemapQrelsTests(unittest.TestCase):
    def test_judgments_are_rekeyed_and_unmapped_counted(self) -> None:
        qrels = {"1": {"10": 2, "11": 0, "12": 1}}
        result = remap_qrels(qrels, {"10": "500", "11": "500"})
        self.assertEqual(result, ({"1": {"500": 2}}, 1))
