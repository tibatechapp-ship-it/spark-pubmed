import gzip
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file
from spark.integrity import ValidationReport
from spark.mesh import ingest_mesh
from spark.retrieval import search
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import run_ingestion

ARTICLE = (
    "<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
    "<ArticleTitle>heart</ArticleTitle></Article></MedlineCitation></PubmedArticle>"
    "</PubmedArticleSet>"
)
MESH = (
    "<DescriptorRecordSet><DescriptorRecord><DescriptorUI>D1</DescriptorUI>"
    "<DescriptorName><String>A</String></DescriptorName></DescriptorRecord>"
    "</DescriptorRecordSet>"
)


class TestRegressions(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def write(self, name: str, data: bytes) -> Path:
        path = self.root / name
        path.write_bytes(data)
        return path

    def test_broken_inputs_report_json_error(self) -> None:
        compressed = gzip.compress(ARTICLE.encode())
        cases = {"bad.xml": b"<PubmedArticleSet><oops", "cut.xml.gz": compressed[:20]}
        for name, data in cases.items():
            with self.subTest(name):
                result = subprocess.run(
                    [sys.executable, "-m", "spark", "ingest", str(self.write(name, data)),
                     "--db", str(self.root / "a.db")],
                    capture_output=True, text=True, check=False,
                )
                self.assertEqual(result.returncode, 1)
                self.assertNotIn("Traceback", result.stderr)
                self.assertIn('"error"', result.stderr)

    def test_database_path_with_uri_characters(self) -> None:
        source = self.write("a.xml", ARTICLE.encode())
        for name in ("a#b.db", "p%41.db"):
            ingest_file(source, self.root / name)
            self.assertEqual(len(search(str(self.root / name), "heart")), 1)

    def test_rollback_still_possible_after_rollback_and_promote(self) -> None:
        store = SnapshotStore(self.root / "store", retain=2)

        def promote() -> str:
            store.prepare_staging("fresh")
            return store.promote(ValidationReport(()))

        promote()
        good = promote()
        promote()
        store.rollback()
        promote()
        self.assertEqual(store.rollback(), good)

    def test_no_op_run_reports_each_file_once(self) -> None:
        first = self.write("pubmed26n0001.xml", ARTICLE.encode())
        (self.root / "copy").mkdir()
        second = self.write("copy/pubmed26n0001.xml", ARTICLE.encode())
        store = SnapshotStore(self.root / "store")
        run_ingestion(store, [first])
        self.assertEqual(len(run_ingestion(store, [first, second]).decisions), 2)

    def test_unversioned_mesh_import_cannot_keep_old_label(self) -> None:
        source = self.write("m.xml", MESH.encode())
        database = self.root / "m.db"
        ingest_mesh(source, database, dictionary_version="2026")
        with self.assertRaises(ValueError):
            ingest_mesh(source, database)


if __name__ == "__main__":
    unittest.main()
