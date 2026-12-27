from __future__ import annotations

import gzip
import tempfile
import unittest
from pathlib import Path

from scripts.trec_pmc_ids import load_pmc_to_pmid, remap_qrels


class TestPmcIdMapping(unittest.TestCase):
    def test_load_pmc_to_pmid_ignores_missing_pmids(self):
        for compressed in (False, True):
            with self.subTest(compressed=compressed), tempfile.TemporaryDirectory() as tmp:
                suffix = ".csv.gz" if compressed else ".csv"
                path = Path(tmp) / f"PMC-ids{suffix}"
                opener = gzip.open if compressed else open
                with opener(path, "wt", encoding="utf-8", newline="") as stream:
                    stream.write("PMCID,PMID\\n")
                    stream.write("PMC001,123\\n")
                    stream.write("PMC002,0\\n")
                    stream.write("PMC003,\\n")
                self.assertEqual(load_pmc_to_pmid(path), {"001": "123"})

    def test_remap_qrels_preserves_topics_and_counts_unmapped(self):
        qrels = {
            "1": {"001": 2, "002": 0, "003": 1},
            "2": {"004": 1},
        }
        mapped, unmapped = remap_qrels(
            qrels, {"001": "123", "002": "456", "004": "789"}
        )
        self.assertEqual(mapped, {"1": {"123": 2, "456": 0}, "2": {"789": 1}})
        self.assertEqual(unmapped, 1)

    def test_remap_qrels_uses_highest_label_for_shared_pmid(self):
        qrels = {"1": {"001": 0, "002": 2, "003": 1}}
        mapped, unmapped = remap_qrels(
            qrels, {"001": "123", "002": "123", "003": "456"}
        )
        self.assertEqual(mapped, {"1": {"123": 2, "456": 1}})
        self.assertEqual(unmapped, 0)

    def test_remap_qrels_empty_mapping_reports_all_unmapped(self):
        mapped, unmapped = remap_qrels({"1": {"001": 2, "002": 0}}, {})
        self.assertEqual(mapped, {"1": {}})
        self.assertEqual(unmapped, 2)


if __name__ == "__main__":
    unittest.main()
