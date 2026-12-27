from __future__ import annotations

import gzip

import pytest

from scripts.trec_pmc_ids import load_pmc_to_pmid, remap_qrels


@pytest.mark.parametrize("compressed", [False, True])
def test_load_pmc_to_pmid_ignores_missing_pmids(tmp_path, compressed):
    suffix = ".csv.gz" if compressed else ".csv"
    path = tmp_path / f"PMC-ids{suffix}"
    opener = gzip.open if compressed else open
    with opener(path, "wt", encoding="utf-8", newline="") as stream:
        stream.write("PMCID,PMID\n")
        stream.write("PMC001,123\n")
        stream.write("PMC002,0\n")
        stream.write("PMC003,\n")
    assert load_pmc_to_pmid(path) == {"001": "123"}


def test_remap_qrels_preserves_topics_and_counts_unmapped():
    qrels = {
        "1": {"001": 2, "002": 0, "003": 1},
        "2": {"004": 1},
    }
    mapped, unmapped = remap_qrels(
        qrels, {"001": "123", "002": "456", "004": "789"}
    )
    assert mapped == {"1": {"123": 2, "456": 0}, "2": {"789": 1}}
    assert unmapped == 1


def test_remap_qrels_uses_highest_label_for_shared_pmid():
    qrels = {"1": {"001": 0, "002": 2, "003": 1}}
    mapped, unmapped = remap_qrels(
        qrels, {"001": "123", "002": "123", "003": "456"}
    )
    assert mapped == {"1": {"123": 2, "456": 1}}
    assert unmapped == 0


def test_remap_qrels_empty_mapping_reports_all_unmapped():
    mapped, unmapped = remap_qrels({"1": {"001": 2, "002": 0}}, {})
    assert mapped == {"1": {}}
    assert unmapped == 2
