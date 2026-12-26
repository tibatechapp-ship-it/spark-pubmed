"""Tests for bounded metadata-only PubMed E-utilities search."""
from __future__ import annotations

import unittest
from unittest.mock import patch

from spark.fetch import MAX_RESULT_LIMIT, _esummary_record, search_pubmed

ESEARCH = {
    "esearchresult": {
        "count": "2",
        "idlist": ["111", "222"],
    }
}
ESUMMARY = {
    "result": {
        "uids": ["111", "222"],
        "111": {
            "title": "Heart failure outcomes",
            "fulljournalname": "Circulation",
            "pubdate": "2026 Jan",
            "articleids": [
                {"idtype": "doi", "value": "10.1/alpha"},
                {"idtype": "pmc", "value": "PMC1"},
            ],
            "authors": [{"name": "Doe J"}, {"name": "Roe A"}],
        },
        "222": {
            "title": "Second study",
            "source": "J Med Libr Assoc",
            "articleids": [{"idtype": "pmcid", "value": "PMC2"}],
        },
    }
}


class TestPubmedSearch(unittest.TestCase):
    def test_happy_path_merges_esearch_and_esummary_in_relevance_order(self) -> None:
        with patch(
            "spark.fetch._fetch_json", side_effect=[ESEARCH, ESUMMARY]
        ) as fetch:
            results = search_pubmed("heart failure", limit=2)
        self.assertEqual(fetch.call_count, 2)
        self.assertIn("esearch.fcgi", fetch.call_args_list[0].args[0])
        self.assertIn("esummary.fcgi", fetch.call_args_list[1].args[0])
        self.assertIn("retmax=2", fetch.call_args_list[0].args[0])
        self.assertIn("tool=spark-retrieval", fetch.call_args_list[0].args[0])
        self.assertEqual([item["pmid"] for item in results], ["111", "222"])
        self.assertEqual(results[0]["doi"], "10.1/alpha")
        self.assertEqual(results[0]["pmcid"], "PMC1")
        self.assertEqual(results[0]["authors"], ["Doe J", "Roe A"])
        self.assertEqual(results[1]["journal"], "J Med Libr Assoc")
        self.assertEqual(results[1]["pmcid"], "PMC2")
        self.assertFalse(results[0]["quote_verified"])

    def test_no_hits_return_empty_list_without_esummary_call(self) -> None:
        empty = {"esearchresult": {"count": "0", "idlist": []}}
        with patch("spark.fetch._fetch_json", return_value=empty) as fetch:
            self.assertEqual(search_pubmed("xyzzynohits"), [])
        self.assertEqual(fetch.call_count, 1)

    def test_invalid_query_or_limit_fails_closed_before_network(self) -> None:
        with patch("spark.fetch._fetch_json") as fetch:
            with self.assertRaises(ValueError):
                search_pubmed("   ")
            with self.assertRaisesRegex(ValueError, "512"):
                search_pubmed("a" * 513)
            with self.assertRaisesRegex(ValueError, "between 1 and"):
                search_pubmed("heart", limit=0)
            with self.assertRaisesRegex(ValueError, "between 1 and"):
                search_pubmed("heart", limit=MAX_RESULT_LIMIT + 1)
            fetch.assert_not_called()

    def test_malformed_payloads_fail_closed(self) -> None:
        with patch("spark.fetch._fetch_json", return_value={"items": []}):
            with self.assertRaisesRegex(ValueError, "esearchresult"):
                search_pubmed("heart")
        with patch(
            "spark.fetch._fetch_json",
            return_value={"esearchresult": {"error": "term too complex"}},
        ):
            with self.assertRaisesRegex(ValueError, "term too complex"):
                search_pubmed("heart")
        with patch(
            "spark.fetch._fetch_json", return_value={"esearchresult": {"idlist": "nope"}}
        ):
            with self.assertRaisesRegex(ValueError, "idlist"):
                search_pubmed("heart")
        with patch(
            "spark.fetch._fetch_json",
            side_effect=[ESEARCH, {"result": None}],
        ):
            with self.assertRaisesRegex(ValueError, "esummary"):
                search_pubmed("heart")

    def test_api_key_is_forwarded_when_configured(self) -> None:
        with patch(
            "spark.fetch.load_settings"
        ) as settings, patch(
            "spark.fetch._fetch_json", side_effect=[ESEARCH, ESUMMARY]
        ) as fetch:
            settings.return_value.pubmed_base = "https://eutils.ncbi.nlm.nih.gov"
            settings.return_value.pubmed_timeout_seconds = 15.0
            settings.return_value.pubmed_api_key = "secret-key"
            search_pubmed("heart")
        self.assertIn("api_key=secret-key", fetch.call_args_list[0].args[0])


class TestEsummaryRecord(unittest.TestCase):
    def test_malformed_fields_are_neutralized(self) -> None:
        record = _esummary_record(
            {"title": "T", "articleids": ["bad", {"idtype": "doi", "value": 5}, None]},
            "999",
        )
        self.assertEqual(record["pmid"], "999")
        self.assertEqual(record["doi"], "")
        self.assertEqual(record["authors"], [])


if __name__ == "__main__":
    unittest.main()
