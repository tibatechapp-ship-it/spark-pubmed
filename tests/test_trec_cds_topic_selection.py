from __future__ import annotations

import unittest

from scripts.trec_topics import select_trec_topics


class TestTrecTopicSelection(unittest.TestCase):
    def test_keeps_all_topics_without_year_caps_or_summary_length_cutoff(self):
        long_summary = " ".join(["clinical"] * 100)
        topics = [
            {"number": str(i), "summary": long_summary if i == 1 else "query"}
            for i in range(1, 36)
        ]
        qrels = {str(i): {"123": 1} for i in range(1, 36)}
        selected, excluded = select_trec_topics(topics, qrels)
        self.assertEqual(len(selected), 35)
        self.assertEqual([topic["number"] for topic in selected], [str(i) for i in range(1, 36)])
        self.assertEqual(excluded, [])

    def test_records_topics_with_empty_summaries(self):
        topics = [
            {"number": "1", "summary": "valid"},
            {"number": "2", "summary": "  "},
        ]
        selected, excluded = select_trec_topics(topics, {"1": {"123": 1}})
        self.assertEqual([topic["number"] for topic in selected], ["1"])
        self.assertEqual(excluded, ["2"])

    def test_fails_instead_of_silently_dropping_topic_without_qrels(self):
        topics = [{"number": "1", "summary": "valid"}]
        with self.assertRaisesRegex(ValueError, "1"):
            select_trec_topics(topics, {})


if __name__ == "__main__":
    unittest.main()
