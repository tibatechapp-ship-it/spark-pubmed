"""Independent re-verification of the PROBE claims made in the SPARK audit package.

Run with: PYTHONPATH=/home/z/my-project/spark-pubmed/src python3 /home/z/my-project/scripts/probe_spark.py
Every probe prints CONFIRMED / REFUTED / PARTIAL with the actual observed output.
"""
from __future__ import annotations

import http.server
import json
import os
import sys
import tempfile
import threading
import xml.etree.ElementTree as ET
from pathlib import Path

REPO_SRC = os.environ.get("SPARK_PROBE_SRC", "/home/z/my-project/spark-pubmed/src")
sys.path.insert(0, REPO_SRC)
os.environ.setdefault("SPARK_PUBMED_API_KEY", "SECRET_TEST_KEY")

from spark import ingest as spark_ingest  # noqa: E402
from spark import mesh as spark_mesh  # noqa: E402
from spark import provenance as spark_prov  # noqa: E402
from spark import retrieval as spark_retrieval  # noqa: E402
from spark import run_capsule as spark_capsule  # noqa: E402
from spark.config import load_settings  # noqa: E402
from spark.fetch import _fetch_json  # noqa: E402

TMP = Path(tempfile.mkdtemp(prefix="spark-probe-"))
results: list[tuple[str, str, str]] = []


def record(name: str, verdict: str, observed: str) -> None:
    results.append((name, verdict, observed))
    print(f"[{verdict}] {name}: {observed}")


DB = str(TMP / "probe.sqlite3")
seed_xml = TMP / "seed.xml"
seed_xml.write_text(
    """<?xml version="1.0"?><PubmedArticleSet><PubmedArticle>
<MedlineCitation><PMID>111</PMID><Article><ArticleTitle>Aspirin cardiovascular outcomes trial</ArticleTitle>
<Abstract><AbstractText>Aspirin reduced events.</AbstractText></Abstract></Article></MedlineCitation>
</PubmedArticle></PubmedArticleSet>""",
    encoding="utf-8",
)
spark_ingest.ingest_file(str(seed_xml), DB)

# PROBE1a: delete-only file raises ValueError
delete_xml = TMP / "delete_only.xml"
delete_xml.write_text(
    '<?xml version="1.0"?><PubmedArticleSet><DeleteCitation><PMID>111</PMID></DeleteCitation></PubmedArticleSet>',
    encoding="utf-8",
)
try:
    spark_ingest.ingest_file(str(delete_xml), DB)
    record("PROBE1a_delete_only_raises", "REFUTED", "no exception raised")
except ValueError as exc:
    record("PROBE1a_delete_only_raises", "CONFIRMED", f"ValueError: {exc}")

# PROBE1b: mixed file keeps deleted PMID searchable
mixed_xml = TMP / "mixed.xml"
mixed_xml.write_text(
    """<?xml version="1.0"?><PubmedArticleSet><PubmedArticle>
<MedlineCitation><PMID>222</PMID><Article><ArticleTitle>New statin meta-analysis</ArticleTitle>
<Abstract><AbstractText>Statin benefit confirmed.</AbstractText></Abstract></Article></MedlineCitation>
</PubmedArticle><DeleteCitation><PMID>111</PMID></DeleteCitation></PubmedArticleSet>""",
    encoding="utf-8",
)
stats = spark_ingest.ingest_file(str(mixed_xml), DB)
hits = [d["pmid"] for d in spark_retrieval.search(DB, "Aspirin", 10)]
record(
    "PROBE1b_deleted_pmid_still_searchable",
    "CONFIRMED" if "111" in hits else "REFUTED",
    f"stats={stats} deleted PMID 111 in search results: {hits}",
)

# PROBE2: table inventory + missing lifecycle tables
import sqlite3

conn = sqlite3.connect(DB)
tables = sorted(r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'"))
conn.close()
has_lifecycle = any(t in tables for t in ("deletion_ledger", "ingestion_runs", "schema_version"))
fts_is_external = "docs_fts_docsize" in tables
record(
    "PROBE2_tables_no_lifecycle",
    "CONFIRMED" if (not has_lifecycle and fts_is_external) else "REFUTED",
    f"tables={tables}",
)

# PROBE3: structured abstract loses Label
structured = TMP / "structured.xml"
structured.write_text(
    """<?xml version="1.0"?><PubmedArticleSet><PubmedArticle>
<MedlineCitation><PMID>333</PMID><Article><ArticleTitle>Structured Trial</ArticleTitle>
<Abstract><AbstractText Label="METHODS">Double-blind RCT.</AbstractText>
<AbstractText Label="RESULTS">No significant difference.</AbstractText></Abstract></Article></MedlineCitation>
</PubmedArticle></PubmedArticleSet>""",
    encoding="utf-8",
)
spark_ingest.ingest_file(str(structured), DB)
conn = sqlite3.connect(DB)
abstract_333 = conn.execute("SELECT abstract FROM docs WHERE pmid='333'").fetchone()[0]
conn.close()
record(
    "PROBE3_labels_lost",
    "CONFIRMED" if ("METHODS" not in abstract_333 and "RESULTS" not in abstract_333) else "REFUTED",
    f"stored abstract = {abstract_333!r}",
)

# Empty-contract probe: all records empty title+abstract -> success dict with imported=0
emptyish = TMP / "all_empty.xml"
emptyish.write_text(
    """<?xml version="1.0"?><PubmedArticleSet><PubmedArticle>
<MedlineCitation><PMID>444</PMID><Article><ArticleTitle></ArticleTitle><Abstract></Abstract></Article></MedlineCitation>
</PubmedArticle><PubmedArticle>
<MedlineCitation><PMID>555</PMID><Article><ArticleTitle></ArticleTitle></Article></MedlineCitation>
</PubmedArticle></PubmedArticleSet>""",
    encoding="utf-8",
)
try:
    stats_empty = spark_ingest.ingest_file(str(emptyish), str(TMP / "empty.sqlite3"))
    record(
        "CONTRACT_all_empty_records_no_error",
        "CONFIRMED" if stats_empty["imported"] == 0 else "REFUTED",
        f"no exception; result={stats_empty} (file with records but zero imported passes silently)",
    )
except ValueError as exc:
    record("CONTRACT_all_empty_records_no_error", "REFUTED", f"raised ValueError: {exc}")

# PROBE4: hostile query via mesh_expand crashes
mesh_src = TMP / "desc.xml"
mesh_src.write_text(
    """<?xml version="1.0"?><DescriptorRecordSet><DescriptorRecord>
<DescriptorUI>D001168</DescriptorUI><DescriptorName><String>Aspirin</String></DescriptorName>
<ConceptList><Concept><TermList><Term><String>Acetylsalicylic Acid</String></Term></TermList></Concept></ConceptList>
</DescriptorRecord></DescriptorRecordSet>""",
    encoding="utf-8",
)
spark_mesh.ingest_mesh(str(mesh_src), DB)
try:
    spark_retrieval.search(DB, 'hello " OR NOT', 10, mesh_expand=True)
    record("PROBE4_mesh_expand_injection", "REFUTED", "no crash")
except ValueError as exc:
    record("PROBE4_mesh_expand_injection", "CONFIRMED", f"ValueError: {exc}")

# PROBE5: contradictory limits load silently
try:
    settings = load_settings(
        {"SPARK_DEFAULT_SEARCH_LIMIT": "5000", "SPARK_MAX_SEARCH_LIMIT": "10"}
    )
    ok = settings.default_search_limit > settings.max_search_limit
    record(
        "PROBE5_config_contradiction",
        "CONFIRMED" if ok else "REFUTED",
        f"default={settings.default_search_limit} > max={settings.max_search_limit} loaded silently",
    )
except ValueError as exc:
    record("PROBE5_config_contradiction", "REFUTED", f"raised ValueError: {exc}")

# PROBE6: title quote rejected because only abstract is searched
ev = spark_prov.verify_evidence(DB, "333", "Structured Trial")
record(
    "PROBE6_title_quote_not_found",
    "CONFIRMED" if ev["quote_found"] is False else "REFUTED",
    f"quote_found={ev['quote_found']} for the literal article title",
)

# PROBE7: search result keys lack journal/year/authors
keys = sorted(spark_retrieval.search(DB, "statin", 5)[0].keys()) if spark_retrieval.search(DB, "statin", 5) else []
record(
    "PROBE7_search_keys_minimal",
    "CONFIRMED" if keys and not {"journal", "year", "authors", "revision"} & set(keys) else "REFUTED",
    f"keys={keys}",
)

# PROBE_CAPSULE: ../ path recorded and accepted
outside = TMP / "outside.txt"
outside.write_text("secret-ish content", encoding="utf-8")
capsule_dir = TMP / "capsule_out"
manifest = spark_capsule.create_capsule(
    capsule_dir / "capsule.json", inputs=[outside], config={}
)
record(
    "PROBE_CAPSULE_parent_path_recorded",
    "CONFIRMED" if ".." in manifest["sources"][0]["path"] else "REFUTED",
    f"recorded path={manifest['sources'][0]['path']!r}",
)
verdict = spark_capsule.verify_capsule(capsule_dir / "capsule.json")
record(
    "PROBE_CAPSULE_outside_accepted",
    "CONFIRMED" if verdict["valid"] else "REFUTED",
    f"verify_capsule valid={verdict['valid']} verified_files={verdict['verified_files']}",
)

# PROBE_XML: XXE + billion-laughs on this interpreter's expat
expat_version = ET.VERSION
xxe = TMP / "xxe.xml"
xxe.write_text(
    '<?xml version="1.0"?><!DOCTYPE r [<!ENTITY xxe SYSTEM "file:///etc/hosts">]><r>&xxe;</r>',
    encoding="utf-8",
)
try:
    list(ET.iterparse(str(xxe)))
    record("PROBE_XML_XXE", "REFUTED", "external entity parsed")
except ET.ParseError as exc:
    record("PROBE_XML_XXE", "CONFIRMED", f"ParseError: {exc}")
except ValueError as exc:
    record("PROBE_XML_XXE", "CONFIRMED", f"ValueError: {exc}")
bl = TMP / "bl.xml"
bl.write_text(
    '<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY a "AAAAAAAABAAAAAAA"><!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;">'
    '<!ENTITY c "&b;&b;&b;&b;&b;&b;&b;&b;"><!ENTITY d "&c;&c;&c;&c;&c;&c;&c;&c;">'
    '<!ENTITY e "&d;&d;&d;&d;&d;&d;&d;&d;"><!ENTITY f "&e;&e;&e;&e;&e;&e;&e;&e;">'
    '<!ENTITY g "&f;&f;&f;&f;&f;&f;&f;&f;"><!ENTITY h "&g;&g;&g;&g;&g;&g;&g;&g;">'
    '<!ENTITY i "&h;&h;&h;&h;&h;&h;&h;&h;"><!ENTITY j "&i;&i;&i;&i;&i;&i;&i;&i;">]>'
    "<lolz>&j;</lolz>",
    encoding="utf-8",
)
try:
    list(ET.iterparse(str(bl)))
    record("PROBE_XML_BILLION_LAUGHS", "PARTIAL", "small bomb parsed (below amplification limit)")
except ET.ParseError as exc:
    record("PROBE_XML_BILLION_LAUGHS", "CONFIRMED", f"ParseError: {exc}")
except ValueError as exc:
    record("PROBE_XML_BILLION_LAUGHS", "CONFIRMED", f"ValueError: {exc}")

# PROBE_REDIRECT: 302 follow + api_key behaviour through the real fetch path
received: list[tuple[str, str]] = []


class SecondHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        received.append(("second_host", self.path))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"ok": true}')

    def log_message(self, *args) -> None:  # silence
        return


class RedirectHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        self.send_response(302)
        self.send_header("Location", "http://127.0.0.1:47615/stolen-path")
        self.end_headers()

    def log_message(self, *args) -> None:
        return


second = http.server.ThreadingHTTPServer(("127.0.0.1", 47615), SecondHandler)
first = http.server.ThreadingHTTPServer(("127.0.0.1", 47614), RedirectHandler)
threading.Thread(target=second.serve_forever, daemon=True).start()
threading.Thread(target=first.serve_forever, daemon=True).start()

# Raw urllib level (what the audit did)
from urllib.parse import urlparse  # noqa: E402
from urllib.request import urlopen  # noqa: E402

with urlopen("http://127.0.0.1:47614/esearch.fcgi?api_key=SECRET_TEST_KEY&db=pubmed", timeout=5) as resp:
    final = urlparse(resp.geturl())
    followed_raw = final.hostname
    key_in_final = "SECRET_TEST_KEY" in (final.query or "")

# Real spark.fetch path: expect ValueError AFTER the second host was contacted
fetch_error = None
try:
    _fetch_json(
        "http://127.0.0.1:47614/esearch.fcgi?api_key=SECRET_TEST_KEY&db=pubmed",
        timeout=5,
        trusted_host="eutils.ncbi.nlm.nih.gov",
    )
except (ValueError, RuntimeError) as exc:
    fetch_error = str(exc)

second_host_contacted = any(h == "second_host" for h, _ in received)
record(
    "PROBE_REDIRECT_302_followed",
    "CONFIRMED" if (followed_raw == "127.0.0.1" and second_host_contacted) else "REFUTED",
    f"raw urlopen followed to {followed_raw}; second host requests={received}; "
    f"api_key forwarded to target query={key_in_final}",
)
record(
    "PROBE_REDIRECT_fetch_checks_after_connect",
    "CONFIRMED" if (second_host_contacted and fetch_error) else "REFUTED",
    f"spark.fetch connected to untrusted host BEFORE rejecting: error={fetch_error!r}",
)

first.shutdown()
second.shutdown()

print("\nexpat:", expat_version, "| python:", sys.version.split()[0])
print("\nSUMMARY:", json.dumps({n: v for n, v, _ in results}, ensure_ascii=False, indent=1))
Path("/home/z/my-project/scripts/probe_results.json").write_text(
    json.dumps(results, ensure_ascii=False, indent=1), encoding="utf-8"
)
