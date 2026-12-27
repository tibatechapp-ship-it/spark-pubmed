# SPARK — سجل الأدلة ومصادر التحقق (Audit v3)

> **مبدأ السجل:** كل استنتاج في هذا التدقيق يُرجع إلى واحد من: (أ) أثر تنفيذي في هذه البيئة، (ب) إحصاء سطري `ملف:سطر` على commit `7e101ea`، (ج) مصدر خارجي مفتوح فعلاً برابطه، أو (د) يُعلن صراحة «غير قابل للتحقق». الملفات التنفيذية مودعة في `docs/audit-v3/evidence/`.

## 1. بيئة التدقيق وقاعدة الكود

| العنصر | القيمة |
| --- | --- |
| قاعدة الكود | `main` @ `7e101ea` («docs: document evaluate-trec, validate-e0 and baseline-manifest commands in README») |
| بيئة التنفيذ | Linux 5.10 x86_64، Python 3.12.16 (بيئة افتراضية معزولة)، بدون Docker محلياً |
| الاستنساخ | استنساخ واحد للقراءة؛ **الرمز المرفق استُخدم للسحب فقط ثم أُزيل من `.git/config` (تحقق `grep ghp_ .git/config` = 0)**، ولا يوجد أي `git push` من هذه البيئة |
| تعامل مع PR #15 المنشور | نُزّل محلياً (فرع `audit-v3-previous`) ثم أُغلق **غير مدمج** وحُذف فرعه البعيد (PATCH state=closed؛ DELETE ref → HTTP 204؛ التحقق: 0 PRs مفتوحة) — وفق تعليمات «لا نشر أي خطة على GitHub» |

## 2. حالة المستودع عبر API (بتاريخ 2026-12-26)

- `GET /repos/...` → خاص، آخر دفع `2026-12-26T15:19:09Z`، فرع `main`.
- `GET /pulls?state=all` → 15 PR: مدمجة #1,5,6,7,8,9,10,11,12,13,14؛ غير مدمجة #2,#3,#4,#15.
- `GET /actions/runs` → 280 تشغيلاً؛ آخر تشغيل main: `51965338685` ناجح على `7e101ea`؛ تشغيلات فرع المسودة `51967142995`/`51967043955` ناجحة (قبل الإغلاق).
- CI تعريفياً: مصفوفة 3.12–3.15 + `optional-vector` (3.14) + `optional-mcp-sdk` (3.15) + `container` (بناء دون نشر + `--network none --help` فقط — `ci.yml:94`).

## 3. التنفيذ الفعلي في بيئة التدقيق (الأدلة المودعة)

| الأمر | النتيجة | الأثر المودع |
| --- | --- | --- |
| `pip install -e ".[vector,mcp]"` | نجاح؛ faiss-cpu 1.16.1، mcp 2.4.1 | `evidence/PIP_FREEZE_AUDIT_ENV.txt` |
| `python3 -m unittest discover -s tests -v` | **Ran 187 tests — OK (skipped=2)** | `evidence/TEST_RUN_FULL_PY312.log` |
| `python3 -m ruff check src tests` | All checks passed | داخل سجل الجلسة |
| `python3 -m compileall -q src tests` | exit 0 | — |
| `pip install ir-measures==0.4.3` ثم `unittest tests.test_eval_harness -v` | **16/16 OK — التحقق المتقاطع نُفّذ فعلاً** (كان خاملاً) | سجل الجلسة |
| `python3 -c "from mcp import FastMCP"` مع 2.4.1 مثبتة | **ImportError**: «FastMCP was renamed to MCPServer … see the migration guide» | يثبت G-063 |
| `python3 -I /home/z/my-project/scripts/probe_audit_v3.py` | أثبت P0-A (ترقية صفر-قبول) وP0-B (سجلات صامتة) وP1-A (مسبار المحاذاة) | `evidence/PROBE_AUDIT_V3_OUTPUT.txt` |

**التخطيان الاثنان في 3.12:** التحقق المتقاطع (قبل تثبيت ir-measures — عولج ثم تحقق) واختبار MCP SDK (لا يعمل مع أي إصدار مثبت — G-063).

## 4. إحصاءات سطرية للادعاءات المحورية (القراءة على `7e101ea`)

| الادعاء/العيب | الموقع | الحكم |
| --- | --- | --- |
| CLI يستدعي المسار القديم | `src/spark/cli.py:23,148-149` | مؤكد (قراءة كاملة؛ لا مرجع لـ `run_ingestion`) |
| حارس events==0 | `src/spark/update_coordinator.py:287-288` مع `:255-257` | مؤكد + بروب |
| إسقاط السجلات غير الصالحة | `src/spark/ingest.py:116-122`؛ `update_coordinator.py:65-72` | مؤكد + بروب |
| رفض all-empty في المسار القديم | `src/spark/ingest.py:261-272` | مؤكد + بروب مقارن |
| rollback بلا قفل | `src/spark/snapshot_manager.py:118-132` مقابل `update_coordinator.py:354` | مؤكد قراءة |
| هاش عند البناء وتحليل لاحق | `src/spark/source_manifest.py:197` ← `update_coordinator.py:251` | مؤكد قراءة |
| مسبار المحاذاة (عدد+أيتام فقط) | `src/spark/integrity.py:98-105` | مؤكد + بروب |
| عيّنة الهاش ORDER BY pmid LIMIT 25 | `src/spark/integrity.py:19,132-136` | مؤكد قراءة |
| كاب فك الضغط 8GiB | `src/spark/ingest.py:17,20-55`؛ مستخدم في mesh والمنسّق | مؤكد |
| DNS pinning + SNI + IPv6-mapped | `src/spark/http_safe.py:48-68,93-109` | مؤكد + اختبارات zero-hits |
| كاب 2MiB و`execution_authorized=false` | `src/spark/mcp_registry.py:16,41-47,121` | مؤكد |
| نسخ staging كامل الملف | `src/spark/snapshot_manager.py:78-82` | مؤكد قراءة |
| tombstone: skip مقابل abort | `src/spark/ingest.py:213-217` مقابل `update_coordinator.py:258-264` | مؤكد قراءة |
| ترقيم 2026 = `{"26": 1335}` | `src/spark/source_manifest.py:41` | مؤكد |
| متوسط محاذاة FTS JOIN وترتيب حاسم | `src/spark/retrieval.py:68-73` | مؤكد |
| RRF موزون + فحوص معاملات | `src/spark/retrieval.py:85-164` | مؤكد + اختبارات |
| وثائق فارغة E0 | `docs/e0/queries.template.csv`, `judgments.template.csv` | مؤكد (فحص محتوى) |
| مانيفست baseline مودع | `docs/e1_baseline_manifest_pubmed26.json` (1334، متسلسل) | مؤكد (قراءة JSON) |

## 5. مصادر التقنيات الخارجية (فُتحت فعلاً بتاريخ التدقيق)

- SQLite FTS5 (bm25/rank): https://www.sqlite.org/fts5.html — عامة الملكية: https://www.sqlite.org/copyright.html
- PyPI JSON (إصدارات/تراخيص محققة): `https://pypi.org/pypi/<pkg>/json` لـ: tantivy (0.27.0, 2026-10-22)، ir-measures (0.4.3)، faiss-cpu (1.16.1, 2026-12-04)، sqlite-vec (0.1.9, 2026-03-31)، mcp (2.4.1, 2026-12-23)، sentence-transformers (6.3.0)، pytrec-eval-terrier (0.5.11)، ranx (0.3.21)، pyserini (2.5.0)، duckdb (2.0.1)، dvc (3.68.0)، structlog (26.1.0)، pydantic-settings (2.16.4)، lxml (6.2.1)، hnswlib (0.8.0/2023)، milvus (2.3.9/2024-11)، entrezpy (2.1.3/2021)، biopython (1.89)، opentelemetry-sdk (1.46.2)، prometheus-client (0.27.0)
- MCP SDK v2 migration (رسالة الترحيل الرسمية عند الاستيراد الفاشل): https://py.sdk.modelcontextprotocol.io/v2/migration/ — والمواصفة/Aمان: https://modelcontextprotocol.io/specification/latest — السجل: https://github.com/modelcontextprotocol/registry
- NCBI E-utilities سياسة المعدل والمفاتيح: https://www.ncbi.nlm.nih.gov/books/NBK25497 — أدوات: https://www.ncbi.nlm.nih.gov/books/NBK25499 — تنزيل PubMed/README baseline: https://pubmed.ncbi.nlm.nih.gov/download/ — قائمة FTP المفحوصة حياً (pubmed26n0001.xml.gz + .md5): https://ftp.ncbi.nlm.nih.gov/pubmed/baseline/
- MeSH: التحميل https://www.nlm.nih.gov/databases/download/mesh.html — إصدار 2026: https://www.nlm.nih.gov/pubs/techbull/jf26/brief/jf26_MeSH_RDF_2026_DSrelease.html — RDF: https://id.nlm.nih.gov/mesh — UMLS الترخيص: https://www.nlm.nih.gov/research/umls/knowledge_sources/metathesaurus/release/license_agreement.html
- TREC CDS: https://www.trec-cds.org/2016.html و qrels 2015: https://trec.nist.gov/data/clinical/qrels-treceval-2015.txt — ir_datasets PMC: https://ir-datasets.com/pmc.html
- نماذج (بطاقات HF): ncbi/MedCPT-{Query,Article}-Encoder و MedCPT-Cross-Encoder (public-domain tag)، BAAI/bge-m3 (MIT)، intfloat/e5-large-v2 (MIT)، allenai/specter2 (Apache-2.0)، microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract (MIT)
- OWASP: SSRF Cheat Sheet (فحص HTTP 200): https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html — XXE: https://owasp.org/www-community/vulnerabilities/XML_External_Entity_Injection
- uv cache: https://docs.astral.sh/uv/concepts/cache/ — Docker HEALTHCHECK: https://docs.docker.com/reference/dockerfile/#healthcheck

## 6. ما تعذر التحقق منه (مُعلن صراحة)

1. **أرقام ROADMAP_PROGRESS التجريبية** (CDS 2015: 30 موضوعاً/37,807 حكماً؛ 1,200 سجل حي): السكربتات والمخرجات بقيت في `/tmp` ولم تُودع — غير قابلة لإعادة الإنتاج (G-068/G-070).
2. **CI على 3.13/3.14/3.15 والخلايا الاختيارية** أُثبت عبر سجلات GitHub فقط (لا تتوفر بيئات محلية معادلة)؛ Docker غير متاح محلياً فلم يعاد بناء الحاوية.
3. **عدد نجوم سوق المشاركين وأرقام مقالة PMIDs في `COMPETITIVE_LANDSCAPE.md`** — خارج نطاق التحقق ولم تُستخدم في أي حكم هنا (وقاعدة العمل تمنع تسمية المنافسين أصلاً).
4. **إصدارات PyPI المستقبلية** ونزول إصدارات NLM القادمة (فبراير 2027) — متوقعة لا مثبتة.
5. **بطاقات بعض النماذج على HF** واجهت تقييداً مؤقتاً في الوصول أثناء التدقيق — ما لم يفتح مباشرة وُسم UNVERIFIED في قرارات التقنيات ولم يُعتمد.

## 7. سجل تتبع هذا التدقيق نفسه

- أدوات: قراءة كاملة للكود (23 وحدة + وثائق التشغيل)، 3 وكلاء بحث/فحص (خرائط الاختبارات، استخراج الادعاءات، مسح التقنيات بمصادرها)، ثم تحقق يدوي مستقل لكل ادعاء حرج قبل كتابته.
- السكربتات المودعة: `/home/z/my-project/scripts/probe_audit_v3.py` (بروبات الأدلة)؛ سجلات البيئة: `/home/z/my-project/audit-logs/test_run_full_312.log`.
- نسخة المستخدم من كل تقارير هذا المجلد مودعة أيضاً في `/home/z/my-project/download/spark-audit-v3/`.
