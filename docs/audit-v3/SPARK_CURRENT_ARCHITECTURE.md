# SPARK — البنية الحالية (Audit v3)

> **المرجع:** commit `7e101ea` على `main` (2026-12-26). كل ما يلي مستنتج من قراءة كاملة لـ `src/spark/` (23 وحدة، ~3,400 سطر)، و`tests/` (19 ملفاً، 187 اختباراً)، و`Dockerfile`، و`compose.yaml`، و`.github/workflows/ci.yml` — وليس من الوثائق.

## 1. نظرة عامة

SPARK نواة Python **stdlib-only في جوهرها** (اعتماديات `dependencies = []` في `pyproject.toml`) لإدارة أدبيات PubMed محلياً: استيراد تدفقي لـ XML/GZIP، تخزين SQLite مع FTS5، بحث معجمي آمن، دمج RRF كدوال مكتبية، أدلة بتوقيع SHA-256 ومواضع الاقتباس، طبقة شبكة HTTP مقيدة المنشأ، وكابسول قابلية إعادة إنتاج. الإكسرات الاختيارية (faiss، sentence-transformers، mcp SDK، ir-measures) محولات قائمة بذاتها لا تدخل أي خط إنتاج.

**نقطة مركزية لفهم البنية:** توجد **مساران للاستيراد**، والأهم أن **الأقوى منهما (المنسّق) غير موصول بواجهة المستخدم** — الأمر `spark ingest` يستدعي المسار القديم (`cli.py:149`). هذه ليست تفصيلة؛ إنها العقدة التي تدور حولها أغلب فجوات P0/P1.

## 2. طبقات النظام والوحدات

| الطبقة | الوحدات | الحالة المُتحقق منها |
| --- | --- | --- |
| **الاستيراد (قديم)** | `ingest.py` | يعمل: تحليل تدفقي، كاب 8GiB، tombstones، رفض all-empty (`:261-272`) — لكن المقالات غير الصالحة تختفي بلا عدّاد |
| **الاستيراد (منسّق)** | `update_coordinator.py`, `source_manifest.py`, `ingest_journal.py`, `snapshot_manager.py`, `integrity.py` | الكود الأقوى في المستودع (ترتيب، حجر صحي، لقطات ذرية، جورنال داخل القاعدة، بوابة تحقق) — **مكتبة غير موصولة** + عيبين P0 (G-060/G-061) وعيبَي P1 (G-065/G-066) |
| **التخزين** | SQLite: `docs`, `docs_fts` (FTS5 خارجي), `deletion_ledger`, `mesh_terms`, جداول الجورنال | مخطط سليم، WAL غير مفعّل، نسخ staging كامل الملف |
| **الاسترجاع** | `retrieval.py` | FTS5 آمن (`build_fts_query`)، RRF موزون + تتبّع (`:85-164`)، ترتيب حاسم — معجمي فقط، بلا ربط بالقنوات الأخرى |
| **الدلالي (يتيم)** | `semantic.py`, `vector_index.py`, `rerank.py` | محولات سليمة معماريًا (local_files_only، جيلات FAISS بـ SHA-256) — بلا أي مستدعي في خط الإنتاج |
| **MeSH** | `mesh.py` | استيراد descriptor + توسيع مرادفات آمن؛ بلا إصدارات/تقليم، الأشجار مخزنة غير مستخدمة |
| **الأدلة** | `provenance.py` | `verify-evidence`: اقتباس حرفي + إعادة حساب Hاش + `is_deleted` — سليم ومتين |
| **الشبكة** | `http_safe.py`, `fetch.py`, `mcp_registry.py`, `baseline.py` | الأفضل في فئته: DNS pinning + فحص كل redirect قبل الاتصال + كاب 2MiB + `execution_authorized=False` — لكنه metadata-only، بلا rate limiting |
| **التقييم** | `evaluation.py`, `eval_harness.py`, `e0_queries.py` | رياضيات المقاييس صحيحة (تحقق متقاطع مع ir-measures 0.4.3: 16/16 OK) — بلا بيانات أحكام فعلية |
| **القابلية للإعادة** | `run_capsule.py` | هاش + كشف path_escape — سليم |
| **الواجهة** | `cli.py` (11 أمراً) | عقود خروج JSON/exit-codes سليمة — يستدعي المسار القديم |
| **الإعدادات** | `config.py` | فشل مغلق، حدود، HTTPS فقط — سليم |
| **التشغيل** | `Dockerfile`, `compose.yaml`, `ci.yml` | multi-stage، مستخدم غير جذر، compose معزول الشبكة تماماً — الدليل التشغيلي `--help` فقط |

## 3. مخطط البنية الحالية

```mermaid
flowchart TB
    subgraph SOURCES["مصادر البيانات"]
        FTP["NCBI baseline/updates<br/>(XML+GZIP + .md5 sidecars)"]
        MESHXML["MeSH descriptor XML"]
        EUTILS["E-utilities esearch/esummary<br/>(metadata فقط)"]
        REG["MCP registry API<br/>(metadata فقط)"]
    end

    subgraph INGEST["طبقة الاستيراد — مساران"]
        CLI1["spark ingest<br/>(cli.py:149)"] --> LEGACY["ingest_file — المسار القديم<br/>ingest.py"]
        LIB["run_ingestion<br/>(مكتبة فقط، لا CLI)"] --> COORD["update_coordinator<br/>manifest→plan→apply→gate"]
        COORD --> SM["snapshot_manager<br/>staging→promote/rollback"]
        COORD --> SJ["ingest_journal<br/>(جداول داخل اللقطة)"]
        SM --> INTEG["integrity gate<br/>validate_snapshot"]
    end

    FTP -->|يدوي| CLI1
    FTP -->|برمجياً فقط| LIB
    MESHXML --> MESH["mesh-ingest"]
    EUTILS --> SAFE["http_safe<br/>DNS pinning + redirect checks"]
    REG --> SAFE

    subgraph STORE["التخزين (SQLite)"]
        DB[("docs + docs_fts +<br/>deletion_ledger + mesh_terms")]
        SNAP[("snapshots/gen-NNNNNN/<br/>spark.sqlite3 + pointer current")]
    end

    LEGACY --> DB
    SM --> SNAP
    MESH --> DB

    subgraph RETRIEVAL["الاسترجاع"]
        S1["spark search<br/>FTS5 + BM25 (معجمي فقط)"]
        S2["reciprocal_rank_fusion<br/>/ explain_fusion (مكتبية)"]
        S3["semantic.py + vector_index.py<br/>+ rerank.py — بلا مستدعي"]
    end
    DB --> S1
    S1 -.->|لا اتصال فعلي| S2
    S3 -.->|لا اتصال فعلي| S2

    subgraph EVIDENCE["الأدلة والتقييم"]
        EV["verify-evidence<br/>اقتباس + SHA-256"]
        EV2["evaluate / evaluate-trec<br/>MRR/Recall/nDCG + freeze manifest"]
        CAP["capsule create/verify"]
    end
    DB --> EV
    DB --> EV2
    EV2 --> CAP

    classDef broken fill:#ffd6d6,stroke:#b00,color:#900
    class LEGACY,COORD,SM,S1 broken
```

**المخطط الملون:** العناصر الحمراء هي مواضع الفجوات الجوهرية — المسار القديم هو المسار التشغيلي الفعلي (بينما المنسّق الأصلب مكتبة)، والقنوات الدلالية/الدمج غير موصولة.

## 4. تدفق البيانات الفعلي (من المصدر إلى النتيجة)

1. **الوصول إلى الملفات:** يدوي بالكامل — لا أمر تنزيل FTP في SPARK؛ `baseline-manifest` يسجل هوية الإصدار metadata-only (مودع فعلياً في `docs/e1_baseline_manifest_pubmed26.json`: pubmed26، 1,334 ملفاً، متسلسل).
2. **التحقق من الهوية:** SHA-256 + حجم عند بناء المانيفست، وMD5 رسمي إن وُجد الـ sidecar (`source_manifest.py:205-219`) — ثم يُعاد فتح الملف للتحليل دون إعادة تحقق (G-066).
3. **التطبيق:** أحداث `("upsert", record)` و`("delete", pmid)`؛ الحذف يفوز داخل الملف؛ tombstone في `deletion_ledger`.
4. **التعديل/الحذف عبر التحديثات:** ترقيم متصل (`UPDATE_START_SEQUENCES = {"26": 1335}`) وقرارات apply/skip/stale/gap/supersede.
5. **البحث:** نص حر → تعبير FTS5 مقتبس → `bm25()` → تعادل حاسم بـ PMID صاعداً؛ توسيع MeSH اختياري بالمرادفات.
6. **الأدلة:** `verify-evidence` يعيد بناء هاش السجل ويبحث الاقتباس الحرفي بمواضع code-point.

## 5. ما يعمل فعلاً (مُثبت بالتنفيذ)

- 187 اختباراً OK (skipped=2) على Python 3.12.16 مع الإكسرات؛ ruff نظيف؛ `compileall` نظيف.
- التحقق المتقاطع للمقاييس مع ir-measures 0.4.3: 16/16 OK **بعد التثبيت اليدوي** (خامل في CI — G-079).
- سلامة الحذف/tombstone، كاب فك الضغط، أمان FTS5، SSRF/DNS pinning، الكابسول، مقاييس التقييم — كلها مُختبَرة سلوكياً.
- CI: 280 تشغيلاً، آخر تشغيل على main (`51965338685`) ناجح؛ مصفوفة 3.12–3.15 + مهام extras منفردة + بناء حاوية دون نشر.

## 6. ما لا يعمل / غير موصول (مُثبت)

- المنسّق بلا CLI (G-062)؛ ويرقّي ملفات صفرية القبول (G-060) وتُحذف فيها السجلات غير الصالحة صامتة (G-061).
- الهجين (دلالي/متجهات/إعادة ترتيب) غير مدمج (G-067)؛ لا خادم MCP (G-064) واختبار SDK لا يعمل مع الإصدار المثبت (G-063).
- لا رقم جودة واحد مُقاس على بيانات حقيقية (G-068)؛ E0 فارغ (G-069)؛ النطاق الكامل غير مثبت (G-070).
- التشغيل دون شبكة في الحاوية مُثبت بـ `--help` فقط (G-078).

## 7. حدود المسؤوليات — التقييم

حدود الطبقات **واضحة ومحترمة** في الكود (استيراد ↔ تخزين ↔ استرجاع ↔ أدلة ↔ شبكة ↔ إعدادات، مع اعتماديات اتجاهية سليمة). المشكلة ليست في الخلط بل في **الانفصال الزائد**: المنسّق مكتمل بذاته، والمحولات الدلالية مكتملة بذاتها، والدمج مكتبة — لكن لا يوجد **مركّب (orchestrator)** يجمعها في مسار واحد من المصدر إلى النتيجة. البنية مناسبة لحجم الكود الحالي، والمكونات قابلة للتشغيل والاختبار المستقل (مثبت بالاختبارات)، والقرارات التقنية الأساسية (stdlib-core، SQLite، fail-closed) حديثة وسليمة وغير بحاجة للاستبدال — تحتاج **اكتمال وتوصيل**، لا هندسة جديدة.

## 8. الإحالات

- العيوب بأدلتها: `docs/audit-v3/SPARK_GAP_AND_RISK_REGISTER.md`
- سجل الأدلة والتنفيذ: `docs/audit-v3/SPARK_AUDIT_EVIDENCE.md`
- البنية المستهدفة والتغييرات المبررة: `docs/audit-v3/SPARK_TARGET_ARCHITECTURE.md`
