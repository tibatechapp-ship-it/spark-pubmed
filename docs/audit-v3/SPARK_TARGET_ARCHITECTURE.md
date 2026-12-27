# SPARK — البنية المعمارية المستهدفة (Audit v3)

> **المبدأ الحاكم:** لا إعادة بناء — البنية القائمة سليمة الأعضاء وتحتاج **اكتمال وتوصيل وقياس**. كل تغيير أدناه له سبب مُثبت (الفجوة المقابلة في `SPARK_GAP_AND_RISK_REGISTER.md`) وبدائل مرفوضة موثقة (في `SPARK_TECHNOLOGY_DECISIONS.md`).

## 1. المخطط المستهدف

```mermaid
flowchart TB
    subgraph SRC["مصادر (كما هي)"]
        FTP["NCBI baseline + daily updates<br/>XML+GZIP + md5 sidecars"]
        MESH["MeSH XML/RDF (NLM)"]
        APIs["E-utilities / OpenAlex / ECitMatch<br/>(تدفق استشهادات، مُخزَّن)"]
    end

    subgraph PIPELINE["مسار الاستيراد الوحيد (موحّد)"]
        ACQ["acquisition<br/>تنزيل FTP + rate limiting + md5 gate"]
        MAN["source_manifest<br/>+ hash-bound-to-parsed-bytes (G-066)"]
        CO["update_coordinator<br/>+ عدادات invalid + رفض صفر-قبول (G-060/G-061)"]
        SM["snapshot_manager<br/>+ rollback مقفل ومُتحقق (G-065)<br/>+ staging بالـ Backup API (G-076)"]
        IG["integrity gate<br/>+ محاذاة 1:1 + عيّنة عشوائية (G-074/G-075)"]
        MAN --> CO --> SM --> IG
    end

    subgraph STORE["التخزين"]
        SNAP[("snapshots/gen-NNN<br/>SQLite + journal + tombstones")]
        VIDX[("vector generations<br/>مرتبط بـ snapshot_generation")]
        MIDX[("mesh_terms + versions + trees")]
        IRIDX[("اختياري: Tantivy index<br/>ثانوي قابل لإعادة البناء")]
    end
    IG --> SNAP
    MESH --> MIDX
    SNAP -->|بناء offline| VIDX
    SNAP -.->|مقارنة معيارية فقط| IRIDX

    subgraph RETRIEVE["طبقة الاسترجاع الموحّدة"]
        QP["query understanding<br/>(MeSH expand هرمي اختياري)"]
        CH1["قناة معجمية<br/>FTS5/BM25"]
        CH2["قناة دلالية<br/>MedCPT / BGE-m3 (local-only)"]
        CH3["قناة متجهية<br/>sqlite-vec أو FAISS"]
        FUS["weighted RRF + explain_fusion<br/>(أوزان معلنة في كل نتيجة)"]
        RR["rerank اختياري<br/>MedCPT-CrossEncoder، ميزانية زمنية"]
        QP --> CH1 & CH2 & CH3 --> FUS --> RR
    end
    SNAP --> CH1
    VIDX --> CH3
    MIDX --> QP

    subgraph EVID["الأدلة والتقييم"]
        EV["evidence service<br/>اقتباس + هاش + سياق + استشهادات"]
        EVAL["evaluation service<br/>E0 + TREC CDS + ir-measures crosscheck<br/>+ freeze manifests + latency"]
        CAP["run capsule"]
    end
    SNAP --> EV
    FUS --> EVAL

    subgraph SERVE["الخدمة والتشغيل"]
        CLI["CLI (11+ أمراً) — المسار الرسمي عبر المنسّق"]
        MCP["MCP server (SDK v2)<br/>أدوات قراءة فقط + بوابة موافقة"]
        OBS["observability<br/>structlog + prometheus-client"]
        DOCKER["حاوية offline<br/>digest-pinned + SBOM + HEALTHCHECK"]
    end
    CLI --> PIPELINE
    CLI & MCP --> RETRIEVE
    RETRIEVE --> EVID
    OBS -.-> CLI & MCP
```

## 2. مصير كل مكوّن قائم

| المكوّن | القرار | السبب (الفجوة/الدليل) |
| --- | --- | --- |
| `ingest.py` (المحلل والكاب والـ tombstones) | **يبقى جوهراً** | محلل معياري واحد لكل المسارات؛ إصلاح G-061 فيه يصلح الطرفين |
| `update_coordinator.py` | **يبقى ويُصلَّح ويُوصل بـ CLI** | أصلب جزء في المستودع؛ G-060/061/062/066 |
| `source_manifest.py`, `ingest_journal.py` | **يبقيان** | عقود هوية ومتابعة سليمة؛ إضافة عدادات فقط |
| `snapshot_manager.py` | **يبقى ويُصلَّح** | الترقية الذرية ممتازة؛ G-065/G-076 |
| `integrity.py` | **يبقى ويُشدد** | البوابة صحيحة المبدأ؛ G-074/G-075 |
| `retrieval.py` (FTS + RRF) | **يبقى** ويصبح قناةً داخل واجهة موحدة | G-067 — الواجهة الجديدة تجمعه لا تُلغيه |
| `semantic.py`, `rerank.py`, `vector_index.py` | **تبقى كواجهات** وتُملأ بنماذج جاهزة (MedCPT/BGE) | G-067/G-080 — استبدال النموذج لا الكود |
| `mesh.py` | **يبقى ويُوسّع** | إضافة إصدارات + أشجار (G-072) |
| `http_safe.py`, `fetch.py`, `mcp_registry.py`, `baseline.py` | **تبقى** + rate limiter | G-073/G-077 |
| `evaluation.py`, `eval_harness.py`, `e0_queries.py` | **تبقى وتُغذّى بيانات** | G-068/069 — البنية جاهزة |
| `cli.py`, `config.py`, `run_capsule.py` | **تبقى وتُمدّد** | أوامر hybrid/evaluate-wiring؛ G-085 للسجلات |
| `Dockerfile`/`compose`/`ci.yml` | **تبقى وتُشدد** | G-078/G-079/G-091 |
| Pyserini/OpenSearch/Meilisearch/Milvus/hnswlib | **لا تدخل** | مرفوضة موثقاً |

**المكوّنات الجديدة المطلوبة فقط:** (1) واجهة قنوات موحدة + مركّب استرجاع، (2) خادم MCP للقراءة فقط، (3) acquisition/تنزيل FTP ببوابة md5، (4) طبقة مراقبة رقيقة، (5) فهرس ثانوي اختياري Tantivy بعد البوابة المعيارية.

## 3. تدفق البيانات المستهدف (المصدر → النتيجة والأدلة)

1. **الاكتساب:** تنزيل تدفقي من FTP مع تحقق md5 الرسمي لكل ملف قبل لمس أي سجل، ومحدد معدل لـ E-utilities.
2. **الهوية:** SHA-256 **مرتبط بالبايتات المُحلَّلة** (G-066) — المانيفست والمحلل يشتركان في نفس المقبض/الإعادة-التحقق.
3. **التطبيق:** أحداث upsert/delete/invalid الثلاثة كلها **معدودة** (G-061)؛ رفض صفر-قبول (G-060)؛ الحذف يفوز؛ tombstone بعقد موحد موثق.
4. **الترقية:** staging → بوابة (محاذاة 1:1 + عيّنة عشوائية مُبذّرة) → ترقية ذرية → جيل جديد؛ التراجع مقفل ومُتحقق (G-065).
5. **الفهرسة الثانوية (اختيارية):** بناء المتجهات/المعجمي الثانوي **من الجيل المُرقّى** برقمه، مع ربط manifests (G-086) — الفهرس دائماً قابل لإعادة البناء من SQLite (المصدر).
6. **الاسترجاع:** استعلام → قنوات (معجمي حاضر دائماً؛ دلالي/متجهي إن وُجدت النماذج المُجهزة محلياً) → RRF موزون بأوزان معلنة → إعادة ترتيب اختيارية بميزانية زمنية → نتائج تحمل أثراً كاملاً لقنواتها.
7. **الأدلة:** كل نتيجة قابلة للتحقق بـ `verify-evidence` (هاش + اقتباس حرفي)، وكل تقييم مُجمَّد بـ freeze manifest + capsule.

## 4. تكامل BM25 ↔ الدلالي ↔ RRF ↔ إعادة الترتيب

- **القنوات عناصر مكتوبة (typed objects)**: `ChannelRanking{channel, pmid, rank, score}` — لا قوائم خام متشابكة.
- **الأوزان إعدادات معلنة** (`SPARK_HYBRID_WEIGHTS`) وتظهر في كل نتيجة عبر `explain_fusion` الموجود — لا قيم سحرية.
- **المصدر الوحيد للحقيقة هو SQLite**؛ القناتان الدلالية/المتجهية تُبنى منه وتُحذف وتبنى — لا تحرير مباشر أبداً.
- **إعادة الترتيب دائماً اختيارية**: `--rerank` مع حد مرشحين ≤200 (كما في `rerank.py:22`) وميزانية p95 مطلوبة في القبول؛ الافتراض بلاها حتى تثبت القيمة على CDS.
- **لماذا RRF لا تعلم المعاملات:** لا توجد بيانات أحكام كافية لتعلم أوزان؛ RRF حتمية قابلة للتفسير وتُحدث دون إعادة تدريب — قرار موثق ببديل مرفوض.

## 5. دورة حياة الفهرسة والتحديث والحذف

| الحالة | العقد المستهدف |
| --- | --- |
| baseline جديد | rebuild fresh عبر المنسّق؛ الجيل القديم يبقى قابلاً للتراجع |
| تحديث يومي | incremental: staging من Backup API (G-076) → تطبيق مرتّب متصل → بوابة → ترقية |
| حذف NLM | DeleteCitation → حذف من docs/fts + ledger، يفوز داخل الملف، يمنع الإحياء بلا `--allow-reinstate` |
| إحياء رسمي | عبر `allow_reinstate=True` فقط مع تحقق إصدار أحدث — عقدين موحّدان بين المسارين (G-083) |
| فشل ملف | حجر صحي مع سبب؛ اللقطة النشطة لا تُمس؛ استئناف من آخر تسلسل متصل |
| نزول إصدار MeSH | جدول إصدارات + حذف حسب الإصدار (G-072) |

## 6. استراتيجية التقييم والاختبارات (الملخص — التفصيل في وثيقتي القبول والأدلة)

هرم: unit (عقد fail-closed) → integration (مسارا الاستيراد والاسترجاع) → E2E (CLI + حاوية offline) → جودة (E0 + TREC CDS 2014–2016 بمقاييس Recall@k/P@k/MRR@10/nDCG@10 عبر ir-measures متقاطع) → أمان (SSRF/FTS/MCP/كابسول) → أداء (زمن/ذاكرة على 1M+). بروتوكول قابل لإعادة الإنتاج: قاعدة بيانات مرجعية مُبذّرة + عتاد موصوف + 3 جولات دافئة + freeze manifests مودعة.

## 7. الأمان والعزل والتشغيل دون اتصال

- **الحاضرة تزيد لا تستبدل:** طبقة `http_safe` تبقى؛ الإضافات: سقف استجابة داخلي (G-077)، rate limiting (G-073)، تعطيل SOCKS (عدم تضمين PySocks في أي lockfile).
- **MCP:** أدوات قراءة فقط، `execution_authorized=false` ثابتاً، موافقة المضيف وفق مواصفة البروتوكول، وصف الأدوات يُعامل كمدخل غير موثوق.
- **الحاوية:** digest pinning للصورة الأساسية، SBOM في CI، HEALTHCHECK، واختبار offline إلزامي (ingest→search→eval بشبكة none) — لا يكفي `--help` (G-078).
- **النماذج:** `local_files_only=True` و`trust_remote_code=False` كما في المحولات القائمة — تُضاف اختبارات تمنع أي محاولة شبكة.

## 8. الأداء والتوسع والمراقبة

- **نقطة التوسع الأولى هي I/O النسخ لا البحث:** استبدال `copyfile` بالـ Backup API (G-076) يخفض التحديث اليومي من O(الحجم الكامل) إلى O(التغيير تقريباً).
- **أهداف قابلة للقياس (تُجمَّد في القبول):** بحث p95 ≤ 300ms على 1M سجل CPU؛ استيراد baseline ضمن نافذة زمنية موصوفة العتاد؛ rerank top-50 ≤ 5s CPU (تُقاس لا تُدّعى).
- **المراقبة (المرحلة 5):** structlog JSON، عدادات prometheus-client (طلبات، زمن، حجم snapshot، أخطاء بوابة)، تتبع OTel اختياري؛ كلها في الحاوية نفسها بلا خدمات خارجية.
- **التوسع الأفقي:** خارج النطاق القصير المدى بقرار موثق — SQLite الملف الواحد + اللقطات تخدم حالة «محلي/offline»؛ خادم متعدد المستخدمين يفتح سؤال نسخ كامل يُحسم في ADR لاحق عند ظهور الطلب الفعلي.

## 9. لماذا هذه البنية وليست غيرها (خلاصة الأسباب)

كل عنصر محفوظ أثبت سلامته بالاختبارات والبروبات؛ كل إضافة تستجيب لفجوة معدودة برقم؛ وكل بديل جاهز أُدخل عند طبقة واجهة قائمة بدل استبدال — فالنتيجة أقل كوداً جديداً ممكن، ومخاطر أقل، ومسار قبول قابل للقياس في `SPARK_ACCEPTANCE_CRITERIA.md`.
