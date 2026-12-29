# SPARK — سجل حالة تنفيذ خارطة الإصلاح (Audit v3 Implementation Status)

> **تحديث 2026-12-29 (تحقق مستقل):** التحقق الحي على `main @ ddade662` يؤكد أن كل ما وثّقه هذا السجل دُمج فعلًا في GitHub عبر سلسلة PRs حتى #60 (73 commit بعد `69649c9`). التحقق المحلي المُعاد تشغيله: pytest **512 ناجح / 9 متجاهل (اختيارية) / 52 subtest**، unittest discover **521 OK (skipped=9)**، `ruff check src tests` نظيف، `compileall` سليم، وCI على GitHub أخضر لرأس main ولترويسات PRs المفتوحة. سطر «المرجع: فرع محلي بلا push» أدناه **أصبح تاريخيًا** — كان صحيحًا لحظة كتابته فقط (2026-12-26) ولم يعد صحيحًا الآن.

> **تحديث 2026-12-28:** طبقة التحصين أعيدت إلى الشجرة ودُمجت فوق `main @ 0674343`، والإصدار `0.1.0` حُزم ودُفع إلى GitHub (اختبارات 322 ناجح / 9 متجاهل / 23 subtest، ruff وmypy نظيفان). سجل `CHANGELOG.md` لإصدار 0.1.0 هو المرجع الحالي للحالة؛ ما دون هذا السطر يوثّق حالة 2026-12-26 كما كانت آنذاك دون تعديل.

> **المرجع:** الفرع المحلي `fix/audit-v3-roadmap` (لا يوجد أي push إلى GitHub). القاعدة: كل بند أدناه إما منفَّذ ومُثبت باختبار/أثر، أو غير منفَّذ ومعلن صراحة مع سببه.

## الحالة الإجمالية عند 2026-12-26

| المرحلة | الحالة | الدليل المركزي |
| --- | --- | --- |
| 1 — سلامة نواة الاستيراد وتوصيلها | **مكتملة** | commit `fix(roadmap): phase-1...`، الاختبارات 225 OK |
| 2 — أساس التقييم | **مكتملة عملياً** (بدون freeze نهائي للأحكام اليدوية) | `docs/e0/queries.csv` صالح 50/50 + 4 تشغيلات مقيسة بأدلة |
| 3 — النطاق الحقيقي ومحرك الاسترجاع | **جزئية** | Backup API منفذ؛ تجربة Tantivy والنطاق الكامل مؤجلة بمعلوم السبب |
| 4 — الهجين وMeSH والأدلة | **مكتملة على مستوى الكود والاختبارات** (بلا نماذج ثقيلة مُقيَّمة) | `hybrid_search` + MeSH versioning + casefold + اختبارات |
| 5 — MCP والمراقبة والحاوية | **معظمها مكتمل** | خادم MCP للقراءة فقط + rate limiter + سقف الجسم + CI fail-on-skip؛ المراقبة/SBOM/digest-pinning غير منفذة |
| 6 — الاستشهادات والإصدار | **غير منفذة** (خارج نطاق هذه الجلسة عمداً) | — |

## تفصيل البنود

### منفَّذ ومُثبت (باختبارات أو أثر تشغيلي)

| البند | الإصلاح | الدليل |
| --- | --- | --- |
| G-060 (P0) | رفض الملفات صفرية القبول في المنسّق (تعادل مع legacy) | `TestZeroAcceptGuard`؛ بروب P0-A انقلب |
| G-061 (P0) | `rejected_invalid` في المسارين + رفض fail-closed + عمود جورنال v2 مع ترحيل | `TestInvalidRecordsFailClosed` + `test_migration_adds_column_to_v1_journal` |
| G-066 (P1) | ربط البايتات المُحلَّلة بهوية المانيفست (هاش أثناء القراءة + تفريغ النهاية) | `TestDigestBoundToParsedBytes` ×3 incl. اختبار TOCTOU من طرف إلى طرف |
| G-065 (P1) | rollback تحت قفل حصري (بمهلة TimeoutError) + تحقق البوابة للجيل الهدف | `TestRollbackHardening` ×3 |
| G-074 (P2) | محاذاة FTS ثنائية الاتجاه 1:1 | `test_same_count_misalignment_fails_alignment_probe` (بروب P1-A انقلب) |
| G-075 (P2) | عيّنة هاش مُبذَّرة قابلة لإعادة الإنتاج + سجلات التشغيل الحالي | `TestIntegrityGateHardening` ×2 |
| G-071 (P1) | نافذتا انهيار حقيقيتان (rename↔pointer وbefore-promotion) + الاستئناف | `TestPromoteCrashWindow` ×2 (محاكاة نقاط دقيقة؛ SIGKILL على مستوى العملية ما زال بند تحسين) |
| G-076 (P2) | التغذية التدريجية عبر SQLite Backup API | `TestIncrementalStagingUsesBackupApi` + استيراد 11,146 سجلاً حقيقياً بـ 28 تشغيلاً متتابعاً |
| G-062 (P1) | `spark ingest` عبر المنسّق افتراضياً + `--legacy` + `resolve_database` | `TestCommandLineCoordinator` ×4 + `test_eval_harness` E2E عبر المتجر |
| G-083 (P2) | عقد tombstone موثق (ADR-0001) + اختبار تعادل يثبت الانقسام عمداً | `TestPathParity::test_tombstone_divergence...` + `docs/adr/ADR-0001` |
| G-084 (P2) | لافتات Superseded على وثائق v2 الثمانية | رأس كل ملف في `docs/SPARK_*.md` |
| G-067 (P1) | `hybrid_search` بقنوات محقونة + أوزان + أثر لكل نتيجة + إعادة ترتيب + CLI | `TestHybridSearch` ×4 |
| G-072 (P1) | إصدارات MeSH + تقليم الإصدار + توسيع الأشجار | `TestMeshVersioningAndTrees` ×3 |
| G-082 (P2) | عمود `term_normalized` (casefold) + ترحيل | `test_casefold_matches_accented_terms` |
| G-073 (P1) | محدد معدل E-utilities + تراجع أسّي باحترام Retry-After | `TestFetchRateLimitAndBackoff` ×3 |
| G-077 (P2) | سقف افتراضي لجسم الاستجابة في `http_safe` | `TestHttpSafeDefaultBodyCap` (خادم محلي حي) |
| G-063 (P1) | اختبار MCP مُهاجَر إلى SDK v2 ويعمل فعلاً (stdio حقيقي) | `tests/test_mcp_sdk_optional.py` — 2 اختبارات OK بدل skip دائم |
| G-064 (P1) | خادم MCP للقراءة فقط (`spark mcp-serve`) بأدوات search/verify-evidence/mesh-expand و`execution_authorized=false` | نفس الاختبارات تستدعي الخادم الحقيقي عبر العميل |
| G-079 (P2) | مهمة CI `optional-eval` + فشل-عند-أي-skip في المهام الاختيارية الثلاث | `.github/workflows/ci.yml` + تحقق محلي لمنطق grep |
| G-068/G-069 (P1) | مجموعة E0 معبأة من مواد NIST الرسمية وصالحة 50/50 + أول أرقام جودة مودعة | `docs/e0/queries.csv` + `docs/e0/results/e0-sample-2026-12-26/` |
| AC-2.4 جزئياً | قياس كمون p50/p95/max مودع | `latency.json` (p50 ≈ 31-41ms على عينة 11k) |

### نتائج القياس المودعة (أرقام حقيقية، عينة مغلقة 11,146 سجلاً)

- cds2015 match-any: nDCG@10=0.0248، MRR@10=0.1109، P@5=0.0333، Recall@100=0.0096.
- cds2016 match-any: nDCG@10=0.0074، MRR@10=0.0417، P@5=0.0100، Recall@100=0.0063.
- match-all (strict AND): 0.0 عبر اللوحة — نتيجة قياس صادقة دفعت لإضافة `--match-mode any` الموثقة والمختبَرة.
- تحقق متقاطع ir-measures 0.4.3 متطابق في التشغيلات الأربعة.

### غير منفَّذ — معلن صراحة

| البند | السبب |
| --- | --- |
| baseline 2014 التاريخي الكامل | **متحقق منه اليوم:** غير متاح على FTP العام (pubmed24 → 404، baseline السنة الحالية فقط → 200)؛ المسار الكامل موثق قابل للتنفيذ في `docs/e0/FULL_BASELINE_RUNBOOK.md`. **البديل المنفذ الآن:** المجمع المحكوم الكامل — 46,336 سجلاً حقيقياً (99.84% من أحكام NIST) عبر المنسّق ببوابة كاملة، والتشغيلات الأربعة مودعة (`e0-fulljudged-2026-12-26/`) بتطابق ir-measures وكمون p95=161-239ms ضمن الهدف؛ خط الأساس المعجمي ينهار أمام السلبيات الصعبة (nDCG@10≤0.0054) — الفجوة التي تستهدفها hybrid/vector |
| ~~AC-3.3~~ **منفذة ومحسومة**: مقارنة 1M سجل مقاسة (FTS5 p50=3.4s/فهرس 2.7GB مقابل tantivy p50=14.3ms/231MB) → **ADR-0003: اعتماد tantivy كمحرك نطاق اختياري** |
| نماذج الدلالي/الـ rerank المُقيَّمة فعلياً (MedCPT/BGE) | تنزيل النماذج وتدريب القنوات المتجهية على عينة — المرحلة 4 القياسية |
| G-085 (مراقبة structlog/prometheus) | المرحلة 5 القياسية — لم تبدأ |
| G-078 (اختبار حاوية offline كامل + SBOM + digest-pinning) | Docker غير متاح في بيئة التنفيذ هذه؛ CI الحاوية قائم على `--help` كما هو |
| المرحلة 6 بالكامل (استشهادات OpenAlex/DVC/إصدار 0.1.0) | خارج نطاق هذه الجلسة عمداً |
| SIGKILL حقيقي (فوق مستوى mock نقاط الانهيار) | يتطلب harness عمليات — بند تحسين موثق |

## الاختبارات النهائية

- `python3 -m unittest discover -s tests` → **225 اختباراً OK** (تشمل 38 اختباراً جديداً في `test_audit_v3_fixes.py` + 2 اختبار MCP حي).
- `python3 -m ruff check src tests` → نظيف.
- التحقق المتقاطع ir-measures نُفِّذ فعلياً في التقييمات المودعة.
