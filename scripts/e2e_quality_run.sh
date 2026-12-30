#!/usr/bin/env bash
# End-to-end quality verification run on the merged main (real CLI, real DB).
set -euo pipefail
cd /home/z/my-project
RUN=/home/z/my-project/e2e-run
rm -rf "$RUN" && mkdir -p "$RUN"
export PYTHONPATH=/home/z/my-project/src

echo "=== STEP 1: build synthetic PubMed corpus (120 records) ==="
python3 - "$RUN/corpus.xml" <<'EOF'
import sys
path = sys.argv[1]
terms = ["cardiac", "asthma", "diabetes", "sepsis", "stroke"]
parts = ['<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>']
for i in range(1, 121):
    t = terms[i % len(terms)]
    extra = "biomarker" if i % 5 == 0 else "cohort"
    parts.append(
        f"<PubmedArticle><MedlineCitation><PMID>{7000000+i}</PMID>"
        f"<Article><Journal><Title>Journal of Clinical Evidence</Title>"
        f"<JournalIssue><PubDate><Year>2024</Year></PubDate></JournalIssue></Journal>"
        f"<ArticleTitle>{t} outcomes study {i} {extra}</ArticleTitle>"
        f"<Abstract><AbstractText>Clinical evidence for {t} therapy in cohort {i} with {extra} measures.</AbstractText></Abstract>"
        f"<Language>eng</Language>"
        f"<PublicationTypeList><PublicationType>Journal Article</PublicationType></PublicationTypeList>"
        f"</Article></MedlineCitation></PubmedArticle>"
    )
parts.append("</PubmedArticleSet>")
open(path, "w").write("".join(parts))
print("corpus written:", path)
EOF

echo "=== STEP 2: spark ingest (real CLI, legacy plain DB) ==="
python3 -m spark.cli ingest "$RUN/corpus.xml" --db "$RUN/spark.db" --legacy | tee "$RUN/ingest.json" | python3 -c "import json,sys; d=json.load(sys.stdin); keys=sorted(d); print('ingest keys:', keys[:6]); print('counts:', {k: d[k] for k in keys if isinstance(d[k], int)})"

echo "=== STEP 3: spark search (lexical, AND + journal filter + offset pagination) ==="
python3 -m spark.cli search "cardiac" --db "$RUN/spark.db" --limit 5 --match-mode or | python3 -c "import json,sys; d=json.load(sys.stdin); rows=d if isinstance(d,list) else d.get('results',d); print('results:', len(rows), '| first pmid:', rows[0]['pmid'] if rows else '-')"
python3 -m spark.cli search "cardiac" --db "$RUN/spark.db" --limit 5 --journal "Journal of Clinical Evidence" | python3 -c "import json,sys; d=json.load(sys.stdin); rows=d if isinstance(d,list) else d.get('results',d); print('journal-filtered:', len(rows))"

echo "=== STEP 4: spark hybrid-search (unified path, lexical-only) ==="
python3 -m spark.cli hybrid-search "cardiac therapy" --db "$RUN/spark.db" --limit 5 > "$RUN/hybrid.json" && python3 -c "
import json
d = json.load(open('$RUN/hybrid.json'))
print('channels_used:', d['channels_used'], '| candidates:', d['total_candidates'], '| results:', len(d['results']))
assert d['channels_used'] == ['lexical_fts5'], d
assert all('fused_score' in r and 'fusion_trace' in r for r in d['results'])
print('unified shape verified: fused_score + fusion_trace on every row')
"

echo "=== STEP 5: build segment index + comparator parity (five-fix harness) ==="
printf 'query_id,query_text\nq1,cardiac\nq2,cardiac therapy\nq3,sepsis\n' > "$RUN/queries.csv"
printf 'query_id,pmid,initial_label,adjudication_label\nq1,7000001,R,R\nq1,7000006,R,R\nq1,7000021,R,R\nq2,7000002,R,R\nq2,7000007,N,N\nq3,7000004,R,R\n' > "$RUN/judgments.csv"
python3 -c "
import sys; sys.path.insert(0, 'src')
from pathlib import Path
from spark.segment_index import build_segment_index
build_segment_index(Path('$RUN/spark.db'), Path('$RUN/seg'))
print('segment index built at $RUN/seg')
"
python3 scripts/compare_segment_vs_reference.py --database "$RUN/spark.db" --index "$RUN/seg" \
  --queries "$RUN/queries.csv" --judgments "$RUN/judgments.csv" --modes or --limit 20 \
  --out "$RUN/parity.json"
python3 -c "
import json
p = json.load(open('$RUN/parity.json'))
mode = p['modes']['or']
print('parity groups:', sorted(mode)[:3])
c = mode['candidates']; o = mode['ordering']; s = mode['scores']
print('candidates: exact_set_match=%.2f mean_jaccard=%.3f range_mismatches=%s' % (c['exact_set_match'], c['mean_jaccard'], c['range_mismatch_queries']))
print('ordering:   exact_rank_match=%.2f full_order_match=%.2f' % (o['exact_rank_match'], o['full_order_match']))
print('scores:     max_abs_delta=%.2e compared_pairs=%s' % (s['max_abs_score_delta'], s['compared_doc_pairs']))
"

echo "=== STEP 6: evaluate + compare-eval (centered bootstrap + verify_means) ==="
python3 - <<EOF
import json, subprocess, sys
sys.path.insert(0, "src")
from spark.evaluation import evaluate_run, compare_runs
rankings = {"q1": ["7000001","7000006","7000011","7000016","7000021"],
            "q2": ["7000002","7000007","7000012"]}
json.dump(rankings, open("$RUN/rankings.json","w"))
judgments = {"q1": {"7000001":"R","7000006":"R","7000011":"N","7000016":"U","7000021":"R"},
             "q2": {"7000002":"R","7000007":"N","7000012":"R"}}
json.dump(judgments, open("$RUN/judgments_eva.json","w"))
base = evaluate_run(rankings, judgments, mrr_cutoff=10, recall_cutoff=100, ndcg_cutoff=10)
print("evaluate_run keys:", "macro_recall" in base, "/", "pooled_recall" in base)
cand = {"q1": ["7000021","7000001","7000006"], "q2": ["7000012","7000002"]}
json.dump(cand, open("$RUN/cand.json","w"))
cand_eval = evaluate_run(cand, judgments, mrr_cutoff=10, recall_cutoff=100, ndcg_cutoff=10)
res = compare_runs(base, cand_eval, metric="recall", centered=True, verify_means=True)
print("compare_runs(metric=recall, centered, verify_means): p_value=%.4f method=%s significant=%s"
      % (res["p_value"], res["p_value_method"], res["significant"]))
res2 = compare_runs(base, cand_eval, metric="mrr")
print("compare_runs(mrr, uncentered): delta=%.4f ci=[%.4f, %.4f]" % (res2["delta"], res2["ci_95_low"], res2["ci_95_high"]))
json.dump(base, open("$RUN/base_eval.json","w")); json.dump(cand_eval, open("$RUN/cand_eval.json","w"))
EOF
python3 -m spark.cli compare-eval --baseline "$RUN/base_eval.json" --candidate "$RUN/cand_eval.json" --metric recall --centered --verify-means | python3 -c "import json,sys; d=json.load(sys.stdin); print('CLI compare-eval:', d['metric'], '| p_method:', d['p_value_method'])"

echo "=== STEP 7: spark doctor ==="
python3 -m spark.cli doctor --db "$RUN/spark.db" | python3 -c "import json,sys; d=json.load(sys.stdin); print('doctor verdict:', d.get('verdict', d.get('status','?')), '| keys:', sorted(d)[:5])"

echo "=== E2E RUN COMPLETE ==="
