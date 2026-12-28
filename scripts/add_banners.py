#!/usr/bin/env python3
"""G-084: mark the eight root-level v2 audit docs as superseded by audit-v3."""
from __future__ import annotations

from pathlib import Path

REPO = Path("/home/z/my-project/spark-pubmed")
BANNER = (
    "> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: "
    "الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في "
    "`docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط."
)

for doc in sorted(REPO.glob("docs/SPARK_*.md")):
    lines = doc.read_text(encoding="utf-8").splitlines()
    if any("Superseded" in line for line in lines[:6]):
        print(f"skip (already bannered): {doc.name}")
        continue
    lines.insert(1, "")
    lines.insert(2, BANNER)
    doc.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"bannered: {doc.name}")
