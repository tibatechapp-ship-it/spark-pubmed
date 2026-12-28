"""Extract the exact unicode61 tokenizer behaviour from the linked SQLite.

Ground truth = the sqlite3 build in this environment. Probes go through FTS5
itself (fts5vocab 'instance' mode, which reports one row per token instance):

  doc text "q<cp>q":
    - a single instance "q + folded + q"   -> token char; folded = term[1:-1]
    - two instances of "q"                  -> separator

Phase A: BMP 0x0001..0xFFFF (surrogates skipped), complete.
Phase B: beyond-BMP. The C fold table only covers <=0xFFFF plus the Deseret
range 0x10400..0x1059F (+40), and classification beyond the BMP defaults to
token characters; this is verified by probing 0x10000..0x10500, the full
mathematical-alphanumerics block, and a stratified sample (~1 in 37) of the
rest. If a sampled codepoint deviates from "token char, identity fold" the
script records it and reports it loudly.
Phase C: edge behaviour for combining-mark-like codepoints as "<cp>abc" and
"abc<cp>".

Outputs src/spark/_unicode61_tables.py (machine generated; regenerate with
python3 scripts/extract_unicode61_tables.py).
"""
from __future__ import annotations

import sqlite3
import sys
import time
from collections import defaultdict
from pathlib import Path

REPO = Path("/home/z/my-project/spark-pubmed")
OUT = REPO / "src/spark/_unicode61_tables.py"
SENTINEL = "q"
INSERT_BATCH = 20_000


def _classify(instance_rows: dict[int, list[str]]) -> dict[int, str | None]:
    result: dict[int, str | None] = {}
    for doc, terms in instance_rows.items():
        if len(terms) == 1:
            term = terms[0]
            result[doc] = term[1:-1] if term.endswith(SENTINEL) else term
        else:
            result[doc] = None
    return result


def probe(codepoints: list[int]) -> dict[int, str | None]:
    """Return {cp: folded_string} for token chars, {cp: None} for separators."""
    cps = [cp for cp in codepoints if not (0xD800 <= cp <= 0xDFFF)]
    con = sqlite3.connect(":memory:")
    con.execute("CREATE VIRTUAL TABLE d USING fts5(t, tokenize='unicode61')")
    con.execute("CREATE VIRTUAL TABLE v USING fts5vocab(d, 'instance')")
    started = time.time()
    docs = [(f"{SENTINEL}{chr(cp)}{SENTINEL}",) for cp in cps]
    for offset in range(0, len(docs), INSERT_BATCH):
        con.executemany("INSERT INTO d VALUES(?)", docs[offset : offset + INSERT_BATCH])
    print(f"  inserted {len(cps)} probe docs ({len(cps) / max(time.time() - started, 1e-9):.0f} cp/s)", flush=True)
    per_doc: dict[int, list[str]] = defaultdict(list)
    for term, doc in con.execute("SELECT term, doc FROM v"):
        per_doc[doc].append(term)
    con.close()
    result = _classify(per_doc)
    if len(result) != len(cps):
        missing = len(cps) - len(result)
        print(f"  warning: {missing} probe docs produced no instances (empty fold?)", flush=True)
    return {cp: result.get(index + 1) for index, cp in enumerate(cps)}


def probe_edges(cps: list[int]) -> tuple[set[int], set[int]]:
    """Probe '<cp>abc' and 'abc<cp>' shapes; return (leading_drop, trailing_drop)."""
    lead_con = sqlite3.connect(":memory:")
    lead_con.execute("CREATE VIRTUAL TABLE d USING fts5(t, tokenize='unicode61')")
    lead_con.execute("CREATE VIRTUAL TABLE v USING fts5vocab(d, 'instance')")
    lead_con.executemany("INSERT INTO d VALUES(?)", [(f"{chr(cp)}abc",) for cp in cps])
    trail_con = sqlite3.connect(":memory:")
    trail_con.execute("CREATE VIRTUAL TABLE d USING fts5(t, tokenize='unicode61')")
    trail_con.execute("CREATE VIRTUAL TABLE v USING fts5vocab(d, 'instance')")
    trail_con.executemany("INSERT INTO d VALUES(?)", [(f"abc{chr(cp)}",) for cp in cps])
    leading, trailing = set(), set()
    head_rows: dict[int, list[str]] = defaultdict(list)
    for term, doc in lead_con.execute("SELECT term, doc FROM v"):
        head_rows[doc].append(term)
    tail_rows: dict[int, list[str]] = defaultdict(list)
    for term, doc in trail_con.execute("SELECT term, doc FROM v"):
        tail_rows[doc].append(term)
    for index, cp in enumerate(cps):
        head = head_rows.get(index + 1, [])
        tail = tail_rows.get(index + 1, [])
        if len(head) == 1 and head[0] == "abc":
            leading.add(cp)
        if len(tail) == 1 and tail[0] == "abc":
            trailing.add(cp)
    lead_con.close()
    trail_con.close()
    return leading, trailing


def to_ranges(cps_sorted: list[int]) -> list[tuple[int, int]]:
    ranges: list[tuple[int, int]] = []
    start = previous = None
    for cp in cps_sorted:
        if start is None:
            start = previous = cp
        elif cp == previous + 1:
            previous = cp
        else:
            ranges.append((start, previous))
            start = previous = cp
    if start is not None:
        ranges.append((start, previous))
    return ranges


def beyond_sample() -> list[int]:
    sample: list[int] = list(range(0x10000, 0x10501))
    sample += list(range(0x1D400, 0x1D800))          # mathematical alphanumerics
    sample += list(range(0x1F300, 0x1F700))          # emoji blocks
    sample += list(range(0x1F900, 0x1FA00))
    sample += list(range(0x20000, 0x20100))          # CJK ext B start
    sample += list(range(0x2A6E0, 0x2A700))
    rest_start, rest_end = 0x10500, 0x110000
    covered = set(sample)
    rest = [cp for cp in range(rest_start, rest_end, 37) if cp not in covered]
    sample += rest
    return sample


def main() -> int:
    print("Phase A: BMP sweep", flush=True)
    bmp_result = probe(list(range(0x1, 0x10000)))
    n_sep = sum(1 for v in bmp_result.values() if v is None)
    print(f"  BMP done: {n_sep} separators, {len(bmp_result) - n_sep} token chars", flush=True)

    print("Phase B: beyond-BMP sampled sweep", flush=True)
    beyond_result = probe(beyond_sample())
    n_sep_b = sum(1 for v in beyond_result.values() if v is None)
    deviations = {
        cp: folded
        for cp, folded in beyond_result.items()
        if folded is None or folded != chr(cp)
    }
    print(f"  beyond-BMP done: {n_sep_b} separators, {len(beyond_result) - n_sep_b} token chars, "
          f"{len(deviations)} deviations from identity-fold", flush=True)

    combined = {**bmp_result, **beyond_result}
    separators = sorted(cp for cp, folded in combined.items() if folded is None)
    fold_exceptions = {
        cp: folded for cp, folded in combined.items() if folded is not None and folded != chr(cp)
    }

    interesting = sorted(
        set(range(0x300, 0x370))
        | set(range(0x768, 0x818))
        | {0x64E, 0x600, 0xAD, 0x200B, 0x2060, 0x3005}
        | set(fold_exceptions)
    )
    leading, trailing = probe_edges(interesting)

    sep_ranges = to_ranges(separators)
    fold_items = sorted(fold_exceptions.items())
    header = f'''"""Generated unicode61 tokenizer tables for spark.segment_index.

Machine-GENERATED by scripts/extract_unicode61_tables.py against the linked
SQLite {sqlite3.sqlite_version} build (FTS5 unicode61 tokenizer). Do not edit
by hand; regenerate instead.

Coverage: every BMP codepoint was probed through FTS5 itself. Above the BMP,
the complete 0x10000..0x10500 range, the mathematical alphanumerics block,
the emoji blocks, CJK extension starts, and a 1-in-37 stratified sample of
the remaining planes were probed; all of them behaved as token characters
with identity folding except where recorded below (consistent with the C
tokenizer, whose fold table only covers codepoints <= 0xFFFF plus the
Deseret range).

Legend:
  SEPARATOR_RANGES: inclusive [start, end] codepoint ranges that terminate a
    token; token characters are the complement over the valid planes.
  FOLD_EXCEPTIONS: codepoints whose folded form differs from the identity
    (a value of "\\x00" means the character vanishes inside a token).
  EDGE_DROP_LEADING / EDGE_DROP_TRAILING: codepoints that contribute nothing
    when they appear at the very start / end of the token stream.
"""

SEPARATOR_RANGES = {sep_ranges!r}

FOLD_EXCEPTIONS = {fold_items!r}

EDGE_DROP_LEADING = {sorted(leading)!r}

EDGE_DROP_TRAILING = {sorted(trailing)!r}
'''
    OUT.write_text(header)
    print(f"wrote {OUT} ({OUT.stat().st_size} bytes)", flush=True)
    print("spot checks:", flush=True)
    for cp in (0xE9, 0xDF, 0xFB01, 0x1F642, 0x2705, 0x301, 0x64E, 0x30, 0x5F, 0x10400):
        print(f"  U+{cp:04X}: {'SEPARATOR' if combined.get(cp) is None else combined.get(cp)!r}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
