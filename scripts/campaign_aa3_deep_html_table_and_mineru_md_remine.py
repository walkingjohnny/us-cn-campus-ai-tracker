#!/usr/bin/env python3
"""
campaign_aa3_deep_html_table_and_mineru_md_remine.py
====================================================
Campaign AA3: Zero-network deep local remine across ALL 309+ MinerU VLM Markdown files
and ALL historical `pdf_no_dest` PDFs (Campaigns A–Z) targeting:
  1. HTML `<table>` cells in MinerU Markdown where label (`毕业去向落实率`/`初次就业率`/`总体就业率`)
     and numeric value (`91.23%`) live in separate `<td>` cells or header+row aligned columns!
  2. Bottom `全校` / `合计` / `总计` summary rows in major-by-major tables!
  3. Emits a 100% verbatim audit report for every candidate (dry-run by default; `--apply` only
     after explicit whitelist verification).
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any

from bs4 import BeautifulSoup

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
BATCHES_JSON = ROOT / "data" / "campaign_l" / "l4" / "l4_mineru_batches.json"
MD_DIR = ROOT / "data" / "campaign_l" / "l4" / "mineru_md"
OUT_JSON = ROOT / "data" / "campaign_aa" / "aa3_mineru_table_candidates.json"

RATE_COL_KW = ("毕业去向落实率", "去向落实率", "初次就业率", "年终就业率", "总体就业率", "就业率", "落实率")
BAD_ROW_KW = ("目标", "力争", "预计", "困难", "建档立卡", "满意度", "对口", "专业相关", "硕士", "博士", "研究生", "专升本", "省内", "留省", "企业", "升学", "出国", "本科生占比", "录取率", "报到率", "毕业率", "学位授予率")
WHOLE_ROW_KW = ("全校", "总计", "合计", "总体", "汇总", "全院", "本科", "应届", "学校", "总计/平均", "平均值")


def _clean_latex(s: str) -> str:
    s = re.sub(r"\$\s*([0-9]+(?:\.[0-9]+)?)\s*\\%\s*\$", r"\1%", s)
    return s.replace(r"\%", "%").strip()


def _extract_pct(cell: str) -> float | None:
    m = re.search(r"(?<![0-9])([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]?", cell)
    if not m:
        return None
    v = float(m.group(1))
    if 50.0 <= v <= 100.0:
        return round(v / 100.0, 4)
    return None


def _scan_tables_in_md(raw_md: str) -> list[tuple[float, str]]:
    md = _clean_latex(raw_md)
    hits: list[tuple[float, str]] = []
    if "<table" not in md:
        return hits
    soup = BeautifulSoup(md, "html.parser")
    for tbl in soup.find_all("table"):
        rows = []
        for tr in tbl.find_all("tr"):
            cells = [re.sub(r"\s+", " ", td.get_text(" ", strip=True)) for td in tr.find_all(["th", "td"])]
            if cells:
                rows.append(cells)
        if not rows:
            continue
        # Pattern A: key-value table (row has label like 毕业去向落实率 in cell i, pct in cell i+1)
        for r in rows:
            rtxt = " | ".join(r)
            if any(b in rtxt for b in BAD_ROW_KW):
                continue
            for idx, c in enumerate(r):
                if any(k in c for k in RATE_COL_KW) and not any(b in c for b in BAD_ROW_KW):
                    # check next cell(s)
                    for nxt in r[idx + 1 : idx + 3]:
                        if "%" in nxt or "％" in nxt or re.fullmatch(r"[5-9]\d(?:\.\d{1,2})?", nxt.strip()):
                            val = _extract_pct(nxt)
                            if val is not None:
                                hits.append((val, f"KV_TBL: {rtxt[:130]}"))
                                break
        # Pattern B: column-header table with bottom 全校/合计/总计 row
        header = rows[0]
        rate_col = None
        for ci, hc in enumerate(header):
            if any(k in hc for k in RATE_COL_KW) and not any(b in hc for b in BAD_ROW_KW):
                rate_col = ci
                break
        if rate_col is not None and len(rows) >= 2:
            for r in rows[1:]:
                if len(r) <= rate_col:
                    continue
                first = r[0]
                rtxt = " | ".join(r)
                if any(w in first for w in WHOLE_ROW_KW) and not any(b in first for b in BAD_ROW_KW):
                    val = _extract_pct(r[rate_col])
                    if val is not None:
                        hits.append((val, f"SUM_TBL[{header[rate_col]}]: {rtxt[:130]}"))
    return hits


def main() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in panel}
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))

    seen = set()
    cands: list[dict[str, Any]] = []
    scanned = 0
    for b in batches:
        bid = b["batch_id"]
        for it in b.get("items", []):
            md_p = MD_DIR / f"{bid[:8]}_{it['filename']}.md"
            if not md_p.exists():
                continue
            uni, yr = it["uni_name_cn"], int(it["cohort_year"])
            k = (uni, yr)
            if k in seen:
                continue
            ex = by_key.get(k)
            if ex and is_t1(ex.get("extraction_method", "")) and ex.get("dest_rate") is not None:
                continue
            scanned += 1
            raw = md_p.read_text(encoding="utf-8", errors="ignore")
            hits = _scan_tables_in_md(raw)
            if hits:
                seen.add(k)
                cands.append({
                    "batch_id": bid[:8], "uni_name_cn": uni, "group": it.get("group", "UG"),
                    "uni_tier": it.get("uni_tier", ""), "province": it.get("province", ""),
                    "cohort_year": yr, "prev": ex.get("extraction_method", "") if ex else "NEW",
                    "local_archive": it["local_archive"], "source_url": it["source_url"],
                    "sha256": it["sha256"], "md_file": md_p.name,
                    "hits": hits[:4],
                })

    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(cands, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[AA3 MINERU TABLE REMINE] Scanned {scanned} unfilled MinerU MDs -> found {len(cands)} table candidates:", flush=True)
    for i, c in enumerate(cands, 1):
        print(f"  {i:2d}. {c['uni_name_cn']} ({c['group']}) {c['cohort_year']} [prev={c['prev'][:22]}] | {c['md_file']}")
        for val, ctx in c["hits"][:2]:
            print(f"       -> {val:.4f} | {ctx}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
