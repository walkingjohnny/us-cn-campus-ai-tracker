#!/usr/bin/env python3
"""
Campaign I-2B: Precision MOE Two-Column Vocational Scorecard Extractor for the 208 full-text
`no_dest` PDFs in data/campaign_i/voc345/pdfs/.
Handles:
  1. MOE 表1 计分卡 unit-column layout: `就业率 % <prev_yr> <curr_yr>` / `初次就业率 % <prev_yr> <curr_yr>`
  2. MOE 表2 服务贡献表 paired counts: `毕业生人数 人 <prev> <curr>` + `其中：就业人数 人 <prev> <curr>`
  3. Explicitly identifies genuine `zero_graduates` founding-year colleges (毕业生人数 = 0 or —)
     so we distinguish structural zeros from genuine missing data with 100% scientific honesty.
"""
from __future__ import annotations

import json
import pathlib
import re
import subprocess
from collections import Counter

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
LOCAL_JSONL = ROOT / "data" / "campaign_i" / "voc345" / "voc345_local_pass.jsonl"
OUT_JSONL = ROOT / "data" / "campaign_i" / "voc345" / "voc345_2col_rescued.jsonl"
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"

RATE_2COL_RE = re.compile(
    r"(?:^|\s|\d)(?:初次|年终|年底|总体|毕业生)?(?:毕业去向落实率|毕业生就业率|初次就业率|就业率)"
    r"(?:（%|\(%|\s*[%％])?\)?\s+"
    r"(?:[%％]\s+)?"
    r"([—\-/]+|\d{2,3}(?:\.\d{1,2})?)\s+"
    r"(\d{2,3}(?:\.\d{1,2})?)(?=\s|$)",
)
RATE_1COL_RE = re.compile(
    r"(?:^|\s|\d)(?:初次|年终|年底|总体|毕业生)?(?:毕业去向落实率|毕业生就业率|初次就业率|就业率)"
    r"\s*[%％]\s+(\d{2,3}(?:\.\d{1,2})?)(?=\s|$)",
)
GRAD_PAIR_RE = re.compile(
    r"毕业生人数(?:（合计）|\(合计\))?\s*人\s+([—\-]+|\d{1,5})\s+([—\-]+|\d{1,5})"
    r".{0,120}?其中[：:]?\s*(?:就业人数|毕业去向落实人数|落实就业人数)(?:（合计）|\(合计\))?\s*人\s+([—\-]+|\d{1,5})\s+([—\-]+|\d{1,5})",
    re.S,
)
GRAD_1COL_RE = re.compile(
    r"毕业生人数(?:（合计）|\(合计\))?\s*人\s+([—\-]+|\d{1,5})"
    r".{0,120}?其中[：:]?\s*(?:就业人数|毕业去向落实人数|落实就业人数)(?:（合计）|\(合计\))?\s*人\s+([—\-]+|\d{1,5})",
    re.S,
)


def parse_scorecard_2col(pdf_path: pathlib.Path, yr: int) -> dict:
    raw = subprocess.check_output(["pdftotext", str(pdf_path), "-"], text=True, errors="ignore", timeout=20)
    txt = re.sub(r"(?<=[\u4e00-\u9fff])[ \t]+(?=[\u4e00-\u9fff])", "", raw)
    txt = re.sub(r"(\d),(\d{3})(?!\d)", r"\1\2", txt)
    txt = txt.replace("％", "%").replace("℅", "%")
    flat = re.sub(r"\s+", " ", txt)

    # 1. Check paired Graduates + Employed counts first (gold standard + catches 0-grad founding years!)
    m_gp = GRAD_PAIR_RE.search(flat)
    if m_gp:
        g_cur_s, e_cur_s = m_gp.group(2), m_gp.group(4)
        if g_cur_s in ("0", "—", "-", "--") or set(g_cur_s) <= {"—", "-"}:
            return {"status": "zero_graduates_founding_year", "snip": m_gp.group(0)[:110]}
        g_cur, e_cur = int(g_cur_s), int(e_cur_s) if e_cur_s.isdigit() else 0
        if 30 <= g_cur <= 40000 and 0 < e_cur <= g_cur:
            ratio = round(e_cur / g_cur, 4)
            if 0.50 <= ratio <= 1.0:
                return {"status": "ok_ratio", "dest_rate": ratio, "total_graduates": g_cur, "snip": m_gp.group(0)[:110]}

    m_g1 = GRAD_1COL_RE.search(flat)
    if m_g1:
        g_s, e_s = m_g1.group(1), m_g1.group(2)
        if g_s in ("0", "—", "-", "--") or set(g_s) <= {"—", "-"}:
            return {"status": "zero_graduates_founding_year", "snip": m_g1.group(0)[:110]}
        if g_s.isdigit() and e_s.isdigit():
            g_cur, e_cur = int(g_s), int(e_s)
            if 30 <= g_cur <= 40000 and 0 < e_cur <= g_cur:
                ratio = round(e_cur / g_cur, 4)
                if 0.50 <= ratio <= 1.0:
                    return {"status": "ok_ratio", "dest_rate": ratio, "total_graduates": g_cur, "snip": m_g1.group(0)[:110]}

    # 2. Check 2-column unit-column scorecard rate (`就业率 % 64.51 90.21`)
    for m in RATE_2COL_RE.finditer(flat):
        v2 = float(m.group(2))
        if 50.0 <= v2 <= 100.0:
            # Verify it's inside a scorecard / table context (has 月收入 or 专业相关度 or 满意度 or 计分卡 nearby)
            ctx = flat[max(0, m.start() - 120) : min(len(flat), m.end() + 180)]
            if any(k in ctx for k in ("月收入", "专业相关度", "满意度", "计分卡", "自主创业", "生师比", "双师", "表1", "表 1")):
                return {"status": "ok_2col", "dest_rate": round(v2 / 100.0, 4), "snip": ctx[:120]}

    # 3. Check 1-column unit-column scorecard rate
    for m in RATE_1COL_RE.finditer(flat):
        v1 = float(m.group(1))
        if 50.0 <= v1 <= 100.0:
            ctx = flat[max(0, m.start() - 120) : min(len(flat), m.end() + 180)]
            if any(k in ctx for k in ("月收入", "专业相关度", "满意度", "计分卡", "自主创业", "生师比", "双师", "表1")):
                return {"status": "ok_1col", "dest_rate": round(v1 / 100.0, 4), "snip": ctx[:120]}

    # 4. Also check if scorecard explicitly shows `就业率 % — —` or `- -` (zero graduates / blank table)
    if re.search(r"就业率\s*%?\s+[—\-]+\s+[—\-]+", flat) or re.search(r"毕业去向落实率\s*%?\s+[—\-]+\s+[—\-]+", flat):
        return {"status": "blank_scorecard_dashes", "snip": ""}

    return {"status": "still_no_dest", "snip": ""}


def main() -> int:
    rows = [json.loads(ln) for ln in LOCAL_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]
    nd = [r for r in rows if r["status"] == "no_dest" and r.get("local_pdf")]
    print(f"[I-2B 2-Col Scorecard] Inspecting {len(nd)} full-text no_dest vocational PDFs...", flush=True)

    cnt = Counter()
    results = []
    for r in nd:
        p = ROOT / r["local_pdf"]
        if not p.exists():
            continue
        res = parse_scorecard_2col(p, int(r["cohort_year"]))
        rec = {"uni_name_cn": r["uni_name_cn"], "cohort_year": int(r["cohort_year"]), **res}
        results.append(rec)
        cnt[res["status"]] += 1

    with open(OUT_JSONL, "w", encoding="utf-8") as fout:
        for rec in results:
            fout.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # Merge ok_ratio / ok_2col / ok_1col into master panel!
    ok_map = {
        (rec["uni_name_cn"], int(rec["cohort_year"])): rec
        for rec in results
        if rec["status"] in ("ok_ratio", "ok_2col", "ok_1col") and rec.get("dest_rate") is not None
    }
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    filled = 0
    by_yr = Counter()
    for r in panel:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        if k in ok_map and r.get("dest_rate") is None:
            rec = ok_map[k]
            r["dest_rate"] = round(float(rec["dest_rate"]), 4)
            if rec.get("total_graduates") and r.get("total_graduates") is None:
                r["total_graduates"] = int(rec["total_graduates"])
            r["extraction_method"] = f"tech_net_cn_official_pdf_i2_{rec['status']}"
            filled += 1
            by_yr[k[1]] += 1

    if filled:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    print(f"[I-2B DONE] Breakdown={dict(cnt)} | filled_dest_rate={filled} | by_year={dict(sorted(by_yr.items()))}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
