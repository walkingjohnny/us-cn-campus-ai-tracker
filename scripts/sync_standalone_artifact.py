#!/usr/bin/env python3
"""
sync_standalone_artifact.py
===========================
Refreshes the standalone artifact HTML (`us_cn_campus_ai_tracker_dashboard.html`)
from the latest `data/tracker-data.json` so embedded university rows, 2018-2025
trend series, header counts, tier breakdowns, and SHA-256 ledger stay 100% synced.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
TRACKER_JSON = ROOT / "data" / "tracker-data.json"
ARTIFACT_HTML = Path(
    "/home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/"
    "075019c5-6dbb-4828-8d1b-75912f56f95b/us_cn_campus_ai_tracker_dashboard.html"
)


def main() -> int:
    td = json.loads(TRACKER_JSON.read_text(encoding="utf-8"))
    html = ARTIFACT_HTML.read_text(encoding="utf-8")

    # Locate embedded `const D = {...};`
    m = re.search(r"const D = (\{.*?\});\n", html)
    if not m:
        print("ERROR: Could not find `const D = {...};` in artifact HTML", file=sys.stderr)
        return 1
    D = json.loads(m.group(1))

    panel = td["cn_uni_panel"]
    df = pd.DataFrame(panel)
    n_unis = int(df["uni_name_cn"].nunique())
    n_reports = int(len(df))
    n_provs = int(df["province"].nunique())

    # Build per-university latest summary rows matching existing D.uni_73 tuple schema:
    # [uni, tier, province, year_span, latest_year, graduates, dest_rate, ba_further_study,
    #  direct_emp, flexible_emp, soe, it_tech, sha256_prefix, url]
    uni_rows = []
    for uni, g in df.groupby("uni_name_cn"):
        g = g.sort_values("cohort_year")
        yrs = [int(y) for y in g["cohort_year"].tolist()]
        span = f"{yrs[0]}" if len(yrs) == 1 else f"{yrs[0]}–{yrs[-1]} ({len(yrs)}届)"
        latest = g.iloc[-1]

        def pick(col: str):
            v = latest.get(col)
            if pd.notna(v):
                return float(v) if col != "total_graduates" else int(v)
            s = g[col].dropna()
            if len(s):
                v2 = s.iloc[-1]
                return float(v2) if col != "total_graduates" else int(v2)
            return None

        uni_rows.append([
            str(uni),
            str(latest.get("uni_tier") or ""),
            str(latest.get("province") or ""),
            span,
            int(latest["cohort_year"]),
            pick("total_graduates"),
            pick("dest_rate"),
            pick("ba_further_study_rate"),
            pick("direct_emp_rate"),
            pick("flexible_emp_rate"),
            pick("soe_emp_rate"),
            pick("it_tech_ind_rate"),
            str(latest.get("sha256") or "")[:12],
            str(latest.get("source_url") or ""),
        ])

    tier_order = {
        "985_DoubleFirstClass_A": 0, "985_DoubleFirstClass_B": 1,
        "211_DoubleFirstClass": 2, "211_DoubleFirstClass_Eng": 3,
        "DoubleFirstClass": 4, "Provincial_Key_Public": 5,
        "Regional_Applied_Public": 6, "SinoForeign_Joint_Univ": 7,
        "Regional_Applied_Private": 8, "Vocational_Undergrad_Public": 9,
        "Vocational_Undergrad_Private": 10, "Vocational_College_Public": 11,
        "Vocational_College_Private": 12,
    }
    uni_rows.sort(key=lambda r: (tier_order.get(r[1], 99), r[0]))

    # Build 2018-2025 trend array: [year, n_reports, dest_med, it_mean, fs_mean, flex_mean]
    trend = []
    for yr in range(2018, 2026):
        sub = df[df["cohort_year"] == yr]
        if len(sub) == 0:
            continue
        def med(col: str):
            s = sub[col].dropna()
            return round(float(s.median()), 4) if len(s) else None
        def avg(col: str):
            s = sub[col].dropna()
            return round(float(s.mean()), 4) if len(s) else None
        trend.append([yr, int(len(sub)), med("dest_rate"), avg("it_tech_ind_rate"), avg("ba_further_study_rate"), avg("flexible_emp_rate")])

    # Compute tier breakdown counts
    tcounts = df.groupby("uni_tier")["uni_name_cn"].nunique().to_dict()
    n_985 = sum(v for k, v in tcounts.items() if "985" in k)
    n_211 = sum(v for k, v in tcounts.items() if "211" in k)
    n_dfc = tcounts.get("DoubleFirstClass", 0)
    n_elite = n_985 + n_211 + n_dfc
    n_voc = sum(v for k, v in tcounts.items() if "Vocational" in k)
    n_other = n_unis - n_elite

    # IT 2019 -> 2025 summary
    it_map = {r[0]: r[3] for r in trend if r[3] is not None}
    it_2019 = it_map.get(2019)
    it_2025 = it_map.get(2025)
    it_note = (
        f"2019 峰值 {it_2019*100:.2f}% → 2025 届 {it_2025*100:.2f}% ({(it_2025-it_2019)*100:+.1f}pp)"
        if (it_2019 is not None and it_2025 is not None)
        else f"覆盖 2018–2025 届 · 100% 原始 PDF/MinerU 审计"
    )

    D["uni_73"] = uni_rows
    D["uni_trend"] = trend
    D["uni_total_reports"] = n_reports
    D["uni_total_count"] = n_unis
    D["uni_provinces"] = n_provs
    D["meta"] = td["meta"]
    D["ledger"] = td["daily_ledger"]
    if td.get("qcc_micro_firm"):
        D["qcc"] = td["qcc_micro_firm"]

    new_d_str = json.dumps(D, ensure_ascii=False, separators=(",", ":"))
    html = html[:m.start(1)] + new_d_str + html[m.end(1):]

    # Update visible labels & dynamic strings (idempotent)
    latest_hash = td["meta"]["latest_receipt_sha256"][:12]
    html = re.sub(r"SHA-256: [0-9a-f]+…", f"SHA-256: {latest_hash}…", html)
    qcc_sum = (td.get("qcc_micro_firm") or {}).get("summary")
    if qcc_sum:
        mf = f"{int(qcc_sum['matched_firms']):,}"
        sp = f"{int(qcc_sum['qcc_social_postings_total']):,}"
        qf = f"{int(qcc_sum['queried_core_firms']):,}"
        html = re.sub(r"企查查 MCP [0-9,]+ 企闭环 · [0-9,]+ 社招", f"企查查 MCP {mf} 企闭环 · {sp} 社招", html)
        html = re.sub(r"5\. 微观企业 Firm-FE \([^)]+\)", f"5. 微观企业 Firm-FE ({mf}企·{sp}社招)", html)
        html = re.sub(
            r'(<p class="text-xs sm:text-sm text-\[var\(--muted-foreground\)\]" id="hdr-sub">\s*)(.*?)(\s*</p>)',
            rf"\g<1>100% 一手官方与公开合规源（教育部 24365 公开接口 + 企查查官方 MCP {qf} 核心企业核验 + Indeed Hiring Lab 官方 GitHub + 全国 {n_unis} 所分层高校共 {n_reports} 份就业质量报告）· GitHub Actions 每日自动更新 + SHA-256 审计链\g<3>",
            html,
            flags=re.S,
        )
    html = re.sub(r"4\. 全国 \d+ 所高校就业质量", f"4. 全国 {n_unis} 所高校就业质量", html)
    html = re.sub(r"`\$\{fmt\(rows\.length\)\} / \d+ 所`", f"`${{fmt(rows.length)}} / {n_unis} 所`", html)
    html = re.sub(
        r"\['985 / 211 / 双一流覆盖', '[^']*', '[^']*', 'text-\[var\(--chart-1\)\]'\]",
        f"['985 / 211 / 双一流覆盖', '{n_elite} 所双一流/211 + {n_other} 所地方/高职', '{n_985} 所 985 · {n_211} 所 211 · {n_dfc} 所双一流 · {n_voc} 所高职', 'text-[var(--chart-1)]']",
        html,
    )
    html = re.sub(
        r"`2019 峰值 [0-9.]+% → 2025 届 [0-9.]+% \([^)]+\)`",
        f"`{it_note}`",
        html,
    )
    html = re.sub(r"cn_\d+uni_employment_panel\.csv", f"cn_{n_unis}uni_employment_panel.csv", html)
    if "'Vocational_Undergrad_Private'" not in html:
        html = html.replace(
            "'Vocational_College_Public': '公办高职高专'",
            "'Vocational_Undergrad_Private': '民办职业本科',\n  'Vocational_College_Public': '公办高职高专',\n  'Vocational_College_Private': '民办高职高专'",
        )

    ARTIFACT_HTML.write_text(html, encoding="utf-8")

    # Verify JS syntax with node --check
    js_match = re.findall(r"<script>(.*?)</script>", html, re.S)
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as tf:
        tf.write(js_match[-1])
        tmp_js = tf.name
    r = subprocess.run(["node", "--check", tmp_js], capture_output=True, text=True)
    Path(tmp_js).unlink(missing_ok=True)
    if r.returncode != 0:
        print("ERROR: JS syntax error after artifact sync:", r.stderr, file=sys.stderr)
        return 1

    q_note = f" | QCC {qcc_sum['matched_firms']} firms / {qcc_sum['qcc_social_postings_total']} social jobs" if qcc_sum else ""
    print(f"[Artifact Synced OK] {n_unis} unis | {n_reports} reports | {n_provs} provinces{q_note} | {len(td['daily_ledger'])} ledger days | JS syntax PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
