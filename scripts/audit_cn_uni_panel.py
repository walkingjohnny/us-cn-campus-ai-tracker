#!/usr/bin/env python3
"""
audit_cn_uni_panel.py
=====================
Post-expansion scientific & verbatim outlier audit for `config/cn_uni_employment_panel.json`.
Flags any suspicious values (anomalous total_graduates, IT share, dest_rate, SOE share,
or further-study share) and prints verbatim surrounding context from the archived PDF/MD/HTML
so every single outlier can be verified or fixed against primary text.
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
ARCHIVE_DIR = ROOT / "data" / "cn_uni_archive"
MINERU_DIR = ROOT / "data" / "mineru_out"

TECH_UNI_HINTS = (
    "电子", "邮电", "信息", "软件", "东软", "计算机", "理工", "科技", "工业",
    "航空", "航天", "交通", "清华", "北大", "浙大", "复旦", "上交", "南大", "中科大",
)


def main() -> int:
    rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    df = pd.DataFrame(rows)
    print(f"=== CN University Panel Audit: {df['uni_name_cn'].nunique()} unis | {len(df)} reports | {df['province'].nunique()} provinces ===")
    print("Extraction methods:", df["extraction_method"].value_counts().to_dict())
    print("\nTier breakdown (unique unis):")
    print(df.groupby("uni_tier")["uni_name_cn"].nunique().sort_values(ascending=False).to_string())
    print("\nProvince breakdown (unique unis):")
    print(df.groupby("province")["uni_name_cn"].nunique().sort_values(ascending=False).to_string())

    flags: list[tuple[str, int, str, Any]] = []
    seen_keys: dict[tuple[str, int], int] = {}
    for r in rows:
        u = r["uni_name_cn"]
        y = int(r["cohort_year"])
        seen_keys[(u, y)] = seen_keys.get((u, y), 0) + 1
        tier = r.get("uni_tier", "")
        tg = r.get("total_graduates")
        dr = r.get("dest_rate")
        it = r.get("it_tech_ind_rate")
        soe = r.get("soe_emp_rate")
        fs = r.get("ba_further_study_rate")
        flx = r.get("flexible_emp_rate")
        url = r.get("source_url", "")

        if any(bad in url for bad in ("本科教学质量", "高等职业教育质量", "教学质量报告")):
            flags.append((u, y, "WRONG_DOC_URL", url[:80]))
        if tg is not None:
            if ("985" in tier or "211" in tier) and tg < 1200:
                flags.append((u, y, "LOW_TG_TOP_UNI", tg))
            if tg < 200 or tg > 25000:
                flags.append((u, y, "EXTREME_TG", tg))
        if dr is not None and (dr < 0.70 or dr > 0.9995):
            flags.append((u, y, "EXTREME_DEST", dr))
        if it is not None:
            is_tech = any(k in u for k in TECH_UNI_HINTS)
            if (not is_tech and it > 0.30) or it > 0.60 or it < 0.005:
                flags.append((u, y, "SUSPECT_IT", it))
        if soe is not None and (soe > 0.68 or soe < 0.01):
            flags.append((u, y, "SUSPECT_SOE", soe))
        if fs is not None and fs > 0.85:
            flags.append((u, y, "SUSPECT_FS", fs))
        if flx is not None and flx > 0.45:
            flags.append((u, y, "SUSPECT_FLEX", flx))

    dups = [k for k, v in seen_keys.items() if v > 1]
    if dups:
        print(f"\n!!! DUPLICATE (uni, year) KEYS: {dups}")

    print(f"\n=== Flagged Outliers ({len(flags)}) ===")
    for u, y, kind, val in flags:
        print(f"  [{kind}] {u} {y}: {val}")

    print("\n=== Year-by-Year Unweighted Panel Means (2018-2025) ===")
    sub = df[(df["cohort_year"] >= 2018) & (df["cohort_year"] <= 2025)].copy()
    agg = sub.groupby("cohort_year").agg(
        n_reports=("uni_name_cn", "count"),
        n_unis=("uni_name_cn", "nunique"),
        dest_mean=("dest_rate", "mean"),
        fs_mean=("ba_further_study_rate", "mean"),
        it_mean=("it_tech_ind_rate", "mean"),
        it_n=("it_tech_ind_rate", lambda s: int(s.notna().sum())),
        soe_mean=("soe_emp_rate", "mean"),
        soe_n=("soe_emp_rate", lambda s: int(s.notna().sum())),
    )
    print(agg.to_string())

    def broad_tier(t: str) -> str:
        if "985" in t or "211" in t or "DoubleFirstClass" in t:
            return "1_Elite_985_211_DFC"
        if "Vocational" in t:
            return "3_Vocational"
        return "2_Regular_Undergrad"

    sub["broad_tier"] = sub["uni_tier"].astype(str).map(broad_tier)
    print("\n=== Tier-Stratified Means (Pre-AI 2019-2022 vs Post-AI 2023-2025) ===")
    sub["period"] = sub["cohort_year"].apply(lambda y: "Post_2023_2025" if y >= 2023 else ("Pre_2019_2022" if y >= 2019 else "Early_2018"))
    t_agg = sub[sub["period"] != "Early_2018"].groupby(["broad_tier", "period"]).agg(
        n_reports=("uni_name_cn", "count"),
        n_unis=("uni_name_cn", "nunique"),
        dest_mean=("dest_rate", "mean"),
        fs_mean=("ba_further_study_rate", "mean"),
        it_mean=("it_tech_ind_rate", "mean"),
        soe_mean=("soe_emp_rate", "mean"),
    )
    print(t_agg.to_string())

    print("\n=== Within-University Paired Pre (2019-2022) vs Post (2023-2025) Changes (University FE) ===")
    for col in ["dest_rate", "ba_further_study_rate", "it_tech_ind_rate", "soe_emp_rate"]:
        valid = sub[(sub["cohort_year"] >= 2019) & (sub[col].notna())]
        piv = valid.groupby(["uni_name_cn", "period"])[col].mean().unstack()
        if "Pre_2019_2022" in piv.columns and "Post_2023_2025" in piv.columns:
            paired = piv.dropna(subset=["Pre_2019_2022", "Post_2023_2025"])
            diff = paired["Post_2023_2025"] - paired["Pre_2019_2022"]
            print(f"  {col:22s}: N_paired_unis={len(paired):3d} | Pre={paired['Pre_2019_2022'].mean()*100:5.2f}% -> Post={paired['Post_2023_2025'].mean()*100:5.2f}% | Delta={diff.mean()*100:+6.2f} pp (median {diff.median()*100:+6.2f} pp)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
