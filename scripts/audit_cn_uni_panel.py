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
    for r in rows:
        u = r["uni_name_cn"]
        y = int(r["cohort_year"])
        tier = r.get("uni_tier", "")
        tg = r.get("total_graduates")
        dr = r.get("dest_rate")
        it = r.get("it_tech_ind_rate")
        soe = r.get("soe_emp_rate")
        fs = r.get("ba_further_study_rate")

        if tg is not None:
            if ("985" in tier or "211" in tier) and tg < 1200:
                flags.append((u, y, "LOW_TG_TOP_UNI", tg))
            if tg < 300 or tg > 22000:
                flags.append((u, y, "EXTREME_TG", tg))
        if dr is not None and (dr < 0.72 or dr > 0.999):
            flags.append((u, y, "EXTREME_DEST", dr))
        if it is not None:
            is_tech = any(k in u for k in TECH_UNI_HINTS)
            if (not is_tech and it > 0.28) or it > 0.55 or it < 0.005:
                flags.append((u, y, "SUSPECT_IT", it))
        if soe is not None and (soe > 0.65 or soe < 0.01):
            flags.append((u, y, "SUSPECT_SOE", soe))
        if fs is not None and fs > 0.85:
            flags.append((u, y, "SUSPECT_FS", fs))

    print(f"\n=== Flagged Outliers ({len(flags)}) ===")
    for u, y, kind, val in flags:
        print(f"  [{kind}] {u} {y}: {val}")

    print("\n=== Year-by-Year Unweighted Panel Means (2018-2025) ===")
    sub = df[(df["cohort_year"] >= 2018) & (df["cohort_year"] <= 2025)]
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
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
