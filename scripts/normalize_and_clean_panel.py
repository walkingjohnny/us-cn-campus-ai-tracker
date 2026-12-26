#!/usr/bin/env python3
"""
normalize_and_clean_panel.py
============================
Normalizes province short names (2-3 char Chinese standard across all 31 mainland provinces),
reconciles university tiers against `cn_master_university_registry.json`, removes any exact
duplicate (uni_name_cn, cohort_year) keys (keeping the richest record), and writes clean
JSON / CSV / Parquet outputs.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

PROV_MAP = {
    "北京市": "北京", "北京": "北京",
    "天津市": "天津", "天津": "天津",
    "河北省": "河北", "河北": "河北",
    "山西省": "山西", "山西": "山西",
    "内蒙古自治区": "内蒙古", "内蒙古": "内蒙古",
    "辽宁省": "辽宁", "辽宁": "辽宁",
    "吉林省": "吉林", "吉林": "吉林",
    "黑龙江省": "黑龙江", "黑龙江": "黑龙江",
    "上海市": "上海", "上海": "上海",
    "江苏省": "江苏", "江苏": "江苏",
    "浙江省": "浙江", "浙江": "浙江",
    "安徽省": "安徽", "安徽": "安徽",
    "福建省": "福建", "福建": "福建",
    "江西省": "江西", "江西": "江西",
    "山东省": "山东", "山东": "山东",
    "河南省": "河南", "河南": "河南",
    "湖北省": "湖北", "湖北": "湖北",
    "湖南省": "湖南", "湖南": "湖南",
    "广东省": "广东", "广东": "广东",
    "广西壮族自治区": "广西", "广西": "广西",
    "海南省": "海南", "海南": "海南",
    "重庆市": "重庆", "重庆": "重庆",
    "四川省": "四川", "四川": "四川",
    "贵州省": "贵州", "贵州": "贵州",
    "云南省": "云南", "云南": "云南",
    "西藏自治区": "西藏", "西藏": "西藏",
    "陕西省": "陕西", "陕西": "陕西",
    "甘肃省": "甘肃", "甘肃": "甘肃",
    "青海省": "青海", "青海": "青海",
    "宁夏回族自治区": "宁夏", "宁夏": "宁夏",
    "新疆维吾尔自治区": "新疆", "新疆": "新疆",
}

METRIC_COLS = (
    "total_graduates", "dest_rate", "further_study_rate", "ba_further_study_rate",
    "direct_emp_rate", "flexible_emp_rate", "soe_emp_rate", "public_sector_rate",
    "home_prov_emp_rate", "it_tech_ind_rate",
)


def norm_prov(p: str) -> str:
    p = (p or "").strip()
    if p in PROV_MAP:
        return PROV_MAP[p]
    for k, v in PROV_MAP.items():
        if p.startswith(v):
            return v
    return p or "未知"


def metric_richness(r: dict[str, Any]) -> int:
    return sum(1 for c in METRIC_COLS if r.get(c) is not None)


def main() -> int:
    rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg: list[dict[str, Any]] = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}

    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    for r in rows:
        u = r["uni_name_cn"].strip()
        y = int(r["cohort_year"])
        r["uni_name_cn"] = u
        r["cohort_year"] = y
        # Reconcile province & tier cleanly
        raw_p = r.get("province") or reg_map.get(u, {}).get("province", "")
        r["province"] = norm_prov(raw_p)
        if not r.get("uni_tier") and u in reg_map:
            r["uni_tier"] = reg_map[u]["uni_tier"]

        k = (u, y)
        if k not in by_key or metric_richness(r) > metric_richness(by_key[k]):
            by_key[k] = r

    cleaned = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(cleaned, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(cleaned)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    provs = sorted(df["province"].unique())
    all_31 = sorted(set(PROV_MAP.values()))
    missing_31 = [p for p in all_31 if p not in provs]
    print(f"[Normalized] {df['uni_name_cn'].nunique()} unis | {len(df)} reports | {len(provs)}/31 provinces")
    print(f"  Covered provinces ({len(provs)}): {provs}")
    print(f"  Missing provinces ({len(missing_31)}): {missing_31}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
