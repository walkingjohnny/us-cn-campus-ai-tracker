#!/usr/bin/env python3
"""
p0_merge_wage_match_ai_fields.py
================================
Campaign F — Track P0 (Zero-Cost Local Merge):
Merges already-verified Tier-1 official variables from our local first-party archives
into the master panel (`config/cn_uni_employment_panel.json` + expanded Parquet/CSV):
  1. From `data/tech_net_cn/tech_net_cn_all_2011_2023_metrics.parquet` (2011-2023):
     - `monthly_income_rmb` (毕业生月收入, RMB)
     - `major_match_rate` (专业对口率, [0,1])
     - `employer_satisfaction` (用人单位满意度, [0,1])
     - `full_time_students` (全日制在校生数)
  2. From `data/vocational_2024_2025/vocational_2024_2025_metrics.parquet` (2024-2025):
     - `monthly_income_rmb`, `major_match_rate`, `employer_satisfaction`
  3. From `data/undergrad_quality/undergrad_quality_all_2018_2025.parquet` (2018-2025):
     - `domestic_grad_rate` (国内升学率, [0,1])
     - `abroad_rate` (出国境深造率, [0,1])
     - `employer_satisfaction` (用人单位满意度, [0,1])
     - `grad_rate` (应届本科毕业率, [0,1])
     - `degree_rate` (学位授予率, [0,1])
     - `major_added_count` (新增本科专业数)
     - `major_revoked_count` (停招/撤销专业数)
     - `ai_major_mentioned` (是否提及人工智能/大数据等AI相关专业建设)

Enforces strict [0.0, 1.0] rate bounds, plausible income bounds [1200, 35000] RMB,
and zero-duplicate key invariants.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"

TECH_PQ = ROOT / "data" / "tech_net_cn" / "tech_net_cn_all_2011_2023_metrics.parquet"
VOC24_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
UG_PQ = ROOT / "data" / "undergrad_quality" / "undergrad_quality_all_2018_2025.parquet"

ALL_RATE_COLS = (
    "dest_rate",
    "further_study_rate",
    "ba_further_study_rate",
    "direct_emp_rate",
    "flexible_emp_rate",
    "soe_emp_rate",
    "public_sector_rate",
    "home_prov_emp_rate",
    "it_tech_ind_rate",
    "major_match_rate",
    "employer_satisfaction",
    "domestic_grad_rate",
    "abroad_rate",
    "grad_rate",
    "degree_rate",
)


def _clean_rate(v: Any, lo: float = 0.0, hi: float = 1.0) -> float | None:
    if v is None:
        return None
    try:
        fv = float(v)
    except Exception:
        return None
    if math.isnan(fv) or math.isinf(fv):
        return None
    # Normalize percentage > 1.0 if in (1.0, 100.0]
    if 1.0 < fv <= 100.0:
        fv = fv / 100.0
    if lo <= fv <= hi:
        return round(fv, 4)
    return None


def _clean_income(v: Any) -> float | None:
    if v is None:
        return None
    try:
        fv = float(v)
    except Exception:
        return None
    if math.isnan(fv) or math.isinf(fv):
        return None
    if 1200.0 <= fv <= 35000.0:
        return round(fv, 2)
    return None


def _clean_int(v: Any, lo: int = 0, hi: int = 200000) -> int | None:
    if v is None:
        return None
    try:
        fv = float(v)
    except Exception:
        return None
    if math.isnan(fv) or math.isinf(fv):
        return None
    iv = int(round(fv))
    if lo <= iv <= hi:
        return iv
    return None


def main() -> int:
    panel: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key: dict[tuple[str, int], dict[str, Any]] = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel
    }
    fills = Counter()

    def _set_if_null(row: dict[str, Any], col: str, val: Any) -> None:
        if val is not None and row.get(col) is None:
            row[col] = val
            fills[col] += 1

    # 1. tech_net_cn 2011-2023 (prefer matching by (school_name, cohort_year) using detected_cohort_year or index_year)
    if TECH_PQ.exists():
        tdf = pd.read_parquet(TECH_PQ)
        # Only school reports (exclude provincial summary reports)
        if "report_type" in tdf.columns:
            tdf = tdf[tdf["report_type"] == "school"]
        for _, r in tdf.iterrows():
            uni = str(r.get("school_name") or "").strip()
            if not uni:
                continue
            cand_years = []
            dcy = r.get("detected_cohort_year")
            iy = r.get("index_year")
            if pd.notna(dcy):
                cand_years.append(int(float(dcy)))
            if pd.notna(iy):
                iy_int = int(float(iy))
                if iy_int not in cand_years:
                    cand_years.append(iy_int)
            row = None
            for y in cand_years:
                if (uni, y) in by_key:
                    row = by_key[(uni, y)]
                    break
            if not row:
                continue
            _set_if_null(row, "monthly_income_rmb", _clean_income(r.get("monthly_income_rmb")))
            _set_if_null(row, "major_match_rate", _clean_rate(r.get("major_match_rate"), 0.05, 1.0))
            _set_if_null(row, "employer_satisfaction", _clean_rate(r.get("employer_satisfaction"), 0.40, 1.0))
            _set_if_null(row, "full_time_students", _clean_int(r.get("full_time_students"), 100, 150000))

    # 2. vocational 2024-2025
    if VOC24_PQ.exists():
        vdf = pd.read_parquet(VOC24_PQ)
        for _, r in vdf.iterrows():
            uni = str(r.get("uni_name_cn") or "").strip()
            yr = _clean_int(r.get("cohort_year"), 2018, 2026)
            if not uni or yr is None:
                continue
            row = by_key.get((uni, yr))
            if not row:
                continue
            _set_if_null(row, "monthly_income_rmb", _clean_income(r.get("monthly_income_rmb")))
            if "major_match_rate" in vdf.columns:
                _set_if_null(row, "major_match_rate", _clean_rate(r.get("major_match_rate"), 0.05, 1.0))
            if "employer_satisfaction" in vdf.columns:
                _set_if_null(row, "employer_satisfaction", _clean_rate(r.get("employer_satisfaction"), 0.40, 1.0))

    # 3. undergrad quality 2018-2025
    if UG_PQ.exists():
        udf = pd.read_parquet(UG_PQ)
        for _, r in udf.iterrows():
            uni = str(r.get("uni_name_cn") or "").strip()
            yr = _clean_int(r.get("cohort_year"), 2018, 2026)
            if not uni or yr is None:
                continue
            row = by_key.get((uni, yr))
            if not row:
                continue
            _set_if_null(row, "domestic_grad_rate", _clean_rate(r.get("domestic_grad_rate"), 0.001, 0.95))
            _set_if_null(row, "abroad_rate", _clean_rate(r.get("abroad_rate"), 0.001, 0.70))
            _set_if_null(row, "employer_satisfaction", _clean_rate(r.get("employer_satisfaction"), 0.40, 1.0))
            _set_if_null(row, "grad_rate", _clean_rate(r.get("grad_rate"), 0.50, 1.0))
            _set_if_null(row, "degree_rate", _clean_rate(r.get("degree_rate"), 0.50, 1.0))
            _set_if_null(row, "major_added_count", _clean_int(r.get("major_added_count"), 0, 50))
            _set_if_null(row, "major_revoked_count", _clean_int(r.get("major_revoked_count"), 0, 50))
            ai_m = r.get("ai_major_mentioned")
            if pd.notna(ai_m) and row.get("ai_major_mentioned") is None:
                row["ai_major_mentioned"] = bool(ai_m)
                fills["ai_major_mentioned"] += 1

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))

    # Strict invariants check across ALL 15 rate columns + duplicate keys
    bad_rates = []
    seen = set()
    dups = 0
    for r in out_rows:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        if k in seen:
            dups += 1
        seen.add(k)
        for col in ALL_RATE_COLS:
            v = r.get(col)
            if v is not None:
                fv = float(v)
                if not (0.0 <= fv <= 1.0):
                    bad_rates.append((k, col, v))
    if bad_rates or dups:
        raise RuntimeError(f"Invariant violation: bad_rates={bad_rates[:5]} dups={dups}")

    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    # Update variable_non_null_counts in audit json
    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8"))
    all_vars = (
        "total_graduates", "dest_rate", "further_study_rate", "ba_further_study_rate",
        "direct_emp_rate", "flexible_emp_rate", "soe_emp_rate", "public_sector_rate",
        "home_prov_emp_rate", "it_tech_ind_rate",
        "monthly_income_rmb", "major_match_rate", "employer_satisfaction",
        "full_time_students", "domestic_grad_rate", "abroad_rate",
        "grad_rate", "degree_rate", "major_added_count", "major_revoked_count", "ai_major_mentioned",
    )
    audit["variable_non_null_counts"] = {
        c: sum(1 for r in out_rows if r.get(c) is not None) for c in all_vars
    }
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"[P0 MERGE COMPLETE] Total new non-null values added: +{sum(fills.values())}")
    for k, v in fills.most_common():
        print(f"  +{v:5d}  {k}")
    print(f"[Invariants] Rate_Out_Of_[0,1]={len(bad_rates)} | Duplicate_Keys={dups} | Rows={len(out_rows)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
