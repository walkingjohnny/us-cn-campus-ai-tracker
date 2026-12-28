#!/usr/bin/env python3
"""
merge_undergrad_quality_into_panel.py
=====================================
Merges harvested 《本科教学质量报告》 (Campaign B-1 Elite 141 & Campaign B-2 Regular Undergrads)
into the master nationwide China university employment panel (`config/cn_uni_employment_panel.json`,
`data/cn_uni_employment_panel_expanded.parquet`, `data/cn_uni_employment_panel_expanded.csv`)
and refreshes `data/cn_uni_crawl_audit.json`.

Strict Scientific Governance:
  - Tier-1 official `.edu.cn` PDFs/HTMLs (pdftotext + MinerU v4 Cloud VLM) upgrade existing
    Tier-2 (`gaokao_cn`) rows to Tier-1 while preserving any non-null metrics not yet parsed.
  - Existing Tier-1 rows are never overwritten; null fields (`total_graduates`, `dest_rate`,
    `ba_further_study_rate`, `home_prov_emp_rate`) are backfilled cleanly.
  - Tier-2 `dxsbb_verbatim_edu_citation` rows ONLY fill missing `(uni_name_cn, cohort_year)`
    cells or null metrics on existing rows, never overwriting Tier-1 values.
  - Audit reports exact non-overlapping `covered_eligible / eligible_moe` coverage.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from normalize_and_clean_panel import norm_prov  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"
UG_DIR = ROOT / "data" / "undergrad_quality"

ELITE_TIERS = {
    "985_DoubleFirstClass_A",
    "985_DoubleFirstClass_B",
    "211_DoubleFirstClass",
    "211_DoubleFirstClass_Eng",
    "DoubleFirstClass",
}


def is_tier1_method(method: str) -> bool:
    m = (method or "").lower()
    return ("gaokao_cn" not in m) and ("eol_official" not in m) and ("dxsbb" not in m)


def _clean_rate_prop(v: Any, lo_pct: float, hi_pct: float = 100.0) -> float | None:
    """Normalizes either 0-1 proportion or 0-100 percentage into strict 0.0-1.0 proportion."""
    if v is None or pd.isna(v):
        return None
    f = float(v)
    if f > 1.0:
        if lo_pct <= f <= hi_pct:
            return round(f / 100.0, 4)
        return None
    if (lo_pct / 100.0) <= f <= (hi_pct / 100.0):
        return round(f, 4)
    return None


def _clean_int(v: Any, lo: int, hi: int) -> int | None:
    if v is None or pd.isna(v):
        return None
    i = int(round(float(v)))
    return i if lo <= i <= hi else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input-parquet", default=str(UG_DIR / "undergrad_quality_elite_2018_2025.parquet"))
    args = ap.parse_args()

    in_pq = Path(args.input_parquet)
    if not in_pq.exists():
        raise FileNotFoundError(f"Input parquet not found: {in_pq}")

    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    moe_names = set(reg_map.keys())
    inelig = json.loads(INELIG_JSON.read_text(encoding="utf-8"))
    inelig_set = {r["uni_name_cn"] for r in inelig} & moe_names

    RATE_COLS = (
        "dest_rate",
        "further_study_rate",
        "ba_further_study_rate",
        "direct_emp_rate",
        "flexible_emp_rate",
        "soe_emp_rate",
        "public_sector_rate",
        "home_prov_emp_rate",
        "it_tech_ind_rate",
    )

    panel_rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    for r in panel_rows:
        u = r["uni_name_cn"].strip()
        y = int(r["cohort_year"])
        r["uni_name_cn"] = u
        r["cohort_year"] = y
        r["province"] = norm_prov(r.get("province") or reg_map.get(u, {}).get("province", ""))
        for rc in RATE_COLS:
            val = r.get(rc)
            if val is not None and not pd.isna(val) and float(val) > 1.0:
                r[rc] = round(float(val) / 100.0, 4) if float(val) <= 100.0 else None
        by_key[(u, y)] = r

    df = pd.read_parquet(in_pq)
    added = 0
    upgraded_t2_to_t1 = 0
    enriched_t1 = 0

    for rec in df.to_dict(orient="records"):
        u = str(rec["uni_name_cn"]).strip()
        yr = int(rec["cohort_year"])
        if not (2018 <= yr <= 2026):
            continue
        rm = reg_map.get(u, {})
        mode = str(rec.get("extraction_mode") or "")
        new_is_t1 = is_tier1_method(mode)

        tg = _clean_int(rec.get("total_graduates"), 30, 30000)
        dr = _clean_rate_prop(rec.get("dest_rate"), 15.0, 100.0)
        fs = _clean_rate_prop(rec.get("ba_further_study_rate"), 0.2, 95.0)
        hp = _clean_rate_prop(rec.get("home_prov_emp_rate"), 5.0, 100.0)
        if dr is None and tg is None and fs is None:
            continue

        src_url = str(rec.get("pdf_url") or rec.get("source_url") or "")
        local_arch = rec.get("local_pdf") if pd.notna(rec.get("local_pdf")) else None
        sha = rec.get("sha256") if pd.notna(rec.get("sha256")) else None

        new_row = {
            "uni_name_cn": u,
            "uni_tier": rm.get("uni_tier") or str(rec.get("uni_tier") or ""),
            "province": norm_prov(rm.get("province") or str(rec.get("province") or "")),
            "cohort_year": yr,
            "total_graduates": tg,
            "dest_rate": dr,
            "further_study_rate": fs,
            "ba_further_study_rate": fs,
            "direct_emp_rate": None,
            "flexible_emp_rate": None,
            "soe_emp_rate": None,
            "public_sector_rate": None,
            "home_prov_emp_rate": hp,
            "it_tech_ind_rate": None,
            "source_url": src_url,
            "sha256": sha,
            "local_archive": local_arch,
            "extraction_method": f"undergrad_quality_{mode}",
        }

        key = (u, yr)
        if key not in by_key:
            by_key[key] = new_row
            added += 1
        else:
            cur = by_key[key]
            cur_is_t1 = is_tier1_method(cur.get("extraction_method", ""))
            if new_is_t1 and not cur_is_t1:
                # Upgrade Tier-2 to Tier-1 while preserving non-null metrics not yet parsed
                merged = dict(cur)
                merged["source_url"] = src_url or cur.get("source_url")
                merged["sha256"] = sha or cur.get("sha256")
                merged["local_archive"] = local_arch or cur.get("local_archive")
                merged["extraction_method"] = f"undergrad_quality_{mode}"
                for col in ("total_graduates", "dest_rate", "further_study_rate", "ba_further_study_rate", "home_prov_emp_rate"):
                    if new_row[col] is not None:
                        merged[col] = new_row[col]
                by_key[key] = merged
                upgraded_t2_to_t1 += 1
            else:
                changed = False
                for col in ("total_graduates", "dest_rate", "further_study_rate", "ba_further_study_rate", "home_prov_emp_rate"):
                    if cur.get(col) is None and new_row[col] is not None:
                        cur[col] = new_row[col]
                        changed = True
                if changed:
                    enriched_t1 += 1

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")

    out_df = pd.DataFrame(out_rows)
    out_df.to_parquet(PANEL_PQ, index=False)
    out_df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    # Compute clean audit stats
    all_unis = {r["uni_name_cn"] for r in out_rows}
    elig_moe = moe_names - inelig_set
    cov_elig = all_unis & elig_moe
    uncov_elig = sorted(elig_moe - cov_elig)

    t1_rows = sum(1 for r in out_rows if is_tier1_method(r.get("extraction_method", "")))
    t2_rows = len(out_rows) - t1_rows

    # Elite 141 matrix audit
    elite_names = {r["uni_name_cn"] for r in reg if r.get("uni_tier") in ELITE_TIERS}
    elite_yr_any = defaultdict(int)
    elite_yr_t1 = defaultdict(int)
    for r in out_rows:
        if r["uni_name_cn"] in elite_names:
            y = int(r["cohort_year"])
            if 2018 <= y <= 2025:
                elite_yr_any[y] += 1
                if is_tier1_method(r.get("extraction_method", "")):
                    elite_yr_t1[y] += 1

    # Refresh cn_uni_crawl_audit.json preserving existing keys
    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8")) if AUDIT_JSON.exists() else {}
    audit.update({
        "total_unique_universities": len(all_unis),
        "total_school_year_rows": len(out_rows),
        "tier1_official_rows": t1_rows,
        "tier2_secondary_rows": t2_rows,
        "moe_registry_total": len(moe_names),
        "moe_ineligible_no_graduating_cohort": len(inelig_set),
        "moe_eligible_total": len(elig_moe),
        "moe_covered_eligible": len(cov_elig),
        "moe_effective_coverage_pct": round(len(cov_elig) / len(elig_moe) * 100.0, 2),
        "moe_remaining_uncovered_count": len(uncov_elig),
        "moe_remaining_uncovered": uncov_elig,
        "elite_141_year_coverage_any": {str(y): elite_yr_any[y] for y in range(2018, 2026)},
        "elite_141_year_coverage_tier1": {str(y): elite_yr_t1[y] for y in range(2018, 2026)},
    })
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"[Undergrad Merge] +{added} new rows | {upgraded_t2_to_t1} Tier2->Tier1 upgrades | {enriched_t1} enriched")
    print(f"[Panel Totals] {len(all_unis)} unique unis | {len(out_rows)} school-year rows ({t1_rows} Tier-1, {t2_rows} Tier-2)")
    print(f"[MOE Coverage] {len(cov_elig)}/{len(elig_moe)} ({len(cov_elig)/len(elig_moe)*100:.2f}%) | Remaining={len(uncov_elig)}")
    print("\n[Elite 141 Matrix (2018-2025)] Year | Any | Tier-1 Official")
    tot_any = tot_t1 = 0
    for y in range(2018, 2026):
        tot_any += elite_yr_any[y]
        tot_t1 += elite_yr_t1[y]
        print(f"  {y} | {elite_yr_any[y]:3d}/141 | {elite_yr_t1[y]:3d}/141")
    print(f"  SUM | {tot_any:4d}/1128 ({tot_any/1128*100:.1f}%) | {tot_t1:4d}/1128 ({tot_t1/1128*100:.1f}%)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
