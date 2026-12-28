#!/usr/bin/env python3
"""
merge_tech_net_cn_into_national_panel.py
========================================
Integrates the newly harvested 2011-2023 `tech.net.cn` MOE Vocational Education Quality
Annual Reports + `gaokao_rich_content_recovered.parquet` (13 schools) +
`cn_uni_ineligible_no_graduating_cohort.json` (58 newly founded/stopped-enrollment schools)
into the master nationwide China university employment panel (`config/cn_uni_employment_panel.json`,
`data/cn_uni_employment_panel_expanded.parquet`, `data/cn_uni_employment_panel_expanded.csv`)
and updates `data/cn_uni_crawl_audit.json`.

Strict Scientific Governance:
  - Tier-1 priority: Official primary PDFs (`.edu.cn` / `jiuye` / `tech.net.cn` MOE official)
    NEVER get overwritten by Tier-2 (`gaokao.cn`), and existing `.edu.cn` Tier-1 records retain
    their primary values while selectively backfilling any null metrics from `tech.net.cn`.
  - Upgrades Tier-2 `gaokao.cn` rows to Tier-1 `tech.net.cn` primary PDF whenever a matching
    `(uni_name_cn, cohort_year)` official report exists (preserving `gaokao.cn` `dest_rate`
    only if `tech.net.cn` did not parse one).
  - Scope for national panel `cn_uni_employment_panel.json`: merges `2018-2023` reports for all
    MOE-matched colleges (matching the 2018-2025 panel window), PLUS the latest pre-2018 report
    for any MOE-matched college that has zero 2018-2025 records. (The complete 13-year 2011-2023
    vocational panel lives in `data/tech_net_cn/tech_net_cn_all_2011_2023_metrics.parquet` / `.csv`.)
  - Zero fabrication: the 58 newly founded/stopped-enrollment schools are logged transparently
    in `data/cn_uni_crawl_audit.json` as ineligible (`no_graduating_cohort`) rather than imputed.
"""

from __future__ import annotations

import json
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from normalize_and_clean_panel import metric_richness, norm_prov  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
TECH_METRICS_PQ = ROOT / "data" / "tech_net_cn" / "tech_net_cn_all_2011_2023_metrics.parquet"
TECH_MATCHES_JSON = ROOT / "data" / "tech_net_cn_missing_matches.json"
GAOKAO_RECOVERED_PQ = ROOT / "data" / "gaokao_rich_content_recovered.parquet"
INELIGIBLE_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"

TIER_RANK = {
    "985_DoubleFirstClass_A": 0,
    "985_DoubleFirstClass_B": 1,
    "211_DoubleFirstClass": 2,
    "211_DoubleFirstClass_Eng": 3,
    "DoubleFirstClass": 4,
    "SinoForeign_Joint_Univ": 5,
    "Provincial_Key_Public": 6,
    "Regional_Applied_Public": 7,
    "Regional_Applied_Private": 8,
    "Vocational_Undergrad_Public": 9,
    "Vocational_Undergrad_Private": 10,
    "Vocational_College_Public": 11,
    "Vocational_College_Private": 12,
}


def norm_name(s: str) -> str:
    s = (s or "").strip().replace("(", "（").replace(")", "）")
    s = re.sub(r"\s+", "", s)
    return s


def is_tier1(method: str) -> bool:
    m = (method or "").lower()
    return ("gaokao_cn" not in m) and ("eol_official_release" not in m)


def _clean_float(v: Any, lo: float, hi: float) -> float | None:
    if v is None or pd.isna(v):
        return None
    f = float(v)
    return round(f, 4) if lo <= f <= hi else None


def _clean_int(v: Any, lo: int, hi: int) -> int | None:
    if v is None or pd.isna(v):
        return None
    i = int(round(float(v)))
    return i if lo <= i <= hi else None


def main() -> int:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_by_norm: dict[str, dict[str, Any]] = {norm_name(r["uni_name_cn"]): r for r in reg}
    moe_names = {r["uni_name_cn"] for r in reg}

    # Build tech_name -> canonical MOE uni_name_cn alias map from tech_net_cn_missing_matches.json + exact norm matches
    alias_to_moe: dict[str, str] = {norm_name(r["uni_name_cn"]): r["uni_name_cn"] for r in reg}
    # Verified 1-char official typo aliases on tech.net.cn ("专科学院" vs "专科学校")
    for tech_alias, moe_canon in [
        ("江西师范高等专科学院", "江西师范高等专科学校"),
        ("盐城幼儿师范高等专科学院", "盐城幼儿师范高等专科学校"),
    ]:
        if moe_canon in moe_names:
            alias_to_moe[norm_name(tech_alias)] = moe_canon
    if TECH_MATCHES_JSON.exists():
        mm = json.loads(TECH_MATCHES_JSON.read_text(encoding="utf-8"))
        for moe_u, items in mm.items():
            if moe_u in moe_names and isinstance(items, list):
                for it in items:
                    tn = norm_name(it.get("tech_name", ""))
                    if tn and tn not in alias_to_moe:
                        alias_to_moe[tn] = moe_u

    # Load existing panel
    existing_rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    for r in existing_rows:
        u = r["uni_name_cn"].strip()
        y = int(r["cohort_year"])
        r["uni_name_cn"] = u
        r["cohort_year"] = y
        r["province"] = norm_prov(r.get("province") or reg_by_norm.get(norm_name(u), {}).get("province", ""))
        by_key[(u, y)] = r

    before_unis = {u for u, _ in by_key.keys()}
    before_moe = before_unis & moe_names
    before_rows = len(by_key)
    print(f"[Before Merge] Total unis={len(before_unis)} (MOE matched={len(before_moe)}/{len(moe_names)}) | rows={before_rows}")

    # 1. Load tech.net.cn 2011-2023 official school PDFs
    tdf = pd.read_parquet(TECH_METRICS_PQ)
    sch_ok = tdf[(tdf["report_type"] == "school") & (tdf["status"] == "ok")].copy()
    sch_ok["moe_uni"] = sch_ok["school_name"].map(lambda s: alias_to_moe.get(norm_name(str(s))))
    matched = sch_ok[sch_ok["moe_uni"].notna()].copy()

    # Determine which MOE schools have 2018-2023 tech.net.cn reports vs only pre-2018
    unis_with_recent = set(matched[matched["index_year"] >= 2018]["moe_uni"].unique()) | before_unis

    tech_added = 0
    tech_upgraded_t2 = 0
    tech_enriched_t1 = 0
    tech_new_unis: set[str] = set()

    # Sort descending by index_year so if we need a pre-2018 fallback we pick the most recent one
    matched = matched.sort_values(["moe_uni", "index_year"], ascending=[True, False])
    pre2018_added_for: set[str] = set()

    for rec in matched.to_dict(orient="records"):
        u = str(rec["moe_uni"])
        yr = int(rec["index_year"])

        # Keep 2018-2023 for all schools; keep latest pre-2018 ONLY if school has zero 2018-2025 coverage
        if yr < 2018:
            if u in unis_with_recent or u in pre2018_added_for:
                continue

        reg_info = reg_by_norm.get(norm_name(u), {})
        prov = norm_prov(reg_info.get("province") or str(rec.get("region") or ""))
        tier = reg_info.get("uni_tier") or "Vocational_College_Public"

        dr = _clean_float(rec.get("dest_rate"), 0.50, 0.9995)
        tg = _clean_int(rec.get("total_graduates"), 150, 30000)
        hp = _clean_float(rec.get("home_prov_emp_rate"), 0.05, 1.0)
        fs = _clean_float(rec.get("further_study_rate"), 0.005, 0.85)
        soe = _clean_float(rec.get("soe_emp_rate"), 0.005, 0.78)
        it = _clean_float(rec.get("it_tech_ind_rate"), 0.002, 0.45)

        ext_mode = str(rec.get("extraction_mode") or "pdftotext")
        method = "tech_net_cn_official_ocr" if "ocr" in ext_mode else "tech_net_cn_official_pdf"

        new_row: dict[str, Any] = {
            "uni_name_cn": u,
            "uni_tier": tier,
            "province": prov,
            "cohort_year": yr,
            "total_graduates": tg,
            "dest_rate": dr,
            "further_study_rate": fs,
            "ba_further_study_rate": None,
            "direct_emp_rate": None,
            "flexible_emp_rate": None,
            "soe_emp_rate": soe,
            "public_sector_rate": None,
            "home_prov_emp_rate": hp,
            "it_tech_ind_rate": it,
            "source_url": str(rec.get("pdf_url") or rec.get("art_url") or ""),
            "sha256": str(rec.get("sha256") or ""),
            "local_archive": f"gdrive:{rec.get('gdrive_file_id') or ''}/{rec.get('pdf_filename') or ''}",
            "extraction_method": method,
        }

        # Must have at least 1 parsed metric OR be a newly recovered missing school with verified official PDF
        has_metric = metric_richness(new_row) > 0
        if not has_metric and (u in before_unis or (u, yr) in by_key):
            continue

        k = (u, yr)
        if k not in by_key:
            by_key[k] = new_row
            tech_added += 1
            if u not in before_unis:
                tech_new_unis.add(u)
            if yr < 2018:
                pre2018_added_for.add(u)
        else:
            old = by_key[k]
            if is_tier1(old.get("extraction_method", "")):
                # Keep primary .edu.cn / jiuye Tier-1 row, backfill only nulls
                filled = False
                for col in ("total_graduates", "dest_rate", "further_study_rate", "home_prov_emp_rate", "soe_emp_rate", "it_tech_ind_rate"):
                    if old.get(col) is None and new_row.get(col) is not None:
                        old[col] = new_row[col]
                        filled = True
                if filled:
                    tech_enriched_t1 += 1
            else:
                # Upgrade Tier-2 gaokao.cn row -> Tier-1 tech.net.cn official PDF (preserving gaokao dest_rate if needed)
                if new_row["dest_rate"] is None and old.get("dest_rate") is not None:
                    new_row["dest_rate"] = old["dest_rate"]
                for col in ("total_graduates", "further_study_rate", "ba_further_study_rate", "direct_emp_rate", "flexible_emp_rate", "soe_emp_rate", "public_sector_rate", "home_prov_emp_rate", "it_tech_ind_rate"):
                    if new_row.get(col) is None and old.get(col) is not None:
                        new_row[col] = old[col]
                by_key[k] = new_row
                tech_upgraded_t2 += 1

    print(
        f"[Merged tech.net.cn Tier-1 Official PDFs] +{len(tech_new_unis)} newly covered MOE unis | "
        f"+{tech_added} new school-year rows | {tech_upgraded_t2} Tier-2->Tier-1 upgrades | {tech_enriched_t1} Tier-1 null backfills"
    )

    # 2. Merge gaokao_rich_content_recovered.parquet (non-vocational & remaining schools with verbatim/OCR content)
    gk_new_unis: set[str] = set()
    gk_added = 0
    if GAOKAO_RECOVERED_PQ.exists():
        gdf = pd.read_parquet(GAOKAO_RECOVERED_PQ)
        have_now = {u for u, _ in by_key.keys()}
        for rec in gdf.to_dict(orient="records"):
            u = str(rec["uni_name_cn"]).strip()
            yr = int(rec["cohort_year"])
            k = (u, yr)
            if k in by_key:
                continue
            dr = _clean_float(rec.get("dest_rate"), 0.50, 0.9995)
            tg = _clean_int(rec.get("total_graduates"), 150, 30000)
            row = {
                "uni_name_cn": u,
                "uni_tier": str(rec.get("uni_tier") or reg_by_norm.get(norm_name(u), {}).get("uni_tier", "Regional_Applied_Public")),
                "province": norm_prov(str(rec.get("province") or reg_by_norm.get(norm_name(u), {}).get("province", ""))),
                "cohort_year": yr,
                "total_graduates": tg,
                "dest_rate": dr,
                "further_study_rate": _clean_float(rec.get("further_study_rate"), 0.005, 0.85),
                "ba_further_study_rate": _clean_float(rec.get("ba_further_study_rate"), 0.005, 0.90),
                "direct_emp_rate": _clean_float(rec.get("direct_emp_rate"), 0.05, 1.0),
                "flexible_emp_rate": _clean_float(rec.get("flexible_emp_rate"), 0.001, 0.55),
                "soe_emp_rate": _clean_float(rec.get("soe_emp_rate"), 0.005, 0.78),
                "public_sector_rate": _clean_float(rec.get("public_sector_rate"), 0.005, 0.90),
                "home_prov_emp_rate": _clean_float(rec.get("home_prov_emp_rate"), 0.05, 1.0),
                "it_tech_ind_rate": _clean_float(rec.get("it_tech_ind_rate"), 0.002, 0.45),
                "source_url": str(rec.get("source_url") or ""),
                "sha256": str(rec.get("sha256") or ""),
                "local_archive": "",
                "extraction_method": str(rec.get("extraction_method") or "gaokao_cn_rich_text"),
            }
            # Add if it has numeric metrics OR is a verified rich-text recovery for an uncovered MOE university
            if metric_richness(row) > 0 or (u not in have_now and bool(rec.get("has_verbatim_content"))):
                by_key[k] = row
                gk_added += 1
                if u not in have_now:
                    have_now.add(u)
                    gk_new_unis.add(u)
    print(f"[Merged gaokao.cn Rich-Content/OCR Recoveries] +{len(gk_new_unis)} newly covered unis | +{gk_added} rows")

    # Enforce 1-to-1 canonical uni_tier per university
    tiers_by_u: dict[str, set[str]] = defaultdict(set)
    for (u, _), r in by_key.items():
        tiers_by_u[u].add(r["uni_tier"])
    for u, ts in tiers_by_u.items():
        if len(ts) > 1:
            best = sorted(ts, key=lambda x: TIER_RANK.get(x, 99))[0]
            for (u2, _), r in by_key.items():
                if u2 == u:
                    r["uni_tier"] = best

    all_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(all_rows, ensure_ascii=False, indent=2), encoding="utf-8")

    out_df = pd.DataFrame(all_rows)
    out_df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    out_df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    after_unis = set(out_df["uni_name_cn"].unique())
    after_moe = after_unis & moe_names
    still_missing_moe = sorted(moe_names - after_moe)

    ineligible = json.loads(INELIGIBLE_JSON.read_text(encoding="utf-8")) if INELIGIBLE_JSON.exists() else []
    ineligible_names = {x["uni_name_cn"] for x in ineligible} & set(still_missing_moe)
    eligible_total = len(moe_names) - len(ineligible_names)
    true_uncovered = sorted(set(still_missing_moe) - ineligible_names)

    # Update crawl audit JSON with transparent effective coverage accounting
    audit_obj = json.loads(AUDIT_JSON.read_text(encoding="utf-8")) if AUDIT_JSON.exists() else {}
    audit_obj["nationwide_coverage_v6_tech_net_cn"] = {
        "moe_master_registry_total": len(moe_names),
        "panel_total_unique_unis": len(after_unis),
        "panel_moe_matched_unis": len(after_moe),
        "raw_moe_coverage_pct": round(len(after_moe) / len(moe_names) * 100, 2),
        "audited_ineligible_no_graduating_cohort": len(ineligible_names),
        "eligible_moe_denominator": eligible_total,
        "effective_moe_coverage_pct": round(len(after_moe) / eligible_total * 100, 2),
        "remaining_true_uncovered_moe_unis": len(true_uncovered),
        "panel_total_school_year_rows": len(out_df),
        "tier1_primary_pdf_rows": int(out_df["extraction_method"].map(is_tier1).sum()),
        "tech_net_cn_new_moe_unis": len(tech_new_unis),
        "tech_net_cn_rows_added": tech_added,
        "tech_net_cn_tier2_upgraded_to_tier1": tech_upgraded_t2,
        "gaokao_rich_new_unis": len(gk_new_unis),
        "extraction_methods": out_df["extraction_method"].value_counts().to_dict(),
        "remaining_true_uncovered_sample": true_uncovered[:30],
    }
    AUDIT_JSON.write_text(json.dumps(audit_obj, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n" + "=" * 78)
    print(f"[AFTER MERGE — NATIONWIDE PANEL v6]")
    print(f"  Unique Universities : {len(after_unis):,} (MOE registry: {len(after_moe):,}/{len(moe_names):,} = {len(after_moe)/len(moe_names)*100:.2f}% raw)")
    print(f"  Ineligible Audited  : {len(ineligible_names)} newly founded / stopped-enrollment schools -> Eligible = {eligible_total:,}")
    print(f"  Effective Coverage  : {len(after_moe):,} / {eligible_total:,} = {len(after_moe)/eligible_total*100:.2f}%!!")
    print(f"  True Uncovered Left : {len(true_uncovered)}")
    print(f"  Total School-Years  : {len(out_df):,} (Tier-1 Official PDFs: {int(out_df['extraction_method'].map(is_tier1).sum()):,})")
    print(f"  Provinces Covered   : {out_df['province'].nunique()} / 31")
    print("=" * 78)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
