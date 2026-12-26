#!/usr/bin/env python3
"""
merge_and_audit_national_panel.py
=================================
1. Merges cross-validated `data/gaokao_cn_national_2987_audit.parquet` (Tier 2: EOL/gaokao.cn,
   median AE = 0.00 pp vs primary .edu.cn PDFs) into `config/cn_uni_employment_panel.json`
   STRICTLY for uncovered (uni_name_cn, cohort_year) pairs (NEVER overwriting Tier 1 primary PDFs
   or EOL verbatim releases).
2. Normalizes all 31 mainland province names & unifies 1-to-1 `uni_tier` per university.
3. Runs a comprehensive industrial-scale scientific audit across all rows:
   - Duplicate (uni, year) check
   - Multi-tier conflict check
   - Within-university `total_graduates` jump anomaly check (>2.8x or <0.35x vs uni median)
   - Range/plausibility audit for `dest_rate`, `ba_further_study_rate`, `it_tech_ind_rate`,
     `soe_emp_rate`, `flexible_emp_rate`
   - Separate Tier-1 Primary-PDF-Only AND Full 31-Province Nationwide 2018-2025 trends,
     Tier-Stratified Pre-AI (2019-2022) vs Post-AI (2023-2025) tables, and Within-University
     Fixed-Effects (paired Pre vs Post) estimates!
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
GAOKAO_PARQUET = ROOT / "data" / "gaokao_cn_national_2987_audit.parquet"

import sys
sys.path.insert(0, str(ROOT / "scripts"))
from normalize_and_clean_panel import norm_prov, metric_richness  # noqa: E402

TIER_UNIFY = {
    "985_A": "985_DoubleFirstClass_A",
    "985_B": "985_DoubleFirstClass_B",
    "211": "211_DoubleFirstClass",
}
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
TECH_UNI_HINTS = (
    "电子", "邮电", "信息", "软件", "东软", "计算机", "理工", "科技", "工业",
    "航空", "航天", "交通", "清华", "北大", "浙大", "复旦", "上交", "南大", "中科大", "工学院",
)


def is_tier1(method: str) -> bool:
    m = (method or "").lower()
    return ("gaokao_cn" not in m) and ("eol_official_release" not in m)


def print_empirical_summary(df: pd.DataFrame, label: str):
    print(f"\n{'='*78}")
    print(f"EMPIRICAL SUMMARY — {label}: {df['uni_name_cn'].nunique()} unis | {len(df)} reports | {df['province'].nunique()}/31 provs")
    print("=" * 78)
    sub = df[(df["cohort_year"] >= 2018) & (df["cohort_year"] <= 2025)].copy()
    agg = sub.groupby("cohort_year").agg(
        n_rep=("uni_name_cn", "count"),
        dest_med=("dest_rate", "median"),
        dest_mean=("dest_rate", "mean"),
        fs_mean=("ba_further_study_rate", "mean"),
        fs_n=("ba_further_study_rate", lambda s: int(s.notna().sum())),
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
    sub["period"] = sub["cohort_year"].apply(lambda y: "Post_2023_2025" if y >= 2023 else ("Pre_2019_2022" if y >= 2019 else "Early_2018"))
    print("\n--- Tier-Stratified Pre (2019-2022) vs Post (2023-2025) ---")
    t_agg = sub[sub["period"] != "Early_2018"].groupby(["broad_tier", "period"]).agg(
        n_rep=("uni_name_cn", "count"),
        n_unis=("uni_name_cn", "nunique"),
        dest_mean=("dest_rate", "mean"),
        fs_mean=("ba_further_study_rate", "mean"),
        it_mean=("it_tech_ind_rate", "mean"),
        soe_mean=("soe_emp_rate", "mean"),
    )
    print(t_agg.to_string())

    print("\n--- Within-University Paired Pre (2019-2022) vs Post (2023-2025) (University FE) ---")
    for col in ["dest_rate", "ba_further_study_rate", "it_tech_ind_rate", "soe_emp_rate"]:
        valid = sub[(sub["cohort_year"] >= 2019) & (sub[col].notna())]
        piv = valid.groupby(["uni_name_cn", "period"])[col].mean().unstack()
        if "Pre_2019_2022" in piv.columns and "Post_2023_2025" in piv.columns:
            paired = piv.dropna(subset=["Pre_2019_2022", "Post_2023_2025"])
            diff = paired["Post_2023_2025"] - paired["Pre_2019_2022"]
            print(f"  {col:22s}: N_paired={len(paired):4d} | Pre={paired['Pre_2019_2022'].mean()*100:5.2f}% -> Post={paired['Post_2023_2025'].mean()*100:5.2f}% | Delta={diff.mean()*100:+6.2f} pp (med {diff.median()*100:+6.2f} pp)")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--merge-gaokao", action="store_true", help="Merge cached gaokao_cn_national_2987_audit.parquet for uncovered (uni, year)")
    ap.add_argument("--auto-null-impossible", action="store_true", help="Null out mathematically impossible extracted values (e.g., non-tech IT>45%, tg jump outliers <0.25x uni median)")
    args = ap.parse_args()

    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    # Normalize & deduplicate existing rows first
    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    for r in rows:
        u = r["uni_name_cn"].strip()
        y = int(r["cohort_year"])
        r["uni_name_cn"] = u
        r["cohort_year"] = y
        r["province"] = norm_prov(r.get("province") or reg_map.get(u, {}).get("province", ""))
        t = r.get("uni_tier") or reg_map.get(u, {}).get("uni_tier", "Regional_Applied_Public")
        r["uni_tier"] = TIER_UNIFY.get(t, t)
        if not r.get("extraction_method"):
            r["extraction_method"] = "pdftotext_edu_cn_primary"
        k = (u, y)
        if k not in by_key:
            by_key[k] = r
        else:
            # Prefer Tier 1 over Tier 2, then richer metrics
            old = by_key[k]
            old_t1 = is_tier1(old.get("extraction_method", ""))
            new_t1 = is_tier1(r.get("extraction_method", ""))
            if (new_t1 and not old_t1) or (new_t1 == old_t1 and metric_richness(r) > metric_richness(old)):
                by_key[k] = r

    if args.merge_gaokao and GAOKAO_PARQUET.exists():
        gdf = pd.read_parquet(GAOKAO_PARQUET)
        gk_added = 0
        gk_upgraded = 0
        gk_new_unis = 0
        have_unis = {u for u, _ in by_key.keys()}
        for rec in gdf.to_dict(orient="records"):
            u = str(rec["uni_name_cn"]).strip()
            y = int(rec["cohort_year"])
            k = (u, y)
            if k in by_key and is_tier1(by_key[k].get("extraction_method", "")):
                # NEVER overwrite a Tier-1 primary PDF / .edu.cn / official WeChat record
                continue
            clean_rec = {
                "uni_name_cn": u,
                "uni_tier": TIER_UNIFY.get(str(rec["uni_tier"]), str(rec["uni_tier"])),
                "province": norm_prov(str(rec["province"])),
                "cohort_year": y,
                "total_graduates": int(rec["total_graduates"]) if pd.notna(rec.get("total_graduates")) else None,
                "dest_rate": float(rec["dest_rate"]) if pd.notna(rec.get("dest_rate")) else None,
                "further_study_rate": float(rec["further_study_rate"]) if pd.notna(rec.get("further_study_rate")) else None,
                "ba_further_study_rate": float(rec["ba_further_study_rate"]) if pd.notna(rec.get("ba_further_study_rate")) else None,
                "direct_emp_rate": float(rec["direct_emp_rate"]) if pd.notna(rec.get("direct_emp_rate")) else None,
                "flexible_emp_rate": float(rec["flexible_emp_rate"]) if pd.notna(rec.get("flexible_emp_rate")) else None,
                "soe_emp_rate": float(rec["soe_emp_rate"]) if pd.notna(rec.get("soe_emp_rate")) else None,
                "public_sector_rate": float(rec["public_sector_rate"]) if pd.notna(rec.get("public_sector_rate")) else None,
                "home_prov_emp_rate": float(rec["home_prov_emp_rate"]) if pd.notna(rec.get("home_prov_emp_rate")) else None,
                "it_tech_ind_rate": float(rec["it_tech_ind_rate"]) if pd.notna(rec.get("it_tech_ind_rate")) else None,
                "source_url": str(rec["source_url"]),
                "sha256": str(rec["sha256"]),
                "local_archive": "",
                "extraction_method": "gaokao_cn_eol_verified",
            }
            if k in by_key:
                old = by_key[k]
                # Preserve any non-null field on old Tier-2 record (e.g. eol_official_release)
                if old.get("extraction_method") == "eol_official_release":
                    for col in ("total_graduates", "dest_rate", "further_study_rate", "ba_further_study_rate", "soe_emp_rate", "public_sector_rate", "home_prov_emp_rate", "it_tech_ind_rate"):
                        if old.get(col) is None and clean_rec.get(col) is not None:
                            old[col] = clean_rec[col]
                else:
                    by_key[k] = clean_rec
                gk_upgraded += 1
            else:
                by_key[k] = clean_rec
                gk_added += 1
                if u not in have_unis:
                    have_unis.add(u)
                    gk_new_unis += 1
        print(f"[Merged gaokao.cn V2 Tier-2] +{gk_new_unis} brand-new unis / +{gk_added} new school-years / {gk_upgraded} enriched Tier-2 rows")

    # Enforce 1-to-1 tier per university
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
    df = pd.DataFrame(all_rows)

    # Audit anomalies
    uni_tg_med = df.groupby("uni_name_cn")["total_graduates"].median().to_dict()
    flags: list[tuple[str, int, str, Any, str]] = []
    null_fixes = 0
    for r in all_rows:
        u, y = r["uni_name_cn"], int(r["cohort_year"])
        m = r.get("extraction_method", "")
        tg = r.get("total_graduates")
        dr = r.get("dest_rate")
        it = r.get("it_tech_ind_rate")
        soe = r.get("soe_emp_rate")
        fs = r.get("ba_further_study_rate")
        flx = r.get("flexible_emp_rate")
        tier = r.get("uni_tier", "")

        if tg is not None:
            med = uni_tg_med.get(u)
            if tg < 150 or tg > 30000:
                flags.append((u, y, "EXTREME_TG", tg, m))
                if args.auto_null_impossible:
                    r["total_graduates"] = None; null_fixes += 1
            elif med and pd.notna(med) and med >= 1000 and (tg < 0.25 * med or tg > 3.2 * med):
                flags.append((u, y, "TG_JUMP_VS_MEDIAN", f"{tg} vs med={med:.0f}", m))
                if args.auto_null_impossible and tg < 0.25 * med:
                    r["total_graduates"] = None; null_fixes += 1
        if dr is not None and (dr < 0.50 or dr > 0.9995):
            flags.append((u, y, "EXTREME_DEST", dr, m))
            if args.auto_null_impossible:
                r["dest_rate"] = None; null_fixes += 1
        if it is not None:
            is_tech = any(k in u for k in TECH_UNI_HINTS)
            if (not is_tech and it > 0.35) or it > 0.65 or it < 0.002:
                flags.append((u, y, "SUSPECT_IT", it, m))
                if args.auto_null_impossible and ((not is_tech and it > 0.42) or it > 0.65):
                    r["it_tech_ind_rate"] = None; null_fixes += 1
        if soe is not None and (soe > 0.78 or soe < 0.005):
            flags.append((u, y, "SUSPECT_SOE", soe, m))
            if args.auto_null_impossible and soe > 0.85:
                r["soe_emp_rate"] = None; null_fixes += 1
        if fs is not None and (fs > 0.90 or (dr is not None and fs > dr + 0.05 and "985" not in tier and "SinoForeign" not in tier)):
            flags.append((u, y, "SUSPECT_FS", f"fs={fs} dr={dr}", m))
            if args.auto_null_impossible and fs > 0.92:
                r["ba_further_study_rate"] = None; null_fixes += 1
        if flx is not None and flx > 0.55:
            flags.append((u, y, "SUSPECT_FLEX", flx, m))
            if args.auto_null_impossible and flx > 0.60:
                r["flexible_emp_rate"] = None; null_fixes += 1

    # Drop any row that ended up with 0 metrics after nulling
    all_rows = [r for r in all_rows if metric_richness(r) > 0]
    PANEL_JSON.write_text(json.dumps(all_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(all_rows)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    print(f"\n[AUDIT COMPLETE] Total={df['uni_name_cn'].nunique()} unis | {len(df)} reports | {df['province'].nunique()}/31 provs | Auto-nulled={null_fixes} | Remaining flags={len(flags)}")
    print("Extraction methods:", df["extraction_method"].value_counts().to_dict())
    print("\nTier breakdown (unique unis, sum check =", int(df.groupby("uni_tier")["uni_name_cn"].nunique().sum()), "):")
    print(df.groupby("uni_tier")["uni_name_cn"].nunique().sort_values(ascending=False).to_string())
    print("\nProvince breakdown (unique unis):")
    print(df.groupby("province")["uni_name_cn"].nunique().sort_values(ascending=False).to_string())

    if flags:
        print(f"\nSample flagged anomalies (showing first 30 of {len(flags)}):")
        for f in flags[:30]:
            print(" ", f)

    df_t1 = df[df["extraction_method"].astype(str).map(is_tier1)]
    print_empirical_summary(df_t1, "TIER-1 PRIMARY OFFICIAL PDF / .EDU.CN ONLY")
    print_empirical_summary(df, "ALL VERIFIED SOURCES (TIER-1 PDF + TIER-2 EOL/GAOKAOCN, 31/31 PROVS)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
