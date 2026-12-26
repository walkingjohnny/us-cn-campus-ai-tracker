#!/usr/bin/env python3
"""
build_qcc_dashboard_payload.py
==============================
Computes the audited Micro-Firm Fixed-Effects (Firm-FE) and Same-Firm Social-vs-Campus
dashboard payload (`data/qcc_micro_panel_dashboard.json`) from the 100% Tier 1+2 closed-loop
MOE 24365 x Qichacha Official MCP micro-datasets, and merges it into `data/tracker-data.json`.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
MATCHED_FIRMS_PARQUET = DATA_DIR / "moe_24365_qcc_matched_firms.parquet"
FIRM_FE_PANEL_PARQUET = DATA_DIR / "moe_24365_postings_with_qcc_firm_fe.parquet"
SOCIAL_PARQUET = DATA_DIR / "qcc_social_postings_detail_all.parquet"
AUDIT_JSON = DATA_DIR / "qcc_micro_panel_audit.json"
OUT_PAYLOAD_JSON = DATA_DIR / "qcc_micro_panel_dashboard.json"
TRACKER_JSON = DATA_DIR / "tracker-data.json"


def run_within_firm_fe(df: pd.DataFrame, y_col: str, x_col: str = "cat_eloundou_beta", firm_col: str = "parent_corp_name") -> dict[str, Any]:
    sub = df[[firm_col, y_col, x_col]].dropna().copy()
    cnt = sub.groupby(firm_col)[y_col].transform("count")
    sub = sub[cnt >= 2].copy()
    if len(sub) < 10:
        return {"n_obs": int(len(sub)), "n_firms": 0, "beta": None, "se": None, "t": None, "ci_lo": None, "ci_hi": None}

    sub["y_dm"] = sub[y_col] - sub.groupby(firm_col)[y_col].transform("mean")
    sub["x_dm"] = sub[x_col] - sub.groupby(firm_col)[x_col].transform("mean")
    denom = float((sub["x_dm"] ** 2).sum())
    if denom <= 1e-12:
        return {"n_obs": int(len(sub)), "n_firms": int(sub[firm_col].nunique()), "beta": None, "se": None, "t": None, "ci_lo": None, "ci_hi": None}

    beta = float((sub["x_dm"] * sub["y_dm"]).sum() / denom)
    sub["u"] = sub["y_dm"] - beta * sub["x_dm"]
    sub["xu"] = sub["x_dm"] * sub["u"]
    G = int(sub[firm_col].nunique())
    N = len(sub)
    meat = float((sub.groupby(firm_col)["xu"].sum() ** 2).sum())
    dof_adj = (G / max(G - 1, 1)) * ((N - 1) / max(N - G - 1, 1))
    se = float(np.sqrt(max(dof_adj * meat / (denom ** 2), 0.0)))
    t_val = float(beta / se) if se > 0 else None
    return {
        "n_obs": N,
        "n_firms": G,
        "beta": round(beta, 4),
        "se": round(se, 4),
        "t": round(t_val, 2) if t_val is not None else None,
        "ci_lo": round(beta - 1.96 * se, 4),
        "ci_hi": round(beta + 1.96 * se, 4),
    }


def main() -> int:
    firms = pd.read_parquet(MATCHED_FIRMS_PARQUET)
    posts = pd.read_parquet(FIRM_FE_PANEL_PARQUET)
    jobs = pd.read_parquet(SOCIAL_PARQUET)
    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8"))

    matched = firms[firms["qcc_matched"] == 1].copy()
    direct = matched[matched["qcc_is_hr_rpo_intermediary"] != 1].copy()
    clean_direct = direct[direct["qcc_insured_headcount"].isna() | (direct["qcc_insured_headcount"] > 5)].copy()

    # Prepare posting-level Firm-FE dataset (direct matched employers)
    posts_m = posts[(posts["qcc_matched"] == 1) & (posts["qcc_is_hr_rpo_intermediary"] != 1)].copy()
    posts_m["ln_headcount"] = np.log1p(posts_m["headcount"].clip(lower=0))
    posts_m["ln_pay"] = np.log(posts_m["mid_month_pay_k"].where(posts_m["mid_month_pay_k"] > 0))
    posts_clean = posts_m[posts_m["qcc_insured_headcount"].isna() | (posts_m["qcc_insured_headcount"] > 5)].copy()

    # Specification Ladder for Firm-FE Coefficient Plot
    spec_defs = [
        ("全直招多岗位样本", "All Direct Multi-Posting", posts_m),
        ("剔除参保≤5人微企", "Excl. Micro (Insured ≤5)", posts_clean),
        ("大型企业 (参保≥500)", "Large Firms (Insured ≥500)", posts_clean[posts_clean["qcc_insured_headcount"] >= 500]),
        ("中小型企业 (6–499人)", "SME Firms (Insured 6–499)", posts_clean[(posts_clean["qcc_insured_headcount"] > 5) & (posts_clean["qcc_insured_headcount"] < 500)]),
        ("央企 / 地方国企", "State-Owned (Central+Local)", posts_clean[posts_clean["qcc_true_ownership"].isin(["CENTRAL_SOE", "LOCAL_SOE"])]),
        ("民营 / 上市 / 外资", "Private / Listed / Foreign", posts_clean[posts_clean["qcc_true_ownership"].isin(["PRIVATE", "LISTED_CORP", "FOREIGN_JV"])]),
    ]
    fe_specs = []
    for label_cn, label_en, sub_df in spec_defs:
        hc_r = run_within_firm_fe(sub_df, "ln_headcount")
        pay_r = run_within_firm_fe(sub_df, "ln_pay")
        fe_specs.append(
            {
                "label_cn": label_cn,
                "label_en": label_en,
                "hc": hc_r,
                "pay": pay_r,
            }
        )

    # Same-Firm Social vs Campus by Penetrated Ownership (Clean Direct Employers)
    own_order = [
        ("CENTRAL_SOE", "中央国有企业"),
        ("LOCAL_SOE", "地方国有企业"),
        ("LISTED_CORP", "民营/混合上市"),
        ("PRIVATE", "非上市民企"),
        ("FOREIGN_JV", "外资/合资企业"),
    ]
    pay_ratio_col = "campus_vs_social_pay_ratio" if "campus_vs_social_pay_ratio" in clean_direct.columns else " campus_vs_social_pay_ratio"
    by_ownership = []
    for code, name_cn in own_order:
        sub = clean_direct[clean_direct["qcc_true_ownership"] == code]
        soc = sub[sub["qcc_public_postings_n"] > 0]
        ratios = soc[pay_ratio_col].dropna()
        ratios = ratios[(ratios > 0.1) & (ratios < 3.0)]
        med_ratio = float(ratios.median()) if len(ratios) else None
        by_ownership.append(
            {
                "code": code,
                "name_cn": name_cn,
                "firms": int(len(sub)),
                "campus_postings": int(sub["campus_postings"].sum()),
                "campus_headcount": int(sub["campus_headcount"].sum()),
                "firms_with_social": int(len(soc)),
                "social_postings": int(soc["qcc_public_postings_n"].sum()),
                "median_campus_pay_k": round(float(sub["median_campus_pay_k"].dropna().median()), 2) if sub["median_campus_pay_k"].notna().any() else None,
                "median_social_pay_k": round(float(soc["qcc_mean_monthly_pay_k"].dropna().median()), 2) if soc["qcc_mean_monthly_pay_k"].notna().any() else None,
                "social_wage_premium_x": round(1.0 / med_ratio, 2) if med_ratio and med_ratio > 0 else None,
                "social_exp_req_share": round(float(soc["qcc_exp_required_share"].dropna().mean()), 4) if soc["qcc_exp_required_share"].notna().any() else None,
                "social_senior_3p_share": round(float(soc["qcc_senior_3yr_plus_share"].dropna().mean()), 4) if soc["qcc_senior_3yr_plus_share"].notna().any() else None,
                "masters_plus_share": round(float(sub["masters_plus_postings"].sum() / max(sub["campus_postings"].sum(), 1)), 4),
            }
        )

    # AI-Exposure Quartiles across Clean Direct Employers
    q_df = clean_direct[clean_direct["mean_eloundou_beta"].notna()].copy()
    q_df["ai_q"] = pd.qcut(q_df["mean_eloundou_beta"].rank(method="first"), 4, labels=["Q1_低AI暴露", "Q2_中低AI", "Q3_中高AI", "Q4_高AI暴露"])
    by_ai_quartile = []
    for qlab in ["Q1_低AI暴露", "Q2_中低AI", "Q3_中高AI", "Q4_高AI暴露"]:
        sub = q_df[q_df["ai_q"] == qlab]
        soc = sub[sub["qcc_public_postings_n"] > 0]
        ratios = soc[pay_ratio_col].dropna()
        ratios = ratios[(ratios > 0.1) & (ratios < 3.0)]
        med_ratio = float(ratios.median()) if len(ratios) else None
        by_ai_quartile.append(
            {
                "quartile": qlab,
                "firms": int(len(sub)),
                "mean_beta": round(float(sub["mean_eloundou_beta"].mean()), 3),
                "median_campus_hc": int(round(float(sub["campus_headcount"].median()))),
                "masters_plus_share": round(float(sub["masters_plus_postings"].sum() / max(sub["campus_postings"].sum(), 1)), 4),
                "median_campus_pay_k": round(float(sub["median_campus_pay_k"].dropna().median()), 2) if sub["median_campus_pay_k"].notna().any() else None,
                "median_social_pay_k": round(float(soc["qcc_mean_monthly_pay_k"].dropna().median()), 2) if soc["qcc_mean_monthly_pay_k"].notna().any() else None,
                "social_wage_premium_x": round(1.0 / med_ratio, 2) if med_ratio and med_ratio > 0 else None,
                "social_exp_req_share": round(float(soc["qcc_exp_required_share"].dropna().mean()), 4) if soc["qcc_exp_required_share"].notna().any() else None,
                "social_senior_3p_share": round(float(soc["qcc_senior_3yr_plus_share"].dropna().mean()), 4) if soc["qcc_senior_3yr_plus_share"].notna().any() else None,
            }
        )

    # Top Cleaned RPO & Micro Phantom Examples (for audit transparency)
    rpo_top = (
        matched[matched["qcc_is_hr_rpo_intermediary"] == 1]
        .sort_values("campus_headcount", ascending=False)
        .head(6)
    )
    micro_top = (
        direct[direct["qcc_insured_headcount"].notna() & (direct["qcc_insured_headcount"] <= 5)]
        .sort_values("campus_headcount", ascending=False)
        .head(6)
    )
    cleaning_examples = []
    for _, r in rpo_top.iterrows():
        cleaning_examples.append(
            {
                "type": "HR/RPO中介",
                "name": str(r["parent_corp_name"]),
                "gb_sector": str(r.get("qcc_gb_major_industry") or r.get("qcc_gb_sector") or "—"),
                "insured": int(r["qcc_insured_headcount"]) if pd.notna(r["qcc_insured_headcount"]) else None,
                "campus_postings": int(r["campus_postings"]),
                "campus_headcount": int(r["campus_headcount"]),
            }
        )
    for _, r in micro_top.iterrows():
        cleaning_examples.append(
            {
                "type": "参保≤5人微企",
                "name": str(r["parent_corp_name"]),
                "gb_sector": str(r.get("qcc_gb_major_industry") or r.get("qcc_gb_sector") or "—"),
                "insured": int(r["qcc_insured_headcount"]) if pd.notna(r["qcc_insured_headcount"]) else None,
                "campus_postings": int(r["campus_postings"]),
                "campus_headcount": int(r["campus_headcount"]),
            }
        )

    # Scatter data: Same-Firm Campus Pay vs Social Pay (clean direct employers with both valid)
    sc = clean_direct[
        clean_direct["mean_campus_pay_k"].notna()
        & clean_direct["qcc_mean_monthly_pay_k"].notna()
        & (clean_direct["mean_campus_pay_k"] >= 2)
        & (clean_direct["mean_campus_pay_k"] <= 40)
        & (clean_direct["qcc_mean_monthly_pay_k"] >= 2)
        & (clean_direct["qcc_mean_monthly_pay_k"] <= 60)
        & (clean_direct["qcc_public_postings_n"] >= 3)
    ].sort_values("campus_headcount", ascending=False).head(320)

    pay_scatter = []
    for _, r in sc.iterrows():
        pay_scatter.append(
            [
                str(r["parent_corp_name"]),
                str(r.get("qcc_true_ownership") or "PRIVATE"),
                round(float(r["mean_campus_pay_k"]), 2),
                round(float(r["qcc_mean_monthly_pay_k"]), 2),
                int(r["campus_postings"]),
                int(r["qcc_public_postings_n"]),
                round(float(r["qcc_exp_required_share"]), 3) if pd.notna(r["qcc_exp_required_share"]) else None,
                int(r["qcc_insured_headcount"]) if pd.notna(r["qcc_insured_headcount"]) else None,
            ]
        )

    # Compact table of ALL 1,180 matched enterprises for interactive filtering & CSV export
    # Tuple schema: [name, tier_short, own, clean_flag, gb_major, prov, est_yr, insured, c_posts, c_hc, beta, c_pay, s_posts, s_exp, s_pay, uscc]
    firms_rows = []
    for _, r in matched.sort_values(["priority_rank"]).iterrows():
        if int(r["qcc_is_hr_rpo_intermediary"]) == 1:
            cflag = "RPO"
        elif pd.notna(r["qcc_insured_headcount"]) and float(r["qcc_insured_headcount"]) <= 5:
            cflag = "MICRO"
        else:
            cflag = "CLEAN"
        t_short = "T1" if "Tier1" in str(r["priority_tier"]) else "T2"
        firms_rows.append(
            [
                str(r["parent_corp_name"]),
                t_short,
                str(r.get("qcc_true_ownership") or "PRIVATE"),
                cflag,
                str(r.get("qcc_gb_major_industry") or r.get("qcc_gb_sector") or "—"),
                str(r.get("qcc_province") or r.get("hq_province_24365") or "—"),
                int(r["qcc_est_year"]) if pd.notna(r["qcc_est_year"]) else None,
                int(r["qcc_insured_headcount"]) if pd.notna(r["qcc_insured_headcount"]) else None,
                int(r["campus_postings"]),
                int(r["campus_headcount"]),
                round(float(r["mean_eloundou_beta"]), 3) if pd.notna(r["mean_eloundou_beta"]) else None,
                round(float(r["mean_campus_pay_k"]), 2) if pd.notna(r["mean_campus_pay_k"]) else None,
                int(r["qcc_public_postings_n"]) if pd.notna(r["qcc_public_postings_n"]) else 0,
                round(float(r["qcc_exp_required_share"]), 3) if pd.notna(r["qcc_exp_required_share"]) else None,
                round(float(r["qcc_mean_monthly_pay_k"]), 2) if pd.notna(r["qcc_mean_monthly_pay_k"]) else None,
                str(r.get("qcc_uscc") or ""),
            ]
        )

    payload = {
        "summary": {
            "total_corporate_roster": audit["total_corporate_roster"],
            "queried_core_firms": audit["queried_firms_in_roster"],
            "matched_firms": audit["matched_firms"],
            "match_rate_pct": audit["match_rate_pct"],
            "tier1_completion_pct": audit["tier_coverage"]["Tier1_GenAI_and_Top200"]["completion_pct"],
            "tier2_completion_pct": audit["tier_coverage"]["Tier2_Top1000_Core"]["completion_pct"],
            "matched_campus_postings": audit["matched_campus_postings"],
            "matched_campus_postings_pct": audit["matched_campus_postings_pct"],
            "matched_campus_headcount": audit["matched_campus_headcount"],
            "matched_campus_headcount_pct": audit["matched_campus_headcount_pct"],
            "total_insured_headcount": audit["total_insured_headcount"],
            "qcc_social_postings_total": int(len(jobs)),
            "qcc_latest_posting_date": audit["qcc_latest_posting_date"],
            "firms_with_social": audit["social_vs_campus_wedge"]["firms_with_qcc_postings"],
            "social_exp_required_share": audit["social_vs_campus_wedge"]["mean_exp_required_share"],
            "social_senior_3p_share": audit["social_vs_campus_wedge"]["mean_senior_3yr_plus_share"],
            "social_wage_premium_x": audit["social_vs_campus_wedge"]["implied_social_wage_premium_x"],
            "cleaning": audit["cleaning_audit"],
        },
        "fe_specs": fe_specs,
        "by_ownership": by_ownership,
        "by_ai_quartile": by_ai_quartile,
        "cleaning_examples": cleaning_examples,
        "pay_scatter": pay_scatter,
        "firms_rows": firms_rows,
    }

    OUT_PAYLOAD_JSON.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(
        f"[QCC Dashboard Payload Built] {OUT_PAYLOAD_JSON.name} ({OUT_PAYLOAD_JSON.stat().st_size/1024:.1f} KB) | "
        f"{len(firms_rows)} firms | {len(pay_scatter)} scatter pts | {len(fe_specs)} Firm-FE specs"
    )
    print("\nWithin-Firm FE Specification Ladder:")
    for sp in fe_specs:
        print(
            f"  {sp['label_cn']:16s} | HC beta={sp['hc']['beta']:+.4f} (SE={sp['hc']['se']:.4f}, t={sp['hc']['t']:+.2f}, N={sp['hc']['n_obs']}/{sp['hc']['n_firms']}f) "
            f"| Pay beta={sp['pay']['beta']:+.4f} (SE={sp['pay']['se']:.4f}, t={sp['pay']['t']:+.2f})"
        )
    print("\nSame-Firm Social vs Campus by Ownership:")
    for o in by_ownership:
        print(
            f"  {o['name_cn']:10s} | n={o['firms']:3d} | campus_pay={o['median_campus_pay_k']}k vs social_pay={o['median_social_pay_k']}k "
            f"({o['social_wage_premium_x']}x) | exp_req={o['social_exp_req_share']*100:.1f}% | 3yr+={o['social_senior_3p_share']*100:.1f}%"
        )

    # Merge into tracker-data.json
    if TRACKER_JSON.exists():
        td = json.loads(TRACKER_JSON.read_text(encoding="utf-8"))
        td["qcc_micro_firm"] = payload
        TRACKER_JSON.write_text(json.dumps(td, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        print(f"\n[Merged into tracker-data.json] New size: {TRACKER_JSON.stat().st_size/1024:.1f} KB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
