#!/usr/bin/env python3
"""
archive_and_audit_qcc_panel.py
==============================
Archives 100% of cached Qichacha Official MCP raw JSON payloads and individual social+campus
job postings into version-controlled Parquet/CSV deliverables, and runs a comprehensive
micro-econometric audit (Firm-FE regressions, RPO/micro-entity cleaning, ownership penetration,
and same-firm social-vs-campus pay/experience wedge).
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
QCC_JSON_DIR = DATA_DIR / "qcc_firm_cache" / "firms"
PROGRESS_JSON = DATA_DIR / "qcc_firm_cache" / "_progress.json"
MATCHED_FIRMS_PARQUET = DATA_DIR / "moe_24365_qcc_matched_firms.parquet"
FIRM_FE_PANEL_PARQUET = DATA_DIR / "moe_24365_postings_with_qcc_firm_fe.parquet"

ARCHIVE_PARQUET = DATA_DIR / "qcc_all_raw_full_archive.parquet"
SOCIAL_CSV = DATA_DIR / "qcc_social_postings_detail_all.csv"
SOCIAL_PARQUET = DATA_DIR / "qcc_social_postings_detail_all.parquet"
AUDIT_JSON = DATA_DIR / "qcc_micro_panel_audit.json"


def _json_str(obj: Any) -> str | None:
    if obj is None:
        return None
    return json.dumps(obj, ensure_ascii=False)


def build_raw_archives() -> tuple[pd.DataFrame, pd.DataFrame]:
    raw_rows: list[dict[str, Any]] = []
    job_rows: list[dict[str, Any]] = []

    for fp in sorted(QCC_JSON_DIR.glob("*.json")):
        obj = json.loads(fp.read_text(encoding="utf-8"))
        cname = obj.get("parent_corp_name")
        d = obj.get("data") or {}
        reg = d.get("工商信息") if isinstance(d.get("工商信息"), dict) else {}
        uscc = str(reg.get("统一社会信用代码") or "") or None
        raw_rows.append(
            {
                "parent_corp_name": cname,
                "priority_rank": obj.get("priority_rank"),
                "profile": obj.get("profile"),
                "crawled_at_epoch": obj.get("crawled_at_epoch"),
                "routing_json": _json_str(obj.get("routing")),
                "reg_json": _json_str(d.get("工商信息")),
                "ctrl_json": _json_str(d.get("实控人")),
                "ann_json": _json_str(d.get("年报")),
                "rec_json": _json_str(d.get("招聘信息")),
            }
        )

        rec = d.get("招聘信息")
        if isinstance(rec, dict) and isinstance(rec.get("招聘信息"), list):
            for jb in rec["招聘信息"]:
                if not isinstance(jb, dict):
                    continue
                job_rows.append(
                    {
                        "parent_corp_name": cname,
                        "qcc_uscc": uscc,
                        "发布日期": jb.get("发布日期"),
                        "招聘职位": jb.get("招聘职位"),
                        "月薪": jb.get("月薪"),
                        "学历": jb.get("学历"),
                        "经验": jb.get("经验"),
                        "办公地点": jb.get("办公地点"),
                    }
                )

    raw_df = pd.DataFrame(raw_rows).drop_duplicates(subset=["parent_corp_name"])
    raw_df = raw_df.sort_values("priority_rank", na_position="last").reset_index(drop=True)
    raw_df.to_parquet(ARCHIVE_PARQUET, index=False)

    jobs_df = pd.DataFrame(job_rows)
    if len(jobs_df) > 0:
        jobs_df.to_csv(SOCIAL_CSV, index=False, encoding="utf-8-sig")
        jobs_df.to_parquet(SOCIAL_PARQUET, index=False)

    print(
        f"[Raw Archive Synced] {len(raw_df):,} firms -> {ARCHIVE_PARQUET.name} | "
        f"{len(jobs_df):,} individual QCC job postings -> {SOCIAL_PARQUET.name}"
    )
    return raw_df, jobs_df


def run_within_firm_fe_ols(df: pd.DataFrame, y_col: str, x_col: str, firm_col: str = "parent_corp_name") -> dict[str, Any]:
    """
    Exact Within-Firm Fixed Effects (demeaned OLS) with Firm-Clustered Standard Errors
    (Arellano 1987 finite-sample adjustment: G/(G-1) * (N-1)/(N-K-G)).
    """
    sub = df[[firm_col, y_col, x_col]].dropna().copy()
    counts = sub.groupby(firm_col)[y_col].transform("count")
    sub = sub[counts >= 2].copy()
    if len(sub) < 10:
        return {"n_obs": len(sub), "n_firms": 0, "beta": None, "se_cluster": None, "t_stat": None}

    sub["y_dm"] = sub[y_col] - sub.groupby(firm_col)[y_col].transform("mean")
    sub["x_dm"] = sub[x_col] - sub.groupby(firm_col)[x_col].transform("mean")

    denom = float((sub["x_dm"] ** 2).sum())
    if denom <= 1e-12:
        return {"n_obs": len(sub), "n_firms": int(sub[firm_col].nunique()), "beta": None, "se_cluster": None, "t_stat": None}

    beta = float((sub["x_dm"] * sub["y_dm"]).sum() / denom)
    sub["u"] = sub["y_dm"] - beta * sub["x_dm"]
    sub["xu"] = sub["x_dm"] * sub["u"]

    # Firm-clustered variance
    G = int(sub[firm_col].nunique())
    N = len(sub)
    cluster_sums = sub.groupby(firm_col)["xu"].sum()
    meat = float((cluster_sums ** 2).sum())
    dof_adj = (G / max(G - 1, 1)) * ((N - 1) / max(N - G - 1, 1))
    var_b = dof_adj * meat / (denom ** 2)
    se = float(np.sqrt(max(var_b, 0.0)))
    t_stat = float(beta / se) if se > 0 else None
    return {
        "n_obs": N,
        "n_firms": G,
        "beta": round(beta, 4),
        "se_cluster": round(se, 4),
        "t_stat": round(t_stat, 2) if t_stat is not None else None,
    }


def audit_panel(raw_df: pd.DataFrame, jobs_df: pd.DataFrame) -> dict[str, Any]:
    firms = pd.read_parquet(MATCHED_FIRMS_PARQUET)
    posts = pd.read_parquet(FIRM_FE_PANEL_PARQUET)
    done_set = set(json.loads(PROGRESS_JSON.read_text(encoding="utf-8"))) if PROGRESS_JSON.exists() else set()

    queried = firms[firms["parent_corp_name"].isin(done_set)].copy()
    matched = queried[queried["qcc_matched"] == 1].copy()

    tier_cov = {}
    for tname, grp in firms.groupby("priority_tier", sort=False):
        q_n = int(grp["parent_corp_name"].isin(done_set).sum())
        m_n = int((grp["qcc_matched"] == 1).sum())
        tier_cov[tname] = {
            "total_firms": int(len(grp)),
            "queried_firms": q_n,
            "matched_firms": m_n,
            "completion_pct": round(q_n / max(len(grp), 1) * 100, 2),
        }

    # Direct vs RPO vs micro-entity cleaning audit
    rpo_df = matched[matched["qcc_is_hr_rpo_intermediary"] == 1]
    direct_df = matched[matched["qcc_is_hr_rpo_intermediary"] != 1]
    micro_df = direct_df[direct_df["qcc_insured_headcount"].notna() & (direct_df["qcc_insured_headcount"] <= 5)]

    # Posting-level Firm-FE analysis (direct matched employers)
    posts_m = posts[(posts["qcc_matched"] == 1) & (posts["qcc_is_hr_rpo_intermediary"] != 1)].copy()
    posts_m["ln_headcount"] = np.log1p(posts_m["headcount"].clip(lower=0))
    posts_m["ln_pay"] = np.log(posts_m["mid_month_pay_k"].where(posts_m["mid_month_pay_k"] > 0))

    fe_hc_all = run_within_firm_fe_ols(posts_m, "ln_headcount", "cat_eloundou_beta")
    fe_pay_all = run_within_firm_fe_ols(posts_m, "ln_pay", "cat_eloundou_beta")

    # Clean non-micro Firm-FE robustness check (insured > 5 or unknown)
    posts_clean = posts_m[posts_m["qcc_insured_headcount"].isna() | (posts_m["qcc_insured_headcount"] > 5)].copy()
    fe_hc_clean = run_within_firm_fe_ols(posts_clean, "ln_headcount", "cat_eloundou_beta")
    fe_pay_clean = run_within_firm_fe_ols(posts_clean, "ln_pay", "cat_eloundou_beta")

    # Social vs Campus wedge across matched direct employers with QCC recruitment info
    soc_firms = direct_df[direct_df["qcc_public_postings_n"] > 0]
    pay_ratio_col = "campus_vs_social_pay_ratio" if "campus_vs_social_pay_ratio" in direct_df.columns else " campus_vs_social_pay_ratio"
    valid_ratio = soc_firms[pay_ratio_col].dropna()
    valid_ratio = valid_ratio[(valid_ratio > 0.1) & (valid_ratio < 3.0)]

    latest_dt = str(jobs_df["发布日期"].dropna().max()) if len(jobs_df) and "发布日期" in jobs_df.columns else None

    summary = {
        "total_corporate_roster": int(len(firms)),
        "queried_firms_in_roster": int(len(queried)),
        "cached_raw_files": int(len(raw_df)),
        "matched_firms": int(len(matched)),
        "match_rate_pct": round(len(matched) / max(len(queried), 1) * 100, 2),
        "matched_campus_postings": int(matched["campus_postings"].sum()),
        "matched_campus_postings_pct": round(matched["campus_postings"].sum() / firms["campus_postings"].sum() * 100, 2),
        "matched_campus_headcount": int(matched["campus_headcount"].sum()),
        "matched_campus_headcount_pct": round(matched["campus_headcount"].sum() / firms["campus_headcount"].sum() * 100, 2),
        "total_insured_headcount": int(matched["qcc_insured_headcount"].dropna().sum()),
        "qcc_individual_social_postings": int(len(jobs_df)),
        "qcc_latest_posting_date": latest_dt,
        "tier_coverage": tier_cov,
        "ownership_distribution": matched["qcc_true_ownership"].value_counts(dropna=False).to_dict(),
        "cleaning_audit": {
            "rpo_firms": int(len(rpo_df)),
            "rpo_postings": int(rpo_df["campus_postings"].sum()),
            "rpo_headcount": int(rpo_df["campus_headcount"].sum()),
            "micro_le5_firms": int(len(micro_df)),
            "micro_le5_postings": int(micro_df["campus_postings"].sum()),
            "micro_le5_headcount": int(micro_df["campus_headcount"].sum()),
        },
        "social_vs_campus_wedge": {
            "firms_with_qcc_postings": int(len(soc_firms)),
            "mean_exp_required_share": round(float(soc_firms["qcc_exp_required_share"].mean()), 4) if len(soc_firms) else None,
            "mean_senior_3yr_plus_share": round(float(soc_firms["qcc_senior_3yr_plus_share"].mean()), 4) if len(soc_firms) else None,
            "median_campus_to_social_pay_ratio": round(float(valid_ratio.median()), 4) if len(valid_ratio) else None,
            "implied_social_wage_premium_x": round(float(1.0 / valid_ratio.median()), 2) if len(valid_ratio) and valid_ratio.median() > 0 else None,
        },
        "within_firm_fe_direct_all": {
            "ln_headcount_on_eloundou_beta": fe_hc_all,
            "ln_pay_on_eloundou_beta": fe_pay_all,
        },
        "within_firm_fe_direct_excl_micro": {
            "ln_headcount_on_eloundou_beta": fe_hc_clean,
            "ln_pay_on_eloundou_beta": fe_pay_clean,
        },
    }

    AUDIT_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return summary


def main() -> int:
    raw_df, jobs_df = build_raw_archives()
    audit_panel(raw_df, jobs_df)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
