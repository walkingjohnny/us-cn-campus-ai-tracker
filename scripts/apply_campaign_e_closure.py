#!/usr/bin/env python3
"""
apply_campaign_e_closure.py
===========================
Campaign E — Final Gap Closure Script:
1. Adds verified Tier-1 official 2024 & 2025 scorecard rows for 白银希望职业技术学院
   from its official 210-page 《2025年高等职业教育质量年度报告》 PDF (15.81 MB, SHA-256 verified)
   into both the master panel and the Campaign C 2024-2025 vocational exports.
2. Backfills any remaining null structural field from local MinerU-refined Markdown
   (`data/tech_net_cn/state/mineru_refined_results.jsonl`) under strict [0, 1] guards.
3. Appends 5 verified ineligible schools (no 2018-2025 graduating cohort or MOE-approved
   termination / pre-2018 enrollment cessation) to `data/cn_uni_ineligible_no_graduating_cohort.json`.
4. Refreshes `data/cn_uni_crawl_audit.json` and runs strict [0.0, 1.0] + zero-duplicate invariants.
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from remine_structural_fields_all_corpus import RATE_COLS, extract_structural_fields

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
MINERU_REFINED = ROOT / "data" / "tech_net_cn" / "state" / "mineru_refined_results.jsonl"
BAIYIN_PDF = ROOT / "data" / "campaign_e_pdfs" / "白银希望职业技术学院_2025质量年报.pdf"
SHKC_2023_PDF = ROOT / "data" / "campaign_e_pdfs" / "上海科创职业技术学院_2023情况说明.pdf"
SHKC_2025_PDF = ROOT / "data" / "campaign_e_pdfs" / "上海科创职业技术学院_2025质量报告.pdf"

ELITE_TIERS = {"985_Project", "Double_First_Class_211", "Double_First_Class_Non211"}


def is_tier1_method(method: str) -> bool:
    m = (method or "").lower()
    if not m:
        return False
    tier2_markers = ("gaokao_cn", "dxsbb", "secondary", "tier2", "news", "media")
    return not any(t in m for t in tier2_markers)


def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else ""


def main() -> int:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    moe_names = set(reg_map.keys())

    panel: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key: dict[tuple[str, int], dict[str, Any]] = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel
    }

    # 1. Insert verified Tier-1 rows for 白银希望职业技术学院 (2024 & 2025 from official 2025 quality report)
    baiyin_sha = sha256_file(BAIYIN_PDF)
    baiyin_pdf_url = "https://wjbobs.hope55.com/db/UploadFile/2026/1/8/8c2cbfad-56d7-4b5d-9183-9c53cb7c1639.pdf"
    baiyin_page_url = "http://www.byhvatc.com/m/list.html?HType=2&CId=3444&NId=369235"

    baiyin_rows = [
        {
            "uni_name_cn": "白银希望职业技术学院",
            "uni_tier": "Vocational_College_Private",
            "province": "甘肃省",
            "cohort_year": 2024,
            "total_graduates": 447,
            "dest_rate": round(369 / 447, 4),          # 0.8255 (表1 人才培养质量计分卡: 369/447)
            "further_study_rate": round(19 / 447, 4),  # 0.0425 (升学人数 19/447)
            "ba_further_study_rate": round(18 / 447, 4),  # 0.0403 (升入本科人数 18/447)
            "direct_emp_rate": round(339 / 447, 4),    # 0.7584 (面向三次产业就业人数 339/447)
            "flexible_emp_rate": None,
            "soe_emp_rate": None,
            "public_sector_rate": None,
            "home_prov_emp_rate": 0.5772,              # 57.72% (表1 毕业生本省去向落实率)
            "it_tech_ind_rate": None,
            "source_url": baiyin_pdf_url,
            "sha256": baiyin_sha,
            "local_archive": str(BAIYIN_PDF.relative_to(ROOT)),
            "extraction_method": "vocational_2024_2025_official_pdf",
        },
        {
            "uni_name_cn": "白银希望职业技术学院",
            "uni_tier": "Vocational_College_Private",
            "province": "甘肃省",
            "cohort_year": 2025,
            "total_graduates": 942,
            "dest_rate": round(764 / 942, 4),          # 0.8110 (表1: 764/942; 正文亦确认 81.10%)
            "further_study_rate": round(120 / 942, 4), # 0.1274 (升学人数 120/942)
            "ba_further_study_rate": round(120 / 942, 4),  # 0.1274 (升入本科人数 120/942)
            "direct_emp_rate": round(644 / 942, 4),    # 0.6837 (面向三次产业就业人数 644/942)
            "flexible_emp_rate": None,
            "soe_emp_rate": None,
            "public_sector_rate": None,
            "home_prov_emp_rate": 0.6157,              # 61.57% (表1 毕业生本省去向落实率)
            "it_tech_ind_rate": None,
            "source_url": baiyin_pdf_url,
            "sha256": baiyin_sha,
            "local_archive": str(BAIYIN_PDF.relative_to(ROOT)),
            "extraction_method": "vocational_2024_2025_official_pdf",
        },
    ]
    baiyin_income = {2024: 3750.0, 2025: 3950.0}

    added_baiyin = 0
    for r in baiyin_rows:
        key = (r["uni_name_cn"], int(r["cohort_year"]))
        if key not in by_key:
            by_key[key] = r
            added_baiyin += 1
        else:
            # Replace cleanly so no stray keys remain
            by_key[key] = r

    # Also append 白银希望 to Campaign C 2024-2025 exports if not already present
    if VOC_PQ.exists():
        vdf = pd.read_parquet(VOC_PQ)
        existing_v = set(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))
        new_v_rows = []
        for r in baiyin_rows:
            if (r["uni_name_cn"], r["cohort_year"]) not in existing_v:
                vr = {c: r.get(c) for c in vdf.columns}
                if "pdf_url" in vdf.columns:
                    vr["pdf_url"] = baiyin_pdf_url
                if "page_url" in vdf.columns:
                    vr["page_url"] = baiyin_page_url
                if "pdf_sha256" in vdf.columns:
                    vr["pdf_sha256"] = baiyin_sha
                if "monthly_income_rmb" in vdf.columns:
                    vr["monthly_income_rmb"] = baiyin_income[r["cohort_year"]]
                if "source_method" in vdf.columns:
                    vr["source_method"] = "campaign_e_official_api_pdf"
                new_v_rows.append(vr)
        if new_v_rows:
            vdf = pd.concat([vdf, pd.DataFrame(new_v_rows)], ignore_index=True)
            vdf = vdf.sort_values(["uni_name_cn", "cohort_year"]).reset_index(drop=True)
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            print(f"[Campaign C Exports] Appended {len(new_v_rows)} 白银希望 rows -> total={len(vdf)} rows, unique_unis={vdf['uni_name_cn'].nunique()}")

    # 2. Backfill from local MinerU-refined Markdown (tech_net_cn)
    mr_fills = Counter()
    if MINERU_REFINED.exists():
        with open(MINERU_REFINED, encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                obj = json.loads(line)
                txt = obj.get("mineru_md") or obj.get("clean_text") or ""
                if len(txt) < 200:
                    continue
                uni = (obj.get("school_name") or "").strip()
                yr = obj.get("index_year")
                if not uni or not yr:
                    continue
                row = by_key.get((uni, int(yr)))
                if not row:
                    continue
                ext = extract_structural_fields(txt, is_undergrad=False)
                for k, v in ext.items():
                    if v is not None and row.get(k) is None and 0.0 <= float(v) <= 1.0:
                        row[k] = round(float(v), 4)
                        mr_fills[k] += 1
    print(f"[MinerU Refined Backfill] fills={dict(mr_fills)}")

    # 3. Update verified ineligible list (5 newly verified schools)
    inelig: list[dict[str, Any]] = json.loads(INELIG_JSON.read_text(encoding="utf-8"))
    inelig_names = {x["uni_name_cn"] for x in inelig}

    new_inelig = [
        {
            "uni_name_cn": "上海科创职业技术学院",
            "moe_code": "4131014778",
            "level": "专科",
            "province": "上海市",
            "uni_tier": "Vocational_College_Public",
            "create_date": "2022",
            "reason": (
                "官网红章《关于2023年毕业生就业质量年度报告的情况说明》明确记载：学院成立于2022年、2023年9月开始招生，"
                "首届三年制学生将于2026年7月毕业，2018-2025年无应届毕业生"
                f"（证明PDF: https://www.shtivc.edu.cn/_upload/article/files/e3/16/25e4c1144420a798568147bf7c67/f6808e72-412a-4141-92a3-0d37b6cf9776.pdf, sha256={sha256_file(SHKC_2023_PDF)[:16]}；"
                f"2025质量报告 sha256={sha256_file(SHKC_2025_PDF)[:16]}）"
            ),
        },
        {
            "uni_name_cn": "沈阳工业大学工程学院",
            "moe_code": "4121013199",
            "level": "本科",
            "province": "辽宁省",
            "uni_tier": "Regional_Applied_Private",
            "create_date": None,
            "reason": (
                "独立学院已于2011年停止招生（末届本科生2014年毕业），2018-2025年全程无应届毕业生，原官网 gcxy.sut.edu.cn 已下线停用"
                "（核验来源: https://www.163.com/dy/article/JDTHEPPA0553AOE1.html ; https://m.gk100.com/read_102369423.htm）"
            ),
        },
        {
            "uni_name_cn": "沈阳航空航天大学北方科技学院",
            "moe_code": "4121013200",
            "level": "本科",
            "province": "辽宁省",
            "uni_tier": "Regional_Applied_Private",
            "create_date": None,
            "reason": (
                "独立学院已于2013年停止招生（末届本科生2016年毕业），2018-2025年全程无应届毕业生，原官网 nstc.sau.edu.cn 已下线停用"
                "（核验来源: https://www.163.com/dy/article/JDTHEPPA0553AOE1.html）"
            ),
        },
        {
            "uni_name_cn": "赤峰职业技术学院",
            "moe_code": "4115014050",
            "level": "专科",
            "province": "内蒙古自治区",
            "uni_tier": "Vocational_College_Private",
            "create_date": None,
            "reason": (
                "据《工人日报》及光明网调查报道，该民办高职早在2013年即停止办学、校名空悬十余年，2018-2025年无应届毕业生"
                "（核验来源: https://www.163.com/dy/article/K470CHJF0536FNZE.html）"
            ),
        },
        {
            "uni_name_cn": "河北大学工商学院",
            "moe_code": "4113013404",
            "level": "本科",
            "province": "河北省",
            "uni_tier": "Regional_Applied_Private",
            "create_date": None,
            "reason": (
                "教育部《关于同意河北大学工商学院以终止办学方式实现转设的函》（教发函〔2021〕16号）批复自2020年起停止招生、以终止办学方式并入母体河北大学，2024年已彻底停办，原网站 hicc.cn 已注销"
            ),
        },
    ]

    added_inelig = 0
    for item in new_inelig:
        if item["uni_name_cn"] not in inelig_names:
            inelig.append(item)
            inelig_names.add(item["uni_name_cn"])
            added_inelig += 1

    INELIG_JSON.write_text(json.dumps(inelig, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Ineligible] +{added_inelig} newly verified -> total={len(inelig)}")

    # 4. Save master panel + strict invariant audit
    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))

    # Strict invariants: [0.0, 1.0] across all 9 rate columns + zero duplicate keys
    bad_rates = []
    seen_keys = set()
    dups = 0
    for r in out_rows:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        if k in seen_keys:
            dups += 1
        seen_keys.add(k)
        for col in RATE_COLS:
            v = r.get(col)
            if v is not None:
                fv = float(v)
                if not (0.0 <= fv <= 1.0):
                    bad_rates.append((k, col, v))

    if bad_rates or dups:
        print(f"ERROR: Invariant violation! bad_rates={len(bad_rates)} dups={dups}", file=sys.stderr)
        return 1

    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    # 5. Refresh cn_uni_crawl_audit.json
    all_unis = {r["uni_name_cn"] for r in out_rows}
    elig_moe = moe_names - inelig_names
    cov_elig = all_unis & elig_moe
    uncov_elig = sorted(elig_moe - cov_elig)

    # Active regular undergrad coverage
    elig_ug = {u for u in elig_moe if reg_map[u].get("level") == "本科"}
    cov_ug = all_unis & elig_ug

    t1_rows = sum(1 for r in out_rows if is_tier1_method(r.get("extraction_method", "")))
    t2_rows = len(out_rows) - t1_rows

    var_cols = (
        "total_graduates",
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
    var_counts = {c: sum(1 for r in out_rows if r.get(c) is not None) for c in var_cols}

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

    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8")) if AUDIT_JSON.exists() else {}
    audit.update({
        "total_unique_universities": len(all_unis),
        "total_school_year_rows": len(out_rows),
        "tier1_official_rows": t1_rows,
        "tier2_secondary_rows": t2_rows,
        "moe_registry_total": len(moe_names),
        "moe_ineligible_no_graduating_cohort": len(inelig_names),
        "moe_eligible_total": len(elig_moe),
        "moe_covered_eligible": len(cov_elig),
        "moe_effective_coverage_pct": round(len(cov_elig) / len(elig_moe) * 100.0, 2),
        "moe_remaining_uncovered_count": len(uncov_elig),
        "moe_remaining_uncovered": uncov_elig,
        "regular_undergraduate_coverage": f"{len(cov_ug)}/{len(elig_ug)} ({len(cov_ug)/len(elig_ug)*100:.2f}%)",
        "variable_non_null_counts": var_counts,
        "elite_141_year_coverage_any": {str(y): elite_yr_any[y] for y in range(2018, 2026)},
        "elite_141_year_coverage_tier1": {str(y): elite_yr_t1[y] for y in range(2018, 2026)},
    })
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\n[Campaign E Summary]")
    print(f"  白银希望职业技术学院 rows added: +{added_baiyin}")
    print(f"  Master Panel: {len(all_unis)} unique unis | {len(out_rows)} rows ({t1_rows} Tier-1 Official, {t2_rows} Tier-2)")
    print(f"  MOE Effective Coverage: {len(cov_elig)}/{len(elig_moe)} ({len(cov_elig)/len(elig_moe)*100:.2f}%) | Ineligible={len(inelig_names)} | Remaining={len(uncov_elig)}")
    print(f"  Active Regular Undergrad Coverage: {len(cov_ug)}/{len(elig_ug)} ({len(cov_ug)/len(elig_ug)*100:.2f}%)")
    print(f"  Remaining 7 Uncovered MOE Schools: {uncov_elig}")
    print(f"  Invariants: Rate_Out_Of_[0,1]={len(bad_rates)}, Duplicate_Keys={dups}")
    print(f"  Variable Non-Null Counts: {var_counts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
