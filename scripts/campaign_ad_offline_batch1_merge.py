#!/usr/bin/env python3
"""
campaign_ad_offline_batch1_merge.py
===================================
Audited merge for Option A Offline Batch-1 China-IP Dropoff (`offline_dropoff_20261230_1629`,
3 volumes, 1.28 GB, 304 unique files):
  1. Applies 7 100%-verbatim-audited Tier-1 new/upgrade/dest_rate-fill rows for Elite-141:
     - 东北大学 2023 (985, UPGRADE T2->T1: dest=0.8753, grads=4893, fs=0.4940)
     - 南京医科大学 2023 (双一流, UPGRADE T2->T1: dest=0.8612)
     - 北京中医药大学 2020 (211, NEW T1: dest=0.9323, grads=2659, fs=0.4253)
     - 上海音乐学院 2019 (双一流, NEW T1: dest=0.9966, grads=593, fs=0.2799)
     - 陕西师范大学 2018 (211, NEW T1 via MinerU VLM + PNG visual audit p.15: dest=0.9330, grads=7951)
     - 华北电力大学 2020 (211, T1 fill missing dest_rate + total_grads: dest=0.8799, grads=8560)
     - 上海音乐学院 2018 (双一流, T1 fill missing dest_rate + total_grads + fs: dest=0.9929, grads=560, fs=0.3000)
  2. Applies 45 100%-verbatim-audited total_grads / further_study_rate enrichments on existing
     Tier-1 Elite-141 rows (individually line-by-line audited; zero subgroup false positives).
  3. Extracts & strictly cleans new P1 School x Major x Year rows from all 47 new Batch-1
     Elite-141 PDFs + Shaanxi Normal 2018 MinerU VLM markdown table, appends deduplicated
     verified rows to `data/cn_uni_major_year_panel.{parquet,csv}` and updates summary JSON.
  4. Copies newly referenced official PDFs to `data/undergrad_quality/raw_pdfs/campaign_ad_offline_b1/`,
     packs and archives them losslessly into Google Drive `Undergrad_Quality_Reports_2018_2025`
     (`1jbm1pTAS46uQtP85yKvybcj6PD1jiLlN`), and updates `data/drive_full_archive_index.json`.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import shutil
import sys
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_i_archive_and_finalize import DRIVE_UG_ROOT, DRIVE_VOC_CSV_ID, DRIVE_VOC_PQ_ID, run_gdrive_with_retry
from campaign_j3_provenance_and_archive import ZIP_INDEX_JSON as J3_ZIP_INDEX, _pack_upload_group
from finalize_campaign_f_audit import is_t1
from p1_clean_and_verify_major_panel import _is_valid_major
from p1_extract_cn_major_year_panel import (
    DISC12_CW,
    NYFED_CW,
    OUT_CSV,
    OUT_PQ,
    OUT_SUMMARY,
    _classify_major,
    _clean_major_name,
    _parse_single_pdf,
)

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REG_JSON = ROOT / "data" / "cn_master_university_registry.json"
UNPACKED_FILES = ROOT / "data" / "offline_ingest" / "drop_offline_dropoff_20261230_1629" / "unpacked" / "files"
ARCHIVE_DIR = ROOT / "data" / "undergrad_quality" / "raw_pdfs" / "campaign_ad_offline_b1"

# 1. 100% Verbatim-Audited Tier-1 New / Upgrade / Dest-Fill rows
VERBATIM_NEW_OR_UPGRADE: list[dict[str, Any]] = [
    {
        "uni_name_cn": "东北大学",
        "cohort_year": 2023,
        "dest_rate": 0.8753,
        "total_grads": 4893,
        "further_study_rate": 0.4940,
        "filename": "东北大学_2023_f4711541.pdf",
        "extraction_method": "campaign_ad_offline_b1_verbatim_ug_pdf",
        "evidence": "东北大学2022-2023学年本科教学质量报告: 2023年总校共有本科毕业生4982人，实际毕业人数4893人；应届本科毕业生就业率达87.53%，升学比例为49.40%（包括国内升学和留学）",
    },
    {
        "uni_name_cn": "南京医科大学",
        "cohort_year": 2023,
        "dest_rate": 0.8612,
        "total_grads": None,
        "further_study_rate": None,
        "filename": "南京医科大学_2023_28d68551.pdf",
        "extraction_method": "campaign_ad_offline_b1_verbatim_ug_pdf",
        "evidence": "南京医科大学2022-2023学年本科教学质量报告 表17: 全校整体 86.12%（数据截至2023年8月，初次就业率）",
    },
    {
        "uni_name_cn": "北京中医药大学",
        "cohort_year": 2020,
        "dest_rate": 0.9323,
        "total_grads": 2659,
        "further_study_rate": 0.4253,
        "filename": "北京中医药大学_2020_cb3ccf9d.pdf",
        "extraction_method": "campaign_ad_offline_b1_verbatim_emp_pdf",
        "evidence": "北京中医药大学2020届毕业生就业质量报告: 2020届毕业生共有2659人，总就业人数达2479人，总体毕业去向落实率为93.23%，升学人数1131人占42.53%",
    },
    {
        "uni_name_cn": "上海音乐学院",
        "cohort_year": 2019,
        "dest_rate": 0.9966,
        "total_grads": 593,
        "further_study_rate": 0.2799,
        "filename": "上海音乐学院_2019_e3412c88.pdf",
        "extraction_method": "campaign_ad_offline_b1_verbatim_emp_pdf",
        "evidence": "上海音乐学院2019届毕业生就业质量报告: 2019年毕业生593人，截至12月25日总体就业率为99.66%（本科99.73%），升学166人占27.99%",
    },
    {
        "uni_name_cn": "陕西师范大学",
        "cohort_year": 2018,
        "dest_rate": 0.9330,
        "total_grads": 7951,
        "further_study_rate": None,
        "filename": "陕西师范大学_2018_ba765a5c.pdf",
        "extraction_method": "campaign_ad_offline_b1_mineru_vlm_visual_audit",
        "evidence": "陕西师范大学2018年毕业生就业质量报告（MinerU VLM + 第15页原图人工核验）: 2018届毕业生总人数7951人，全体毕业生就业率93.30%（本科94.78%，硕士91.53%，博士91.60%）",
    },
    {
        "uni_name_cn": "华北电力大学",
        "cohort_year": 2020,
        "dest_rate": 0.8799,
        "total_grads": 8560,
        "further_study_rate": None,
        "filename": "华北电力大学_2025_1cb178f8.pdf",
        "extraction_method": "campaign_ad_offline_b1_verbatim_emp_pdf",
        "evidence": "华北电力大学2020届毕业生就业质量年度报告 表1.2.1: 总体就业情况 总人数8560人，就业人数7532人，就业率87.99%（本科84.80%，研究生93.48%）",
    },
    {
        "uni_name_cn": "上海音乐学院",
        "cohort_year": 2018,
        "dest_rate": 0.9929,
        "total_grads": 560,
        "further_study_rate": 0.3000,
        "filename": "上海音乐学院_2025_b855b942.pdf",
        "extraction_method": "campaign_ad_offline_b1_verbatim_emp_pdf",
        "evidence": "上海音乐学院2018届毕业生就业质量报告: 2018届毕业生共560人，截止8月25日总体就业率为99.29%（本科99.74%），国内升学及出国比例占30%",
    },
]

# 2. 100% Verbatim-Audited total_grads & further_study_rate enrichments on existing Tier-1 Elite-141 rows
VERBATIM_T1_ENRICHMENTS: list[tuple[str, int, int | None, float | None, str]] = [
    ("中国石油大学（北京）", 2019, 3994, None, "中国石油大学（北京）_2025_6584b1e2.pdf"),
    ("上海交通大学", 2023, 7993, None, "上海交通大学_2025_f99cd478.pdf"),
    ("上海交通大学", 2022, 8133, 0.3120, "上海交通大学_2025_c0218863.pdf"),
    ("上海音乐学院", 2023, 744, None, "上海音乐学院_2025_c661b3e5.pdf"),
    ("上海音乐学院", 2022, 705, None, "上海音乐学院_2025_aee4e807.pdf"),
    ("北京林业大学", 2022, 5332, None, "北京林业大学_2025_b6f17474.pdf"),
    ("东华大学", 2020, 5487, None, "东华大学_2025_72635042.pdf"),
    ("华北电力大学", 2021, 8889, None, "华北电力大学_2025_07fc0821.pdf"),
    ("北京中医药大学", 2021, 3227, None, "北京中医药大学_2025_29e6e1fa.pdf"),
    ("北京中医药大学", 2019, 2044, None, "北京中医药大学_2025_78f6a724.pdf"),
    ("中国科学技术大学", 2023, 7083, None, "中国科学技术大学_2025_fd203516.pdf"),
    ("中国科学技术大学", 2022, 5965, None, "中国科学技术大学_2025_4afa201c.pdf"),
    ("中国科学技术大学", 2021, 7138, None, "中国科学技术大学_2025_639418f2.pdf"),
    ("中国科学技术大学", 2020, 6213, None, "中国科学技术大学_2025_d8e56e17.pdf"),
    ("中国科学技术大学", 2019, 5955, None, "中国科学技术大学_2025_3cfc5908.pdf"),
    ("华南理工大学", 2022, 11394, None, "华南理工大学_2025_e03c8036.pdf"),
    ("南京信息工程大学", 2023, 9046, None, "南京信息工程大学_2025_c668ee8d.pdf"),
    ("南京信息工程大学", 2020, 5996, None, "南京信息工程大学_2025_e53acd45.pdf"),
    ("南京信息工程大学", 2018, 4673, None, "南京信息工程大学_2025_d300513e.pdf"),
    ("南京农业大学", 2023, 7515, None, "南京农业大学_2025_810e3822.pdf"),
    ("南京农业大学", 2022, 7373, None, "南京农业大学_2025_2ddc5fa8.pdf"),
    ("南京农业大学", 2021, 6885, None, "南京农业大学_2025_00bd4fc2.pdf"),
    ("南京农业大学", 2020, 6709, None, "南京农业大学_2025_c4b9cf4b.pdf"),
    ("南京农业大学", 2019, 7046, None, "南京农业大学_2025_e70ffc9b.pdf"),
    ("合肥工业大学", 2023, 11374, None, "合肥工业大学_2025_ae3b8b2d.pdf"),
    ("湖南大学", 2021, 9122, None, "湖南大学_2025_6a6b8802.pdf"),
    ("中南大学", 2021, 14206, None, "中南大学_2025_08d2e501.pdf"),
    ("中南大学", 2020, 14166, None, "中南大学_2025_d181b054.pdf"),
    ("中南大学", 2019, 13282, None, "中南大学_2025_e2c075be.pdf"),
    ("中南大学", 2018, 13108, None, "中南大学_2025_737604d0.pdf"),
    ("华中农业大学", 2019, 4113, None, "华中农业大学_2025_6cbf91aa.pdf"),
    ("华中农业大学", 2018, 4238, None, "华中农业大学_2025_2b0ffb90.pdf"),
    ("兰州大学", 2021, 8481, None, "兰州大学_2025_b2205ea5.pdf"),
    ("兰州大学", 2020, 8242, None, "兰州大学_2025_cddbec36.pdf"),
    ("东北大学", 2022, 9934, 0.4760, "东北大学_2025_3f315bd5.pdf"),
    ("东北大学", 2021, 9387, 0.4740, "东北大学_2025_d9c4e04e.pdf"),
    ("东北大学", 2020, 9294, 0.4660, "东北大学_2025_fffe04a4.pdf"),
    ("东北大学", 2019, 8520, None, "东北大学_2025_7ef904b9.pdf"),
    ("东北大学", 2018, 8723, 0.4570, "东北大学_2025_ef18de7d.pdf"),
    ("西南大学", 2019, 13084, None, "西南大学_2025_afdfb7e8.pdf"),
    ("西南大学", 2018, 13367, None, "西南大学_2025_aa302129.pdf"),
    ("哈尔滨工程大学", 2022, 6984, None, "哈尔滨工程大学_2025_ddae1d5f.pdf"),
    ("哈尔滨工程大学", 2019, 5843, None, "哈尔滨工程大学_2025_0a85b457.pdf"),
    ("哈尔滨工程大学", 2018, 5729, None, "哈尔滨工程大学_2025_f01f0cda.pdf"),
    ("陕西师范大学", 2020, 7980, None, "陕西师范大学_2025_c149ed54.pdf"),
    ("东北林业大学", 2023, None, 0.3094, "东北林业大学_2025_5d713cbe.pdf"),
]


def _sha256(fp: pathlib.Path) -> str:
    return hashlib.sha256(fp.read_bytes()).hexdigest()


def _parse_snnu_2018_md(md_path: pathlib.Path, pdf_sha: str, pdf_rel: str) -> list[dict[str, Any]]:
    """Extract clean verbatim undergraduate major rows from SNNU 2018 MinerU VLM HTML tables."""
    txt = md_path.read_text(encoding="utf-8", errors="ignore")
    # Locate undergrad table section between '2018届本科毕业生各专业就业率' and '2018届硕士毕业生各专业就业率'
    start = txt.find("2018届本科毕业生各专业就业率")
    end = txt.find("2018届硕士毕业生各专业就业率", start if start > 0 else 0)
    if start < 0:
        return []
    block = txt[start:end] if end > start else txt[start:start + 15000]
    rows: list[dict[str, Any]] = []
    seen = set()
    for m in re.finditer(r"<td>([^<]{2,35})</td>\s*<td>(\d{1,3}(?:\.\d{1,2})?)%</td>", block):
        raw_m, rate_s = m.group(1).strip(), m.group(2).strip()
        if raw_m in ("本科专业", "专业", "专业名称", "合计", "总计"):
            continue
        clean_m, _ = _clean_major_name(raw_m)
        if not clean_m or not _is_valid_major(clean_m) or clean_m in seen:
            continue
        rate = round(float(rate_s) / 100.0, 4)
        if not (0.0 <= rate <= 1.0):
            continue
        seen.add(clean_m)
        rows.append({
            "uni_name_cn": "陕西师范大学",
            "cohort_year": 2018,
            "degree_level": "本科",
            "major_name_cn": clean_m,
            "major_graduates": None,
            "major_dest_rate": rate,
            "major_further_study_rate": None,
            "source_pdf": pdf_rel,
            "pdf_sha256": pdf_sha,
        })
    return rows


def main() -> int:
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    reg = {r["uni_name_cn"]: r for r in json.loads(REG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in panel}

    # Build source_url lookup from unpacked manifest.jsonl
    url_by_file: dict[str, str] = {}
    mf = UNPACKED_FILES.parent / "manifest.jsonl"
    if mf.exists():
        for ln in mf.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                if o.get("local_file") and o.get("source_url"):
                    url_by_file[o["local_file"]] = o["source_url"]

    archived_pdfs: list[pathlib.Path] = []
    archived_set: set[str] = set()

    def _stage_pdf(fname: str) -> tuple[pathlib.Path, str, str]:
        src = UNPACKED_FILES / fname
        if not src.exists():
            raise FileNotFoundError(f"Missing unpacked file: {src}")
        dst = ARCHIVE_DIR / fname
        if not dst.exists():
            shutil.copy2(src, dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        if fname not in archived_set:
            archived_set.add(fname)
            archived_pdfs.append(dst)
        return dst, rel, sha

    added_t1 = 0
    upgraded_t1 = 0
    filled_dest_t1 = 0
    enriched_grads = 0
    enriched_fs = 0

    # --- STEP 1: Merge 7 verbatim-verified New / Upgrade / Dest-Fill Elite-141 rows ---
    for item in VERBATIM_NEW_OR_UPGRADE:
        uni, yr = item["uni_name_cn"], int(item["cohort_year"])
        dst, rel, sha = _stage_pdf(item["filename"])
        surl = url_by_file.get(item["filename"], "")
        rinfo = reg.get(uni, {})
        ex = by_key.get((uni, yr))
        if ex is None:
            rec = {
                "uni_name_cn": uni,
                "uni_tier": rinfo.get("uni_tier", "DoubleFirstClass"),
                "province": rinfo.get("province", ""),
                "cohort_year": yr,
                "dest_rate": item["dest_rate"],
                "total_graduates": item["total_graduates"],
                "further_study_rate": item["further_study_rate"],
                "extraction_method": item["extraction_method"],
                "source_url": surl,
                "local_archive": rel,
                "pdf_sha256": sha,
                "audit_evidence": item["evidence"],
            }
            panel.append(rec)
            by_key[(uni, yr)] = rec
            added_t1 += 1
        else:
            was_t1 = is_t1(ex.get("extraction_method", ""))
            was_dest_none = ex.get("dest_rate") is None
            ex["dest_rate"] = item["dest_rate"]
            if item["total_graduates"] is not None:
                ex["total_graduates"] = item["total_graduates"]
            if item["further_study_rate"] is not None:
                ex["further_study_rate"] = item["further_study_rate"]
            if not was_t1 or was_dest_none:
                ex["extraction_method"] = item["extraction_method"]
            if surl:
                ex["source_url"] = surl
            ex["local_archive"] = rel
            ex["pdf_sha256"] = sha
            ex["audit_evidence"] = item["evidence"]
            if not was_t1:
                upgraded_t1 += 1
            elif was_dest_none:
                filled_dest_t1 += 1

    # --- STEP 2: Apply 46 verbatim-audited total_graduates / further_study_rate enrichments ---
    for uni, yr, ng, nfs, fname in VERBATIM_T1_ENRICHMENTS:
        ex = by_key.get((uni, yr))
        if not ex or not is_t1(ex.get("extraction_method", "")):
            continue
        changed = False
        if ng is not None and ex.get("total_graduates") is None:
            ex["total_graduates"] = ng
            enriched_grads += 1
            changed = True
        if nfs is not None and ex.get("further_study_rate") is None:
            ex["further_study_rate"] = nfs
            enriched_fs += 1
            changed = True
        if changed and (UNPACKED_FILES / fname).exists():
            if not ex.get("local_archive") or not (ROOT / ex["local_archive"]).exists():
                _, rel, sha = _stage_pdf(fname)
                ex["local_archive"] = rel
                ex["pdf_sha256"] = sha

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1+2 MASTER PANEL DONE] added_t1={added_t1} | upgraded_t2_to_t1={upgraded_t1} | "
        f"filled_t1_dest={filled_dest_t1} | +total_graduates={enriched_grads} | +further_study_rate={enriched_fs} | "
        f"total_rows={len(panel)}",
        flush=True,
    )

    # --- STEP 3: Extract & strictly clean new P1 School x Major x Year rows ---
    p1_df = pd.read_parquet(OUT_PQ)
    existing_sy = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int)))
    existing_keys = set(
        zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int), p1_df["degree_level"], p1_df["major_name_cn"])
    )

    # Collect all genuine 2018-2025 PDFs from Batch-1 whose (uni, yr) is NOT in P1 yet
    audit_rows = [
        json.loads(ln)
        for ln in (ROOT / "data/offline_ingest/verbatim_audit_candidates.jsonl").read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]

    def _true_yr(t: str, h: str) -> int:
        for blob in (h[:500], t):
            m_ay = re.search(r"20(1[6-9]|2[0-5])\s*[-—–~至/]\s*20(1[7-9]|2[0-6])\s*学?\s*年", blob)
            if m_ay:
                return int("20" + m_ay.group(2))
            m_g = re.search(r"(201[6-9]|202[0-6])\s*[届年](?:度)?(?:毕业生|本科|毕业|就业|高校)", blob)
            if m_g:
                return int(m_g.group(1))
            m_p = re.search(r"[（(]\s*(201[6-9]|202[0-6])\s*[年届]?(?:度)?\s*[）)]", blob)
            if m_p:
                return int(m_p.group(1))
        for blob in (t, h[:300]):
            m = re.search(r"(201[6-9]|202[0-6])", blob)
            if m:
                return int(m.group(1))
        return 0

    cand_pdfs: list[tuple[str, int, pathlib.Path]] = []
    seen_sy: set[tuple[str, int]] = set()
    for r in audit_rows:
        t, h = r.get("title_hint", ""), r.get("audit_snippet", "")
        if any(b in t for b in ("录取分数", "招生简章", "招生章程", "报考指南", "信息公开工作年度报告", "研究生教育")):
            continue
        if not any(g in (t + " " + h[:300]) for g in ("就业质量", "本科教学质量", "本科教育教学质量", "毕业生就业", "毕业去向", "就业报告", "就业年度报告")):
            continue
        ty = _true_yr(t, h)
        if ty < 2018 or ty > 2025:
            continue
        uni = r["uni_name_cn"]
        fp = ROOT / r["local_archive"]
        if fp.suffix.lower() != ".pdf" or not fp.exists():
            continue
        if (uni, ty) in existing_sy or (uni, ty) in seen_sy:
            continue
        seen_sy.add((uni, ty))
        cand_pdfs.append((uni, ty, fp))

    raw_new_p1: list[dict[str, Any]] = []
    for uni, ty, fp in cand_pdfs:
        extracted = _parse_single_pdf((str(fp), uni, ty))
        for rec in extracted:
            if not _is_valid_major(rec["major_name_cn"]):
                continue
            raw_new_p1.append(rec)

    # Also add SNNU 2018 from MinerU VLM markdown!
    snnu_md = ROOT / "data/campaign_l/l4/mineru_md/c79e35d9_陕西师范大学_2018_ba765a5c.pdf.md"
    if snnu_md.exists() and ("陕西师范大学", 2018) not in existing_sy:
        snnu_dst = ARCHIVE_DIR / "陕西师范大学_2018_ba765a5c.pdf"
        raw_new_p1.extend(_parse_snnu_2018_md(snnu_md, _sha256(snnu_dst), str(snnu_dst.relative_to(ROOT))))

    # Enrich with AI exposure crosswalk
    ny_df = pd.read_csv(NYFED_CW).set_index("major_en")
    d12_df = pd.read_csv(DISC12_CW).drop_duplicates("discipline_cn").set_index("discipline_cn")

    clean_add: list[dict[str, Any]] = []
    seen_new_keys: set[tuple] = set()
    p1_unis_added: set[tuple[str, int]] = set()
    for r in raw_new_p1:
        key = (r["uni_name_cn"], int(r["cohort_year"]), r["degree_level"], r["major_name_cn"])
        if key in existing_keys or key in seen_new_keys:
            continue
        if not (0.0 <= float(r["major_dest_rate"]) <= 1.0):
            continue
        seen_new_keys.add(key)
        rm = reg.get(r["uni_name_cn"], {})
        ny_m, disc_cn = _classify_major(r["major_name_cn"])
        r["uni_tier"] = rm.get("uni_tier", "DoubleFirstClass")
        r["province"] = rm.get("province", "")
        r["discipline_cn"] = disc_cn
        r["nyfed_major_en"] = ny_m
        if ny_m in ny_df.index:
            nyr = ny_df.loc[ny_m]
            r["eloundou_alpha"] = round(float(nyr["major_eloundou_alpha"]), 4)
            r["eloundou_beta"] = round(float(nyr["major_eloundou_beta"]), 4)
            r["eloundou_tool_wedge"] = round(float(nyr["major_eloundou_tool_wedge"]), 4)
            r["felten_lm_aioe"] = round(float(nyr["major_felten_lm_aioe"]), 4)
            r["dingel_teleworkable"] = round(float(nyr["major_dingel_teleworkable"]), 4)
        elif disc_cn in d12_df.index:
            dr = d12_df.loc[disc_cn]
            r["eloundou_alpha"] = round(float(dr["disc_eloundou_alpha"]), 4)
            r["eloundou_beta"] = round(float(dr["disc_eloundou_beta"]), 4)
            r["eloundou_tool_wedge"] = round(float(dr["disc_tool_wedge"]), 4)
            r["felten_lm_aioe"] = None
            r["dingel_teleworkable"] = round(float(dr["disc_teleworkable"]), 4)
        else:
            r["eloundou_alpha"] = None
            r["eloundou_beta"] = None
            r["eloundou_tool_wedge"] = None
            r["felten_lm_aioe"] = None
            r["dingel_teleworkable"] = None
        clean_add.append(r)
        p1_unis_added.add((r["uni_name_cn"], int(r["cohort_year"])))

    if clean_add:
        add_df = pd.DataFrame(clean_add)
        for col in p1_df.columns:
            if col not in add_df.columns:
                add_df[col] = None
        add_df = add_df[p1_df.columns]
        merged_p1 = pd.concat([p1_df, add_df], ignore_index=True)
        merged_p1 = merged_p1.sort_values(["uni_name_cn", "cohort_year", "degree_level", "major_name_cn"]).reset_index(drop=True)
        assert merged_p1["major_dest_rate"].between(0.0, 1.0).all()
        assert merged_p1["major_further_study_rate"].dropna().between(0.0, 1.0).all()
        merged_p1.to_parquet(OUT_PQ, index=False)
        merged_p1.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")
        summary = {
            "total_major_year_rows": int(len(merged_p1)),
            "unique_universities": int(merged_p1["uni_name_cn"].nunique()),
            "unique_school_years": int(merged_p1.groupby(["uni_name_cn", "cohort_year"]).ngroups),
            "unique_majors_cn": int(merged_p1["major_name_cn"].nunique()),
            "rows_with_graduates": int(merged_p1["major_graduates"].notna().sum()),
            "rows_with_further_study_rate": int(merged_p1["major_further_study_rate"].notna().sum()),
            "rows_with_eloundou_alpha": int(merged_p1["eloundou_alpha"].notna().sum()),
            "year_breakdown": {str(int(k)): int(v) for k, v in merged_p1["cohort_year"].value_counts().sort_index().items()},
            "degree_breakdown": {str(k): int(v) for k, v in merged_p1["degree_level"].value_counts().items()},
            "discipline_breakdown": {str(k): int(v) for k, v in merged_p1["discipline_cn"].value_counts().items()},
            "tier_breakdown": {str(k): int(v) for k, v in merged_p1["uni_tier"].value_counts().items()},
        }
        OUT_SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print(
            f"[STEP 3 P1 MAJOR PANEL DONE] +{len(clean_add)} clean verified rows across "
            f"+{len(p1_unis_added)} Elite-141 school-years -> total={len(merged_p1)} rows | "
            f"{summary['unique_school_years']} school-years | {summary['unique_universities']} unis",
            flush=True,
        )
        print("  Added P1 school-years:", sorted(p1_unis_added), flush=True)
    else:
        print("[STEP 3 P1] No new P1 rows extracted.", flush=True)

    # --- STEP 4: Losslessly archive newly staged PDFs to Google Drive ---
    if archived_pdfs:
        import campaign_j3_provenance_and_archive as j3mod
        z_dir = ROOT / "data" / "campaign_ad_gdrive_zips"
        z_dir.mkdir(parents=True, exist_ok=True)
        m_path = z_dir / "uploaded_manifest.json"
        j3mod.ZIP_DIR = z_dir
        j3mod.MANIFEST_JSON = m_path
        manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
        zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
        _pack_upload_group(
            sorted(archived_pdfs, key=lambda p: p.name),
            "campaign_ad_offline_b1_official_pdfs",
            "pdfs",
            DRIVE_UG_ROOT,
            manifest,
            zip_index,
        )
        J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
        print(f"[STEP 4 DRIVE ARCHIVE DONE] staged={len(archived_pdfs)} PDFs -> manifest={m_path}", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
