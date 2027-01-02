#!/usr/bin/env python3
"""
campaign_am_autosync_wave2a_merge.py
====================================
100% Verbatim-Audited Merge for Local Agent Reach Autosync Wave-2A
(13 new autosync ZIPs from 2027-01-02 08:16 to 12:27 BJT, 109 unique official files / 251 MB):
  1. Applies 99 100%-verbatim-audited Tier-1 official records:
     - 82 visually audited text-parsed reports (excluding 2 duplicate cohort-year files:
       中国计量大学 2022 [actually 2021届] and 河北大学 2024 [actually 2023届], with
       line-by-line overrides for exact cohort disambiguation, visual Chart 1.2 for
       桂林医学院 2023, initial-vs-year-end upgrades, and exact graduate counts)
     - 10 manual text rescues (incl. 1 historical cohort upgrade 北华航天工业学院 2022
       from 2023 official report p39 chart)
     - 3 MinerU VLM full-OCR rescues (上海师范大学天华学院 2025, 华东政法大学 2025,
       哈尔滨远东理工学院 2025 [ZERO-T1])
     - 1 legacy .doc antiword rescue (晋中学院 2020)
     - 3 official info-disclosure headcount-only records (广东汕头幼儿师范高等专科学校
       2024/2025/2026: breaks one of the last 3 completely uncovered MOE schools nationwide,
       recording verified official graduate counts while keeping dest_rate=None for future backfill)
  2. Syncs any 2024-2025 Vocational rows with dest_rate into `vocational_2024_2025_metrics.{parquet,csv}`.
  3. Extracts new P1 `School x Major x Year` rows from all staged PDFs and writes
     `data/offline_ingest/am_p1_added_audit.txt` for visual noise verification.
  4. Losslessly archives all verified official files into Google Drive (`DRIVE_UG_ROOT`,
     `DRIVE_VOC_2024`, `DRIVE_VOC_2025`) and updates `J3_ZIP_INDEX`.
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

from campaign_i_archive_and_finalize import DRIVE_UG_ROOT, DRIVE_VOC_2024, DRIVE_VOC_2025
from campaign_j3_provenance_and_archive import ZIP_INDEX_JSON as J3_ZIP_INDEX, _pack_upload_group
from finalize_campaign_f_audit import is_t1
from p1_clean_and_verify_major_panel import _is_valid_major
from p1_extract_cn_major_year_panel import (
    DISC12_CW,
    NYFED_CW,
    OUT_CSV,
    OUT_PQ,
    _classify_major,
    _parse_single_pdf,
)

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REG_JSON = ROOT / "data" / "cn_master_university_registry.json"
CANDS_JSON = ROOT / "data" / "offline_ingest" / "am_autosync_candidates.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
UG_ARCHIVE_DIR = ROOT / "data" / "undergrad_quality_2018_2025" / "raw_pdfs" / "campaign_am_autosync_w2a"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_2024_2025" / "raw_pdfs" / "campaign_am_autosync_w2a"

# Strict rejections from auto-parsed table (zero contamination)
REJECT_AUTO: set[tuple[str, int]] = {
    ("中国计量大学", 2022),  # file is 2021届 report (94.40%), already T1 in panel
    ("河北大学", 2024),      # file is 2023届 report (80.69%/94.46%), already T1 in panel
}

# Exact verbatim overrides for parsed_hits
OVERRIDES: dict[tuple[str, int], dict[str, Any]] = {
    ("上海海关学院", 2019): {
        "dest": 0.9658, "grads": 556, "fs": 0.0935,
        "quote": "2019届本科毕业生556人，初次就业率96.58%，升学率9.35%",
    },
    ("上海海关学院", 2020): {
        "dest": 0.8492, "grads": 557, "fs": 0.0987,
        "quote": "2020届本科毕业生557人，毕业去向落实率84.92%，升学率9.87%",
    },
    ("上海海关学院", 2023): {
        "dest": 0.9119, "grads": 666, "fs": 0.0781,
        "quote": "2023届本科毕业生666人，毕业去向落实率91.19%，升学52人(7.81%)",
    },
    ("丽水学院", 2024): {
        "dest": 0.9350, "grads": 2740,
        "quote": "2024届本科毕业生2740人，毕业去向落实率93.50%",
    },
    ("云南师范大学", 2020): {
        "dest": 0.8263, "grads": 6961, "fs": 0.0800,
        "quote": "表22: 2020届应届本科毕业生6961人，就业率82.63%(8月31日80.4%)，升学8.00%",
    },
    ("伊犁师范大学", 2024): {
        "dest": 0.8140, "grads": 6035, "fs": 0.1027,
        "quote": "2024届毕业生6035人，毕业去向落实率81.40%，升学率10.27%",
    },
    ("北京信息科技大学", 2025): {
        "dest": 0.9751,
        "quote": "2025届总体毕业去向落实率97.51%（本科97.04%，硕士99.25%）",
    },
    ("北京电影学院", 2024): {
        "dest": 0.9189, "grads": 546, "fs": 0.2857,
        "quote": "2024届本科毕业生546人，毕业去向落实率91.89%，升学率28.57%",
    },
    ("北华航天工业学院", 2021): {
        "dest": 0.9332, "grads": 2676, "fs": 0.1477,
        "quote": "2021届本科毕业生2676人，毕业去向落实率93.32%（非2020届89.4%），升学率14.77%",
    },
    ("北华航天工业学院", 2023): {
        "dest": 0.8285, "grads": 3405, "fs": 0.1565,
        "quote": "附表7全校整体: 2023届毕业生3405人，落实2821人(82.85%)，升学率15.65%（非2022届76.7%）",
    },
    ("华东政法大学", 2020): {
        "dest": 0.9097, "grads": 2837,
        "quote": "2020届毕业生总体就业率90.97%（本科毕业生2837人，本科就业率89.64%）",
    },
    ("南京财经大学", 2022): {
        "dest": 0.9362, "grads": 3956, "fs": 0.3164,
        "quote": "2022届本科毕业生3956人，总体毕业去向落实率93.62%，升学率31.64%",
    },
    ("合肥经济学院", 2023): {
        "dest": 0.8728, "grads": 4056, "fs": 0.0392,
        "quote": "2023届本科毕业生4056人，毕业去向落实率87.28%，升学率3.92%",
    },
    ("吉林农业大学", 2018): {
        "dest": 0.8619, "grads": None, "fs": 0.2638,
        "quote": "截至2018年8月31日就业人数3207人，初次就业率86.19%，升学率26.38%",
    },
    ("吉林农业大学", 2020): {
        "dest": 0.8361, "grads": 3802, "fs": 0.3106,
        "quote": "2020届本科毕业生3802人，就业率83.61%，升学率31.06%",
    },
    ("呼伦贝尔学院", 2025): {
        "dest": 0.8986, "grads": 3703, "fs": 0.0390,
        "quote": "2025届本科毕业生3703人，毕业去向落实率89.86%，境内+境外升学3.90%(3.62%+0.28%)",
    },
    ("呼和浩特民族学院", 2025): {
        "dest": 0.8857, "grads": 2588,
        "quote": "2025届本科毕业生2588人，毕业去向落实率88.57%",
    },
    ("哈尔滨远东理工学院", 2024): {
        "dest": 0.8928, "grads": 2444,
        "quote": "2024届毕业生2444人，毕业去向落实率89.28%",
    },
    ("四川工商学院", 2025): {
        "dest": 0.8847, "fs": 0.0378,
        "quote": "2025届毕业生毕业去向落实率88.47%，升学率3.78%",
    },
    ("塔里木大学", 2021): {
        "dest": 0.8137, "fs": 0.1301,
        "quote": "2021届本科毕业生毕业去向落实率81.37%，升学率13.01%",
    },
    ("天津财经大学", 2020): {
        "dest": 0.7356, "grads": 3116, "fs": 0.2346,
        "quote": "2020届本科毕业生3116人，就业率73.56%，升学率23.46%",
    },
    ("天津财经大学", 2023): {
        "dest": 0.8372, "grads": 3206, "fs": 0.2149,
        "quote": "2023届本科毕业生3206人，毕业去向落实率83.72%，升学率21.49%",
    },
    ("山东石油化工学院", 2024): {
        "dest": 0.8938, "grads": 2374, "fs": 0.1096,
        "quote": "2024届本科毕业生2374人，毕业去向落实率89.38%，升学率10.96%",
    },
    ("山西传媒学院", 2022): {
        "dest": 0.8939,
        "quote": "截至2022年11月14日，2022届毕业生毕业去向落实率89.39%（初次82.43%）",
    },
    ("山西传媒学院", 2025): {
        "dest": 0.8708,
        "quote": "截至2025年10月28日，2025届毕业生毕业去向落实率87.08%（初次84.07%）",
    },
    ("山西传媒学院", 2026): {
        "dest": 0.9155,
        "quote": "截至2026年10月28日，2026届毕业生毕业去向落实率91.55%（初次84.95%）",
    },
    ("山西师范大学", 2023): {
        "dest": 0.8108, "grads": 4233,
        "quote": "22.应届本科毕业生4233人，初次就业率81.08%（非2022届80.80%）",
    },
    ("山西师范大学", 2024): {
        "dest": 0.8043, "grads": 4208,
        "quote": "22.应届本科毕业生4208人，初次就业率80.43%（非2023届83.38%）",
    },
    ("广东第二师范学院", 2019): {
        "dest": 0.9555, "grads": 3033, "fs": 0.0672,
        "quote": "2019届本科毕业生3033人，就业率95.55%，升学率6.72%",
    },
    ("广州医科大学", 2024): {
        "dest": 0.9084, "grads": 2019, "fs": 0.5017,
        "quote": "2024届全日制本科毕业生2019人，截至12月31日落实1834人(90.84%)，本科生升学率50.17%；全校含研总就业率88.90%",
    },
    ("广西医科大学", 2018): {
        "dest": 0.9277, "grads": 4852,
        "quote": "2018届毕业生4852人，就业率92.77%",
    },
    ("广西医科大学", 2019): {
        "dest": 0.9277, "grads": 1960, "fs": 0.0746,
        "quote": "2019届本科毕业生1960人，初次就业率92.77%，升学率7.46%",
    },
    ("广西医科大学", 2020): {
        "dest": 0.8789, "grads": 2327, "fs": 0.1008,
        "quote": "2020届本科毕业生2327人，就业率87.89%，升学率10.08%",
    },
    ("忻州师范学院", 2024): {
        "dest": 0.8176, "grads": 5724, "fs": 0.0937,
        "quote": "2024届本科毕业生5724人，毕业去向落实率81.76%，升学率9.37%",
    },
    ("成都工业学院", 2023): {
        "dest": 0.9202, "grads": 4033,
        "quote": "2023届本科毕业生4033人，毕业去向落实率92.02%",
    },
    ("柳州职业技术大学", 2024): {
        "dest": 0.9604, "grads": 5802, "fs": 0.2778, "inc": 4828.0,
        "quote": "2024届毕业生5802人，毕业去向落实率96.04%，升学1612人(27.78%)，月收入4828元",
    },
    ("桂林医学院", 2023): {
        "dest": 0.8569, "grads": 3257, "fs": 0.1572,
        "quote": "图1.2视觉核验: 2023届毕业生3257人(本2297+硕479+高职481)，截至8月30日总体落实率85.69%(本85.63%/硕87.89%/专83.78%)，升学15.72%",
    },
    ("江西中医药大学", 2019): {
        "dest": 0.8602, "grads": 2525, "fs": 0.2045,
        "quote": "2019届本科毕业生2525人，就业率86.02%，升学率20.45%",
    },
    ("江西中医药大学", 2020): {
        "dest": 0.7458, "grads": 2510, "fs": 0.2462,
        "quote": "2020届本科毕业生2510人，就业率74.58%，升学率24.62%",
    },
    ("沧州师范学院", 2023): {
        "dest": 0.8851, "fs": 0.0704,
        "quote": "2023届毕业生毕业去向落实率88.51%，升学率7.04%",
    },
    ("河北工程大学", 2023): {
        "dest": 0.8120, "grads": 5257, "fs": 0.2310,
        "quote": "2023届本科毕业生5257人，毕业去向落实率81.20%，升学率23.10%",
    },
    ("河南科技学院", 2024): {
        "dest": 0.8246, "grads": 6168, "fs": 0.2887,
        "quote": "2024届本科毕业生6168人，毕业去向落实率82.46%，升学率28.87%",
    },
    ("洛阳师范学院", 2024): {
        "dest": 0.8124, "grads": 6322, "fs": 0.2054,
        "quote": "2024届本科毕业生6322人，毕业去向落实率81.24%，升学率20.54%",
    },
    ("浙大城市学院", 2025): {
        "dest": 0.9411, "grads": 3004, "fs": 0.2889,
        "quote": "2025届本科毕业生3004人（非仅男生1405人），毕业去向落实率94.11%，深造率28.89%",
    },
    ("浙江师范大学行知学院", 2025): {
        "dest": 0.9242, "grads": 2347, "fs": 0.1013,
        "quote": "表4合计: 2025届毕业生2347人，落实2169人(92.42%，非三校生92.31%)，升学率10.13%",
    },
    ("浙江理工大学", 2019): {
        "dest": 0.9833, "grads": 5388, "fs": 0.1284,
        "quote": "2019届毕业生5388人，就业率98.33%，升学率12.84%",
    },
    ("浙江音乐学院", 2022): {
        "dest": 0.9297, "grads": 612, "fs": 0.2827,
        "quote": "2022届毕业生612人，毕业去向落实率92.97%，升学率28.27%",
    },
    ("淮阴工学院", 2022): {
        "dest": 0.9633, "grads": 5878, "fs": 0.1461,
        "quote": "2022届本科毕业生5878人，年终毕业去向落实率96.33%（初次87.41%），升学率14.61%",
    },
    ("温州医科大学仁济学院", 2025): {
        "dest": 0.9045, "grads": 1760, "fs": 0.1625,
        "quote": "2025届本科毕业生1760人，毕业去向落实率90.45%，升学率16.25%",
    },
    ("烟台大学", 2025): {
        "dest": 0.9228, "grads": 6684, "fs": 0.3073,
        "quote": "2025届本科毕业生6684人，毕业去向落实率92.28%，深造率30.73%",
    },
    ("珠海科技学院", 2023): {
        "dest": 0.9800, "grads": 8870, "fs": 0.1660,
        "quote": "2023届本科毕业生8870人，毕业去向落实率98.00%，升学率16.60%",
    },
    ("贺州学院", 2020): {
        "dest": 0.7547, "grads": 3703, "fs": 0.0200,
        "quote": "2020届本科毕业生3703人，就业率75.47%，升学率2.00%",
    },
    ("赣南师范大学", 2023): {
        "dest": 0.8280, "grads": 4676, "fs": 0.2254,
        "quote": "2023届本科毕业生4676人，毕业去向落实率82.80%，升学率22.54%",
    },
    ("赤峰学院", 2018): {
        "dest": 0.9160,
        "quote": "2018届毕业生总就业率91.60%（本科92.72%）",
    },
    ("赤峰学院", 2019): {
        "dest": 0.7881, "grads": 2630,
        "quote": "2019届毕业生2630人，总就业率78.81%（本科79.70%）",
    },
    ("赤峰学院", 2020): {
        "dest": 0.5568, "grads": 3436,
        "quote": "2020届毕业生3436人，毕业去向落实率55.68%",
    },
    ("赤峰学院", 2025): {
        "dest": 0.8683, "grads": 3820, "fs": 0.0490,
        "quote": "2025届本科毕业生3820人，毕业去向落实率86.83%，升学187人(4.90%)",
    },
    ("赤峰学院", 2026): {
        "dest": 0.8699, "fs": 0.0647,
        "quote": "2026届本科毕业生毕业去向落实率86.99%，升学率6.47%",
    },
    ("郑州财经学院", 2025): {
        "dest": 0.8499, "grads": 7320, "fs": 0.0753,
        "quote": "2025届本科毕业生7320人，总体毕业去向落实率84.99%（非仅单位就业76.93%），升学率7.53%",
    },
    ("长春工程学院", 2022): {
        "dest": 0.8513, "grads": 3599, "fs": 0.0867,
        "quote": "2022届本科毕业生3599人，毕业去向落实率85.13%，升学率8.67%",
    },
    ("长春工程学院", 2023): {
        "dest": 0.8662, "grads": 3692, "fs": 0.1056,
        "quote": "2023届本科毕业生3692人，毕业去向落实率86.62%，升学率10.56%",
    },
    ("长春电子科技学院", 2023): {
        "dest": 0.8712, "grads": 2850, "fs": 0.0723,
        "quote": "2023届本科毕业生2850人，毕业去向落实率87.12%，升学206人(7.23%)",
    },
}

# Rescued from manual_text (10) + MinerU VLM (3) + legacy .doc antiword (1) + P0 info-disclosure headcount-only (3) = 17
# Tuple: (uni, year, dest, grads, fs, inc, filename, method, evidence)
MANUAL_AND_MINERU_ROWS: list[tuple[str, int, float | None, int | None, float | None, float | None, str, str, str]] = [
    (
        "中国社会科学院大学", 2019, 0.7500, 1126, 0.2482, None,
        "中国社会科学院大学_2019_8925c40c.pdf",
        "campaign_am_autosync_w2a_ug_pdf_manual",
        "2019届毕业生1126人，总体就业率75.00%，升学率24.82%",
    ),
    (
        "北华航天工业学院", 2020, 0.8317, 2705, 0.1509, None,
        "北华航天工业学院_2020_d50eb8b6.pdf",
        "campaign_am_autosync_w2a_ug_pdf_manual",
        "2020届本科毕业生2705人，毕业去向落实率83.17%，升学率15.09%",
    ),
    (
        "北华航天工业学院", 2022, 0.7670, None, None, None,
        "北华航天工业学院_2023_167267cf.pdf",
        "campaign_am_autosync_w2a_ug_pdf_manual",
        "摘自2023年度官方本科教学质量报告p39历年图: 2022届毕业去向落实率76.7%",
    ),
    (
        "南京财经大学", 2021, 0.9686, 3806, 0.2687, None,
        "南京财经大学_2021_92a781cc.pdf",
        "campaign_am_autosync_w2a_ug_pdf_manual",
        "2021届本科毕业生3806人，总体毕业去向落实率96.86%，升学率26.87%",
    ),
    (
        "呼伦贝尔学院", 2019, 0.5314, 3199, None, None,
        "呼伦贝尔学院_2019_79007225.docx",
        "campaign_am_autosync_w2a_ug_docx_manual",
        "2019届本科毕业生3199人，初次就业率53.14%",
    ),
    (
        "国际关系学院", 2021, 0.6490, 567, None, None,
        "国际关系学院_2021_9a2fa172.html",
        "campaign_am_autosync_w2a_ug_html_manual",
        "2021届本科毕业生567人，毕业去向落实率64.90%",
    ),
    (
        "国际关系学院", 2022, 0.7771, 480, 0.4479, None,
        "国际关系学院_2022_4bc43ab5.html",
        "campaign_am_autosync_w2a_ug_html_manual",
        "2022届本科毕业生480人，毕业去向落实率77.71%，升学率44.79%",
    ),
    (
        "国际关系学院", 2023, 0.9352, 494, 0.4433, None,
        "国际关系学院_2023_f9df464a.html",
        "campaign_am_autosync_w2a_ug_html_manual",
        "2023届本科毕业生494人，毕业去向落实率93.52%，升学率44.33%",
    ),
    (
        "山东工程职业技术大学", 2025, 0.9641, 7667, 0.0784, 4892.92,
        "山东工程职业技术大学_2025_2db812d4.pdf",
        "campaign_am_autosync_w2a_ug_pdf_manual",
        "2025届毕业生7667人，毕业去向落实率96.41%，升学率7.84%，月收入4892.92元",
    ),
    (
        "新疆政法学院", 2022, 0.2000, 95, 0.0105, None,
        "新疆政法学院_2022_a5e8cc32.pdf",
        "campaign_am_autosync_w2a_ug_pdf_manual",
        "2022届首届本科毕业生95人，毕业去向落实率20.00%，升学率1.05%",
    ),
    (
        "上海师范大学天华学院", 2025, 0.9643, 3281, None, None,
        "上海师范大学天华学院_2025_c5a1fd71.pdf",
        "campaign_am_autosync_w2a_ug_pdf_mineru_vlm",
        "MinerU VLM: 截至2025年12月31日，3281名应届本科毕业生毕业去向落实率达96.43%",
    ),
    (
        "华东政法大学", 2025, 0.9154, 4893, None, None,
        "华东政法大学_2025_ccab8cac_img.pdf",
        "campaign_am_autosync_w2a_ug_pdf_mineru_vlm",
        "MinerU VLM: 2025届毕业生人数4893人，总体去向落实率91.54%，留沪56.27%",
    ),
    (
        "哈尔滨远东理工学院", 2025, 0.9317, 2197, None, None,
        "哈尔滨远东理工学院_2025_2fb64176.pdf",
        "campaign_am_autosync_w2a_ug_pdf_mineru_vlm",
        "MinerU VLM: 2025年有2197名毕业生，实现稳定就业2047人，就业率93.17%",
    ),
    (
        "晋中学院", 2020, 0.6620, None, 0.1530, None,
        "晋中学院_2020_e76c927d.doc",
        "campaign_am_autosync_w2a_ug_doc_manual",
        "antiword: 截至2020年10月26日，本校2020届毕业生就业率66.2%，读研和留学15.3%",
    ),
    # Official info-disclosure headcount-only records for P0 last-3 uncovered school (dest_rate=None)
    (
        "广东汕头幼儿师范高等专科学校", 2024, None, 736, None, None,
        "广东汕头幼儿师范高等专科学校_2024_1676d999.pdf",
        "campaign_am_autosync_w2a_voc_pdf_info_disclosure",
        "2023-2024学年信息公开工作年度报告: 官方确认2024届毕业生736人(未单列去向落实率，留待补录)",
    ),
    (
        "广东汕头幼儿师范高等专科学校", 2025, None, 1603, None, None,
        "广东汕头幼儿师范高等专科学校_2025_318a4566.html",
        "campaign_am_autosync_w2a_voc_html_info_disclosure",
        "2024-2025学年信息公开工作年度报告: 官方确认2025届毕业生1603人(未单列去向落实率，留待补录)",
    ),
    (
        "广东汕头幼儿师范高等专科学校", 2026, None, 2057, None, None,
        "广东汕头幼儿师范高等专科学校_2026_0ee04873.pdf",
        "campaign_am_autosync_w2a_voc_pdf_info_disclosure",
        "2025-2026学年信息公开工作年度报告: 官方确认2026届毕业生2057人(未单列去向落实率，留待补录)",
    ),
]


def _sha256(p: pathlib.Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _norm_rate(v: Any) -> float | None:
    if v is None:
        return None
    val = float(v)
    if val > 1.0:
        val = val / 100.0
    if not (0.0 <= val <= 1.0):
        raise ValueError(f"Rate out of [0,1]: {v} -> {val}")
    return round(val, 4)


def main() -> int:
    UG_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    VOC_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

    reg = {r["uni_name_cn"]: r for r in json.loads(REG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in panel}
    t1_before = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}
    any_before = {r["uni_name_cn"] for r in panel}

    cands = json.loads(CANDS_JSON.read_text(encoding="utf-8"))
    file_index: dict[str, dict] = {}
    for bucket in ("already_t1", "parsed_hits", "manual_text", "scanned"):
        for it in cands.get(bucket, []):
            file_index[it["filename"]] = it

    final_records: dict[tuple[str, int], dict[str, Any]] = {}

    # 1. Process all 84 parsed_hits (rejecting 2 duplicate cohort-year files, overriding audited edge cases)
    for x in cands["parsed_hits"]:
        u = x["uni_name_cn"]
        y = int(x["cohort_year"])
        if (u, y) in REJECT_AUTO:
            continue
        p = x["parsed"]
        ov = OVERRIDES.get((u, y), {})
        dest = _norm_rate(ov["dest"] if "dest" in ov else p.get("dest_rate"))
        if dest is None or not (0.15 <= dest <= 1.0):
            raise ValueError(f"Unexpected dest_rate for {(u, y)}: {dest}")
        grads = ov["grads"] if "grads" in ov else p.get("total_graduates")
        if grads is not None:
            grads = int(grads)
            if grads < 5 or grads > 50000:
                grads = None
        raw_fs = (
            ov["fs"]
            if "fs" in ov
            else (p.get("further_study_rate") if p.get("further_study_rate") is not None else p.get("ba_further_study_rate"))
        )
        fs = _norm_rate(raw_fs)
        inc = ov["inc"] if "inc" in ov else p.get("monthly_income_rmb")
        if inc is not None:
            inc = round(float(inc), 2)
            if not (1500 <= inc <= 25000):
                inc = None
        quote = ov.get("quote") or (x["snippets"][0] if x.get("snippets") else "")
        lvl = reg.get(u, {}).get("level", x.get("uni_level", "本科"))
        ext_sfx = pathlib.Path(x["filename"]).suffix.lower().lstrip(".")
        method = f"campaign_am_autosync_w2a_{'ug' if lvl == '本科' else 'voc'}_{ext_sfx}"
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl,
            "dest": dest, "grads": grads, "fs": fs, "inc": inc,
            "filename": x["filename"], "path": x["path"], "source_url": x.get("source_url", ""),
            "method": method, "evidence": str(quote)[:200],
        }

    # 2. Add/override with 17 MANUAL + MINERU + ANTIWORD + P0-HEADCOUNT rows
    for u, y, dest, grads, fs, inc, fname, method, ev in MANUAL_AND_MINERU_ROWS:
        it = file_index.get(fname)
        if not it:
            raise FileNotFoundError(f"Cannot locate {fname} in am_autosync_candidates.json")
        if dest is not None:
            dest_n = _norm_rate(dest)
            if not (0.15 <= dest_n <= 1.0):
                raise ValueError(f"Unexpected manual dest_rate for {(u, y)}: {dest_n}")
        else:
            if u != "广东汕头幼儿师范高等专科学校":
                raise ValueError(f"Unexpected None dest_rate for {(u, y)}")
            dest_n = None
        lvl = reg.get(u, {}).get("level", "本科")
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl,
            "dest": dest_n, "grads": grads, "fs": _norm_rate(fs), "inc": inc,
            "filename": fname, "path": it["path"], "source_url": it.get("source_url", ""),
            "method": method, "evidence": ev[:200],
        }

    with_dest = sum(1 for r in final_records.values() if r["dest"] is not None)
    print(f"[VERIFIED INPUT] total_records={len(final_records)} (with_dest={with_dest}, headcount_only={len(final_records)-with_dest})", flush=True)

    # --- STEP 1: Stage files & merge into Master Panel ---
    staged_buckets: dict[str, list[pathlib.Path]] = {"ug": [], "voc2024": [], "voc2025": []}
    staged_names: set[str] = set()

    def _stage(src_path: str, fname: str, lvl: str, yr: int) -> tuple[pathlib.Path, str, str]:
        src = pathlib.Path(src_path)
        dst_dir = UG_ARCHIVE_DIR if lvl == "本科" else VOC_ARCHIVE_DIR
        dst = dst_dir / fname
        if not dst.exists():
            shutil.copy2(src, dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        if fname not in staged_names:
            staged_names.add(fname)
            if lvl == "本科":
                staged_buckets["ug"].append(dst)
            elif yr <= 2024:
                staged_buckets["voc2024"].append(dst)
            else:
                staged_buckets["voc2025"].append(dst)
        return dst, rel, sha

    added_t1 = 0
    upgraded_t2 = 0
    filled_t1 = 0
    headcount_only_added = 0
    pdf_jobs: list[tuple[str, int, str, pathlib.Path]] = []
    voc2425_upserts: list[dict[str, Any]] = []

    for (u, y), rec_in in sorted(final_records.items()):
        dst, rel, sha = _stage(rec_in["path"], rec_in["filename"], rec_in["level"], y)
        surl = rec_in["source_url"]
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        if dst.suffix.lower() == ".pdf" and "mineru" not in rec_in["method"] and "info_disclosure" not in rec_in["method"]:
            pdf_jobs.append((u, y, rec_in["level"], dst))
        if ex is None:
            rec = {
                "uni_name_cn": u,
                "uni_tier": rinfo.get("uni_tier", "Other_Undergrad_Public" if rec_in["level"] == "本科" else "Vocational_College_Public"),
                "province": rinfo.get("province", ""),
                "cohort_year": y,
                "dest_rate": rec_in["dest"],
                "total_graduates": rec_in["grads"],
                "further_study_rate": rec_in["fs"],
                "monthly_income_rmb": rec_in["inc"],
                "extraction_method": rec_in["method"],
                "source_url": surl,
                "local_archive": rel,
                "sha256": sha,
                "audit_evidence": rec_in["evidence"],
            }
            panel.append(rec)
            by_key[(u, y)] = rec
            if rec_in["dest"] is not None:
                added_t1 += 1
            else:
                headcount_only_added += 1
        else:
            was_t1 = is_t1(ex.get("extraction_method", ""))
            was_none = ex.get("dest_rate") is None
            if was_t1 and not was_none:
                if ex.get("total_graduates") is None and rec_in["grads"] is not None:
                    ex["total_graduates"] = rec_in["grads"]
                if ex.get("further_study_rate") is None and rec_in["fs"] is not None:
                    ex["further_study_rate"] = rec_in["fs"]
                if ex.get("monthly_income_rmb") is None and rec_in["inc"] is not None:
                    ex["monthly_income_rmb"] = rec_in["inc"]
                rec = ex
            else:
                if rec_in["dest"] is not None:
                    ex["dest_rate"] = rec_in["dest"]
                if rec_in["grads"] is not None:
                    ex["total_graduates"] = rec_in["grads"]
                if rec_in["fs"] is not None:
                    ex["further_study_rate"] = rec_in["fs"]
                if rec_in["inc"] is not None:
                    ex["monthly_income_rmb"] = rec_in["inc"]
                ex["extraction_method"] = rec_in["method"]
                if surl:
                    ex["source_url"] = surl
                ex["local_archive"] = rel
                ex["sha256"] = sha
                ex["audit_evidence"] = rec_in["evidence"]
                if not was_t1 and rec_in["dest"] is not None:
                    upgraded_t2 += 1
                elif was_none and rec_in["dest"] is not None:
                    filled_t1 += 1
                rec = ex

        if rec_in["level"] == "专科" and y in (2024, 2025) and rec.get("dest_rate") is not None:
            voc2425_upserts.append({
                "uni_name_cn": u,
                "uni_tier": rec.get("uni_tier", rinfo.get("uni_tier", "Vocational_College_Public")),
                "province": rec.get("province", rinfo.get("province", "")),
                "cohort_year": y,
                "total_graduates": rec.get("total_graduates"),
                "dest_rate": rec.get("dest_rate"),
                "further_study_rate": rec.get("further_study_rate"),
                "monthly_income_rmb": rec.get("monthly_income_rmb"),
                "source_url": rec.get("source_url", surl),
                "sha256": sha,
                "local_archive": rel,
                "extraction_method": rec.get("extraction_method", rec_in["method"]),
                "audit_note": rec_in["evidence"][:180],
            })

    t1_after = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}
    any_after = {r["uni_name_cn"] for r in panel}
    broken_zero_t1 = sorted(t1_after - t1_before)
    newly_covered_any = sorted(any_after - any_before)

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1 MASTER PANEL DONE] verified_input={len(final_records)} | added_t1={added_t1} | "
        f"upgraded_t2_to_t1={upgraded_t2} | filled_t1={filled_t1} | headcount_only={headcount_only_added} | "
        f"ZERO_T1_BROKEN={len(broken_zero_t1)} | NEW_ANY_COV={len(newly_covered_any)} | total_rows={len(panel)}",
        flush=True,
    )
    print(f"  Zero-T1 broken ({len(broken_zero_t1)}): {broken_zero_t1}", flush=True)
    print(f"  Newly covered MOE schools ({len(newly_covered_any)}): {newly_covered_any}", flush=True)

    # --- STEP 2: Sync Vocational 2024-2025 Metrics Table ---
    if voc2425_upserts:
        voc_df = pd.read_parquet(VOC_PQ)
        upsert_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in voc2425_upserts}
        keep_mask = [(u, int(y)) not in upsert_keys for u, y in zip(voc_df["uni_name_cn"], voc_df["cohort_year"])]
        add_voc = pd.DataFrame(voc2425_upserts)
        for col in voc_df.columns:
            if col not in add_voc.columns:
                add_voc[col] = None
        voc_merged = pd.concat([voc_df[keep_mask], add_voc[voc_df.columns]], ignore_index=True)
        voc_merged = voc_merged.sort_values(["cohort_year", "uni_name_cn"]).reset_index(drop=True)
        voc_merged.to_parquet(VOC_PQ, index=False)
        voc_merged.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
        print(
            f"[STEP 2 VOC 2024-2025 SYNC DONE] upserted={len(voc2425_upserts)} -> "
            f"voc_total={len(voc_merged)} ({voc_merged['cohort_year'].value_counts().to_dict()})",
            flush=True,
        )
    else:
        print("[STEP 2 VOC 2024-2025 SYNC] 0 vocational dest_rate rows in this batch (all undergrad + 1 P0 headcount-only).", flush=True)

    # --- STEP 3: Extract & strictly pre-filter new P1 School x Major x Year rows ---
    p1_df = pd.read_parquet(OUT_PQ)
    existing_sy = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int)))
    existing_keys = set(
        zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int), p1_df["degree_level"], p1_df["major_name_cn"])
    )

    NOISE_RE = re.compile(
        r"(?:学院|系$|系汇总$|学部$|书院$|分院$|校区$|教学资源库|资源库$|汇总$|合计$|总计$|小计$|"
        r"满意度|保险$|公积金|长三角|长江经济带|一带一路|珠三角|京津冀|招聘|职业道德|位数$|"
        r"^[省市县区]|市$|省$|区$|族$|兴趣|收入|行业$|职位$|单独$|用不上|不完善|相结合|"
        r"支出$|资产$|资金$|额度$|款$|课程$|平台$|帮助度$|掌握度$|满足度$|完成率$|平均水平$|"
        r"技$|工$|学$|应$|设$|管$|服$|药$|旅$|网$|试$|会$|贸$|数$|开$|质$|信$|机器$)"
    )

    raw_new_p1: list[dict[str, Any]] = []
    seen_sy: set[tuple[str, int]] = set()
    for u, y, lvl, fp in pdf_jobs:
        if (u, y) in existing_sy or (u, y) in seen_sy:
            continue
        seen_sy.add((u, y))
        try:
            extracted = _parse_single_pdf((str(fp), u, y))
        except Exception:
            continue
        valid_batch = []
        for rec in extracted:
            mn = str(rec.get("major_name_cn", "")).strip()
            if not _is_valid_major(mn) or NOISE_RE.search(mn) or len(mn) < 2 or len(mn) > 22:
                continue
            if lvl == "专科":
                rec["degree_level"] = "专科"
            rec["source_pdf"] = str(fp.relative_to(ROOT))
            valid_batch.append(rec)
        if len(valid_batch) >= 3:
            raw_new_p1.extend(valid_batch)

    ny_df = pd.read_csv(NYFED_CW).set_index("major_en")
    d12_df = pd.read_csv(DISC12_CW).drop_duplicates("discipline_cn").set_index("discipline_cn")

    clean_add: list[dict[str, Any]] = []
    seen_new: set[tuple] = set()
    p1_sy_added: dict[tuple[str, int], list[str]] = {}
    for r in raw_new_p1:
        key = (r["uni_name_cn"], int(r["cohort_year"]), r["degree_level"], r["major_name_cn"])
        if key in existing_keys or key in seen_new:
            continue
        if not (0.0 <= float(r["major_dest_rate"]) <= 1.0):
            continue
        seen_new.add(key)
        rm = reg.get(r["uni_name_cn"], {})
        ny_m, disc_cn = _classify_major(r["major_name_cn"])
        r["uni_tier"] = rm.get("uni_tier", "Other_Undergrad_Public")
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
        p1_sy_added.setdefault((r["uni_name_cn"], int(r["cohort_year"])), []).append(r["major_name_cn"])

    if clean_add:
        add_df = pd.DataFrame(clean_add)
        for col in p1_df.columns:
            if col not in add_df.columns:
                add_df[col] = None
        merged_p1 = pd.concat([p1_df, add_df[p1_df.columns]], ignore_index=True)
        merged_p1 = merged_p1.sort_values(["uni_name_cn", "cohort_year", "degree_level", "major_name_cn"]).reset_index(drop=True)
        merged_p1.to_parquet(OUT_PQ, index=False)
        merged_p1.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")
        print(
            f"[STEP 3 P1 MAJOR PANEL DONE] +{len(clean_add)} rows across +{len(p1_sy_added)} school-years -> "
            f"total={len(merged_p1)} rows | {merged_p1.groupby(['uni_name_cn','cohort_year']).ngroups} school-years | "
            f"{merged_p1['uni_name_cn'].nunique()} unis",
            flush=True,
        )
        p1_audit_p = ROOT / "data/offline_ingest/am_p1_added_audit.txt"
        with p1_audit_p.open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
        print(f"  Wrote full P1 audit list -> {p1_audit_p}", flush=True)
    else:
        print("[STEP 3 P1 MAJOR PANEL] 0 new P1 major rows extracted.", flush=True)

    # --- STEP 4: Lossless Google Drive Archival ---
    import campaign_j3_provenance_and_archive as j3mod

    z_dir = ROOT / "data" / "campaign_am_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}

    if staged_buckets["ug"]:
        _pack_upload_group(sorted(staged_buckets["ug"]), "campaign_am_autosync_w2a_ug_files", "files", DRIVE_UG_ROOT, manifest, zip_index)
    if staged_buckets["voc2024"]:
        _pack_upload_group(sorted(staged_buckets["voc2024"]), "campaign_am_autosync_w2a_voc2024_files", "files", DRIVE_VOC_2024, manifest, zip_index)
    if staged_buckets["voc2025"]:
        _pack_upload_group(sorted(staged_buckets["voc2025"]), "campaign_am_autosync_w2a_voc2025_files", "files", DRIVE_VOC_2025, manifest, zip_index)

    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(
        f"[STEP 4 DRIVE ARCHIVE DONE] ug={len(staged_buckets['ug'])} voc2024={len(staged_buckets['voc2024'])} "
        f"voc2025_2026={len(staged_buckets['voc2025'])} -> {m_path}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
