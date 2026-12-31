#!/usr/bin/env python3
"""
campaign_ah_offline_batch3b_merge.py
====================================
100% Verbatim-Audited Merge for Option A Offline Batch-3B Vocational Remainder Dropoff
(`offline_dropoff_20261231_1502_batch3`, 4 volumes, 1.65 GB, 313 files / 301 unique manifest
items across 111 vocational colleges — completes ALL 3 offline batches: Batch 1, 2A, 2B, 3A, 3B):
  1. Applies 81 100%-verbatim-audited Tier-1 Vocational school-years (+48 net-new + 33 T2->T1):
     - +1 Early 2026 official vocational release (`广西生态工程职业技术学院 2026`)
     - +36 VOC 2025 official reports (incl. MinerU VLM `广州东华职业学院 2025` batch `56595c27`
       with 41-major P1 table, and dual-verified `广州体育职业技术学院 2025` combining
       `2026_44699286.pdf` final 97.66%/896/13.28% + MinerU `d586c3cb.pdf` income 4759.37)
     - +38 VOC 2024 official reports (incl. MinerU VLM `闽北职业技术学院 2024` & `广西工程职业学院 2024`
       batch `56595c27`, and 4 visually audited embedded-image `人才培养质量计分卡` scorecards:
       `渤海理工职业学院 2024`, `山西通用航空职业技术学院 2024`, `西安航空职业技术学院 2024`,
       `保定职业技术学院 2024`)
     - +6 VOC 2018-2023 historical gap closures (`渤海理工 2021`, `青海农牧 2021`,
       `南京信息 2018/2019/2020`, `长江职院 2020`).
     Strict zero-contamination audit: rejected secondary vocational (中职) reports
     (`克州职业技术学校`, `巴州中职`, `重庆艺术学校`, `江西省化学工业学校`, `毕节工业中专部`,
     `大连航运中职`), budget targets (`石家庄职院 2026 >=90%`), partner-company reports
     (`陕西国防 2024 比亚迪`, `青海农牧`/`闽北`企业年报), zero-graduate newly established college
     (`益阳师专 2024` visual scorecard `毕业生人数*=0`), vague "95%以上" claims
     (`保定电力 2025`, `运城护理 2025`, `重庆传媒 2025`), and pre-2018 docs.
  2. Syncs all 74 new/upgraded 2024 & 2025 Vocational Tier-1 rows into
     `data/vocational_2024_2025/vocational_2024_2025_metrics.{parquet,csv}`.
  3. Extracts & cleans new P1 `School x Major x Year` rows from all newly staged PDFs
     plus dedicated MinerU VLM HTML table parsers (`广州东华 2025` 表5, `广西工程 2024` 表1.1),
     printing EVERY newly added major for 100% manual spot-check before Drive sync.
  4. Stages all newly referenced official files into
     `data/vocational_2024_2025/raw_pdfs/campaign_ah_offline_b3b/`, losslessly archives them
     to Google Drive (`DRIVE_VOC_2024` / `DRIVE_VOC_2025`), and updates `J3_ZIP_INDEX`.
"""

from __future__ import annotations

import hashlib
import html
import json
import pathlib
import re
import shutil
import sys
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_i_archive_and_finalize import DRIVE_VOC_2024, DRIVE_VOC_2025
from campaign_j3_provenance_and_archive import ZIP_INDEX_JSON as J3_ZIP_INDEX, _pack_upload_group
from finalize_campaign_f_audit import is_t1
from p1_clean_and_verify_major_panel import _is_valid_major
from p1_extract_cn_major_year_panel import (
    DISC12_CW,
    NYFED_CW,
    OUT_CSV,
    OUT_PQ,
    _classify_major,
    _clean_major_name,
    _parse_single_pdf,
)

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REG_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
UNPACKED_FILES = ROOT / "data" / "offline_ingest" / "drop_offline_dropoff_20261231_1502_batch3" / "unpacked" / "files"
ARCHIVE_DIR = ROOT / "data" / "vocational_2024_2025" / "raw_pdfs" / "campaign_ah_offline_b3b"

# (uni, yr, dest_rate, total_graduates, further_study_rate, monthly_income_rmb, filename, method, evidence)
VERBATIM_BATCH3B_ROWS: list[tuple[str, int, float, int | None, float | None, float | None, str, str, str]] = [
    # --- EARLY 2026 OFFICIAL VOCATIONAL RELEASE (+1) ---
    ("广西生态工程职业技术学院", 2026, 0.9568, 7198, 0.1336, None,
     "广西生态工程职业技术学院_2026_ae03382f.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2026届毕业生就业质量年度报告(截至2026-12-30): 毕业生7198人，年终毕业去向落实率95.68%，升学962人(13.36%)"),

    # --- 2025 VOCATIONAL TIER-1 OFFICIAL REPORTS (+36) ---
    ("上饶职业技术学院", 2025, 0.8346, 4735, 0.0684, None,
     "上饶职业技术学院_2025_92ee1bda.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025届毕业生就业质量年度报告: 毕业生4735人，毕业去向落实率83.46%，升学率6.84%"),
    ("保定职业技术学院", 2025, 0.9061, 5474, None, None,
     "保定职业技术学院_2025_221022fe.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生5474人，截至12月29日落实4960人，年终毕业去向落实率90.61%(初次86.28%)"),
    ("克孜勒苏职业技术学院", 2025, 0.9120, 1332, 0.0270, None,
     "克孜勒苏职业技术学院_2025_b2853f40.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度高等职业教育质量报告: 2025届高职毕业生1332人，毕业去向落实率91.20%，升学率2.70%"),
    ("和田职业技术学院", 2025, 0.8529, 1631, 0.0791, None,
     "和田职业技术学院_2025_a53da2c3.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生1631人，毕业去向落实率85.29%，升学129人(7.91%)"),
    ("安顺职业技术学院", 2025, 0.9547, 4537, 0.1673, 3800.0,
     "安顺职业技术学院_2025_779641ba.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告计分卡: 2025届毕业生4537人，截至12月26日年终落实率95.47%(初次87.34%)，升学759人(16.73%)，月收入3800元"),
    ("山西通用航空职业技术学院", 2025, 0.8609, None, None, None,
     "山西通用航空职业技术学院_2025_fb924c61.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025届毕业生就业质量年度报告: 截至2025-08-31总体毕业去向落实率86.09%(在校95.17%、扩招74.70%)"),
    ("巴音郭楞职业技术学院", 2025, 0.9604, 5425, 0.0933, 3759.27,
     "巴音郭楞职业技术学院_2025_2afb2bc7.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度高职质量报告: 2025届高职毕业生5425人，毕业去向落实率96.04%，升学506人(9.33%)，月收入3759.27元"),
    ("常德职业技术学院", 2025, 0.9108, None, None, 3882.31,
     "常德职业技术学院_2025_0d7c5d4b.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 截至2025-08-31毕业去向落实人数5664人，毕业去向落实率91.08%，月收入3882.31元"),
    ("广东科学技术职业学院", 2025, 0.9645, None, 0.2493, 5065.40,
     "广东科学技术职业学院_2025_89c597cd.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告表2-10/图2-22: 截至2025-09-01毕业去向落实率96.45%，升学率24.93%，月收入5065.40元"),
    ("广州体育职业技术学院", 2025, 0.9766, 896, 0.1328, 4759.37,
     "广州体育职业技术学院_2026_44699286.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025-2026学年质量报告(2025届): 纳入统计毕业生896人，最终落实875人(97.66%)，升学119人(13.28%)；2025年度报告MinerU(d586c3cb)平均月收入4759.37元"),
    ("广州东华职业学院", 2025, 0.9657, 5778, 0.0893, None,
     "广州东华职业学院_2025_091ffbab.pdf",
     "campaign_ah_offline_b3b_mineru_vlm_56595c27",
     "MinerU VLM 2025届毕业生就业质量年度报告表5: 毕业生5778人，截至2025-12-31总体落实5580人(96.57%，初次93.75%)，专升本516人(8.93%)"),
    ("广西安全工程职业技术学院", 2025, 0.9199, 5842, 0.1301, None,
     "广西安全工程职业技术学院_2025_36f06a87.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生5842人，毕业去向落实率91.99%，升学率13.01%"),
    ("开封大学", 2025, 0.9511, 4162, 0.2612, None,
     "开封大学_2025_8468e708.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生4162人，截至11月底毕业去向落实率95.11%(初次85.49%)，升学率26.12%"),
    ("惠州工程职业学院", 2025, 0.9423, 3537, None, None,
     "惠州工程职业学院_2025_5e814909.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生3537人，毕业去向落实率94.23%"),
    ("新疆生产建设兵团兴新职业技术学院", 2025, 0.9827, 4346, 0.1496, 4549.07,
     "新疆生产建设兵团兴新职业技术学院_2025_0b5eafdd.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生4346人，落实4271人(98.27%)，升学650人(14.96%)，月收入4549.07元"),
    ("杭州万向职业技术学院", 2025, 0.9545, 2481, 0.1572, None,
     "杭州万向职业技术学院_2025_54565df3.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025届毕业生就业质量年度报告: 2025届毕业生2481人，毕业去向落实率95.45%，升学381人(15.72%)"),
    ("毕节工业职业技术学院", 2025, 0.8932, 2097, None, None,
     "毕节工业职业技术学院_2025_3ad46620.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度高职质量报告p.14: 2025届毕业生2097人，落实1873人，学院总毕业去向落实率89.32%"),
    ("江西工业职业技术学院", 2025, 0.8648, 5518, 0.1323, None,
     "江西工业职业技术学院_2025_b6a8438b.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度高职质量报告: 2025届毕业生5518人，毕业去向落实率86.48%，升学730人(13.23%)"),
    ("河北能源职业技术学院", 2025, 0.9824, 2847, None, None,
     "河北能源职业技术学院_2025_94d6286b.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生2847人，落实2797人，毕业去向落实率98.24%"),
    ("渤海理工职业学院", 2025, 0.6930, 4147, None, None,
     "渤海理工职业学院_2025_ac0fe014.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025届毕业生就业质量年度报告: 2025届毕业生4147人，落实2874人，毕业去向落实率69.30%"),
    ("湖南九嶷职业技术学院", 2025, 0.9192, 1509, 0.0133, None,
     "湖南九嶷职业技术学院_2025_8e5c476d.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生1509人，落实1387人(91.92%)，升学率1.33%"),
    ("焦作工贸职业学院", 2025, 0.9606, 5535, None, None,
     "焦作工贸职业学院_2025_64bc260b.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生5535人，落实5316人，毕业去向落实率96.06%"),
    ("牡丹江大学", 2025, 0.7381, None, None, None,
     "牡丹江大学_2025_4c344f4d.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生毕业去向落实率73.81%"),
    ("盐城幼儿师范高等专科学校", 2025, 0.7541, 3339, 0.1977, None,
     "盐城幼儿师范高等专科学校_2025_45ebe877.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告表2: 2025届毕业生3339人，初次落实2518人(75.41%)，升学率19.77%"),
    ("神木职业技术学院", 2025, 0.9185, 1387, 0.0944, None,
     "神木职业技术学院_2025_21a703d6.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025届毕业生就业质量年度报告(截至2025-12-20): 毕业生1387人，落实1274人(91.85%)，升学率9.44%"),
    ("苏州经贸职业技术学院", 2025, 0.9515, 3750, 0.2581, None,
     "苏州经贸职业技术学院_2025_b8f507e7.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生3750人，年终毕业去向落实率95.15%(初次92.16%)，升学率25.81%"),
    ("西安航空职业技术学院", 2025, 0.9414, 5371, 0.1227, None,
     "西安航空职业技术学院_2025_fae91522.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生5371人，毕业去向落实率94.14%，升学率12.27%"),
    ("贵州民用航空职业学院", 2025, 0.8647, 1079, 0.0973, None,
     "贵州民用航空职业学院_2025_9f6fe496.html",
     "campaign_ah_offline_b3b_verbatim_voc_html",
     "2025届毕业生就业质量年度报告(截至8月25日): 总体毕业生1079人，去向落实率86.47%(在校873人89.58%、六类206人73.30%)，升学105人(9.73%)"),
    ("贵阳职业技术学院", 2025, 0.9638, 5111, 0.1240, 5110.0,
     "贵阳职业技术学院_2025_8b5e584b.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告计分卡(截至2025-12-31): 毕业生5111人，落实4926人(96.38%，初次87.16%)，升学634人(12.40%)，月收入5110元"),
    ("赣南卫生健康职业学院", 2025, 0.8844, 5010, None, None,
     "赣南卫生健康职业学院_2025_4dfa1b36.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生5010人，毕业去向落实率88.44%"),
    ("运城师范高等专科学校", 2025, 0.8529, 2168, 0.2823, None,
     "运城师范高等专科学校_2025_2773254a.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告1.3.3/2.9.1: 2025届毕业生2168人，落实1849人(85.29%)，升学率28.23%"),
    ("重庆科技职业学院", 2025, 0.8891, 3363, 0.0770, None,
     "重庆科技职业学院_2025_7ca81f27.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生3363人，年终落实2990人(88.91%，初次84.57%)，升学率7.70%"),
    ("长沙电力职业技术学院", 2025, 0.9020, 1265, 0.0206, 3755.10,
     "长沙电力职业技术学院_2025_1a5afa81.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生1265人，落实1141人(90.20%)，升学26人(2.06%)，月收入3755.10元"),
    ("陕西交通职业技术学院", 2025, 0.9686, 4965, 0.1553, None,
     "陕西交通职业技术学院_2025_636ca7bd.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生4965人，毕业去向落实率96.86%，专升本录取771人(15.53%)"),
    ("青海农牧科技职业学院", 2025, 0.9098, 1175, 0.0051, 2982.0,
     "青海农牧科技职业学院_2025_09f86dce.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025届毕业生就业质量年度报告: 毕业生1175人，落实1069人(90.98%)，升学6人(0.51%)，实际平均月收入2982元"),
    ("黎明职业大学", 2025, 0.9820, 5379, None, None,
     "黎明职业大学_2025_348d8109.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告(截至2025-12-31): 2025届应届毕业生5379人，毕业去向落实率98.20%"),

    # --- 2024 VOCATIONAL TIER-1 OFFICIAL REPORTS (+38) ---
    ("保定电力职业技术学院", 2024, 0.9846, 909, 0.1203, None,
     "保定电力职业技术学院_2024_befc3b76.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告(及2025报告表1-6): 毕业生909人，年终毕业去向落实率98.46%(初次93.95%)，升学109人(12.03%)"),
    ("保定职业技术学院", 2024, 0.9124, 4305, 0.1073, 4165.0,
     "保定职业技术学院_2024_cd4f9a3e.pdf",
     "campaign_ah_offline_b3b_visual_scorecard_pdf",
     "2024年度质量报告p.90视觉核验表1计分卡: 2024年毕业生4305人，落实3928人(91.24%)，升学462人(10.73%)，月收入4165元"),
    ("克孜勒苏职业技术学院", 2024, 0.9247, 1197, 0.0092, None,
     "克孜勒苏职业技术学院_2024_8ca9ce62.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度高职质量报告: 2024届毕业生1197人，毕业去向落实率92.47%，升学11人(0.92%)"),
    ("安顺职业技术学院", 2024, 0.9143, 4242, 0.1538, 3800.0,
     "安顺职业技术学院_2024_3a079ff0.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告(及2025计分卡2024列): 2024届毕业生4242人，去向落实率91.43%，升学639人(15.38%)，月收入3800元"),
    ("山西通用航空职业技术学院", 2024, 0.9371, 1033, 0.1781, 3000.0,
     "山西通用航空职业技术学院_2024_5d59d455.pdf",
     "campaign_ah_offline_b3b_visual_scorecard_pdf",
     "2024年度质量报告p.168视觉核验表1计分卡: 2024年毕业生1033人，落实968人(93.71%)，升学184人(17.81%)，月收入3000元"),
    ("常德职业技术学院", 2024, 0.9377, None, None, 3907.0,
     "常德职业技术学院_2024_0445ecf7.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业去向落实人数4926人，毕业去向落实率93.77%，月收入3907元"),
    ("广东省外语艺术职业学院", 2024, 0.9611, 5506, None, 3815.42,
     "广东省外语艺术职业学院_2024_a76cee51.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生5506人，毕业去向落实率96.11%，月收入3815.42元"),
    ("广州体育职业技术学院", 2024, 0.9728, 1512, 0.0821, 4808.33,
     "广州体育职业技术学院_2024_1702d470.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告表8: 毕业生1512人(纳入统计1510人，落实1469人，97.28%)，升学124人(8.21%)，平均薪酬4808.33元"),
    ("广西安全工程职业技术学院", 2024, 0.8716, 4822, 0.1649, 4416.0,
     "广西安全工程职业技术学院_2024_b2093622.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告计分卡: 2024年毕业生4822人，落实4203人(87.16%)，升学795人(16.49%)，2024年列月收入4416元"),
    ("广西工程职业学院", 2024, 0.7403, 5022, 0.0832, None,
     "广西工程职业学院_2024_26c08ca8.pdf",
     "campaign_ah_offline_b3b_mineru_vlm_56595c27",
     "MinerU VLM 2024届毕业生就业质量年度报告表2.1/表1.1: 毕业生5022人，就业3718人(74.03%)，专升本录取418人(8.32%)"),
    ("开封大学", 2024, 0.8312, None, 0.3126, None,
     "开封大学_2024_28f9cbaf.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生毕业去向落实率83.12%，升学率31.26%"),
    ("惠州工程职业学院", 2024, 0.9333, 4078, 0.0505, 3802.0,
     "惠州工程职业学院_2024_69902bb8.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告计分卡: 2024年毕业生4078人，落实3806人(93.33%，初次90.33%)，升学206人(5.05%)，2024年列月收入3802元"),
    ("扬州工业职业技术学院", 2024, 0.9806, 4544, 0.1556, 5285.0,
     "扬州工业职业技术学院_2024_b31d6eec.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告表3-4人才培养质量计分卡: 2024年毕业生4544人，落实4456人(98.06%)，升学707人(15.56%)，月收入5285元"),
    ("新疆生产建设兵团兴新职业技术学院", 2024, 0.9622, 3944, 0.1075, None,
     "新疆生产建设兵团兴新职业技术学院_2024_424c4834.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生3944人，毕业去向落实率96.22%，升学424人(10.75%)"),
    ("无锡工艺职业技术学院", 2024, 0.8801, 2743, None, None,
     "无锡工艺职业技术学院_2024_1f31d87b.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告表2-4: 毕业生2743人，毕业去向落实率88.01%"),
    ("杭州万向职业技术学院", 2024, 0.9785, 2376, 0.1456, None,
     "杭州万向职业技术学院_2025_24cd6883.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告表2: 2024届毕业生合计2376人，落实2325人(97.85%)，升学346人(14.56%)"),
    ("杭州科技职业技术学院", 2024, 0.9807, 4308, 0.2219, None,
     "杭州科技职业技术学院_2024_16075ef2.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生4308人，落实4225人(98.07%)，升学956人(22.19%)"),
    ("毕节工业职业技术学院", 2024, 0.8646, 1366, 0.0490, None,
     "毕节工业职业技术学院_2024_ec50c9a1.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度高职质量报告表9: 2024届毕业生1366人，落实1181人(86.46%)，升学67人(4.90%)"),
    ("江苏财经职业技术学院", 2024, 0.9079, 3813, None, 4395.0,
     "江苏财经职业技术学院_2024_f3bd1285.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告: 毕业生3813人，截至12月31日年终去向落实率90.79%(初次80.62%)，月收入4395元"),
    ("江西外语外贸职业学院", 2024, 0.9098, 5168, None, 4454.84,
     "江西外语外贸职业学院_2024_1f674443.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生5168人，截至11月30日年终去向落实率90.98%(初次86.24%)，月收入4454.84元"),
    ("河北能源职业技术学院", 2024, 0.9875, 2804, None, None,
     "河北能源职业技术学院_2025_d79a6428.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告(2025年发布): 2024届毕业生2804人，落实2769人，毕业去向落实率98.75%"),
    ("渤海理工职业学院", 2024, 0.7252, 3690, 0.0304, 3200.0,
     "渤海理工职业学院_2025_6b17acc0.pdf",
     "campaign_ah_offline_b3b_visual_scorecard_pdf",
     "2024年度质量报告(2025年发布)p.85视觉核验表1计分卡: 2024年毕业生3690人，落实2676人(72.52%)，升学112人(3.04%)，月收入3200元"),
    ("湖南九嶷职业技术学院", 2024, 0.8788, 1064, 0.0263, None,
     "湖南九嶷职业技术学院_2024_d7fdd4e1.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生1064人，落实935人(87.88%)，升学率2.63%"),
    ("焦作工贸职业学院", 2024, 0.9626, 4969, None, None,
     "焦作工贸职业学院_2024_4b8d92f4.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生4969人，毕业去向落实率96.26%"),
    ("牡丹江大学", 2024, 0.7715, 3685, None, None,
     "牡丹江大学_2024_1d43ed29.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生3685人，毕业去向落实率77.15%"),
    ("盐城幼儿师范高等专科学校", 2024, 0.9323, 2778, None, None,
     "盐城幼儿师范高等专科学校_2025_45ebe877.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2025年度质量报告表2: 2024届毕业生2778人，年终落实2590人(93.23%，初次2114人75.02%)"),
    ("硅湖职业技术学院", 2024, 0.9403, 2129, 0.0258, None,
     "硅湖职业技术学院_2024_77bdfe48.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生2129人，年终落实2002人(94.03%，初次87.46%)，升学55人(2.58%)"),
    ("西安航空职业技术学院", 2024, 0.9665, 4865, 0.1901, 5237.0,
     "西安航空职业技术学院_2024_220fc8f4.pdf",
     "campaign_ah_offline_b3b_visual_scorecard_pdf",
     "2024年度质量报告正文及p.153视觉核验表1计分卡: 毕业生4865人，落实4702人(96.65%)，升学924人(正文19.01%)，月收入5237元"),
    ("贵阳职业技术学院", 2024, 0.9505, 4483, 0.1370, 4297.0,
     "贵阳职业技术学院_2024_97d130b7.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告(及2025计分卡2024列): 毕业生4483人，年终落实4261人(95.05%，初次89.18%)，升学614人(13.70%)，月收入4297元"),
    ("辽宁地质工程职业学院", 2024, 0.9414, 2098, 0.0515, None,
     "辽宁地质工程职业学院_2024_5470816e.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告: 毕业生2098人，截至12月31日年终去向落实率94.14%(初次85.32%)，升学108人(5.15%)"),
    ("运城师范高等专科学校", 2024, 0.8510, 2480, 0.3409, None,
     "运城师范高等专科学校_2024_ea1fa7e4.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告(及2025报告表1-6): 2024届毕业生2480人，去向落实率85.10%，升学率34.09%"),
    ("运城护理职业学院", 2024, 0.9513, 2074, 0.1919, None,
     "运城护理职业学院_2024_16414000.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告表2-11-1-1: 毕业生2074人，毕业去向落实率95.13%，升学率19.19%"),
    ("重庆科创职业学院", 2024, 0.9234, 5827, 0.1993, 4200.0,
     "重庆科创职业学院_2024_ce46e530.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告表6: 毕业生5827人，去向落实率92.34%，升学1271人(19.93%)，月收入4200元"),
    ("铁岭师范高等专科学校", 2024, 0.8636, 1774, None, None,
     "铁岭师范高等专科学校_2024_8496c2ba.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生1774人，落实1532人，毕业去向落实率86.36%"),
    ("长江职业学院", 2024, 0.9570, 4840, 0.2217, None,
     "长江职业学院_2024_0c36853a.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告: 毕业生4840人，落实4632人(95.70%)，升学1073人(22.17%)"),
    ("闽北职业技术学院", 2024, 0.9642, 3966, 0.0840, 5302.0,
     "闽北职业技术学院_2024_05942f17.pdf",
     "campaign_ah_offline_b3b_mineru_vlm_56595c27",
     "MinerU VLM 2024年度质量报告表1计分卡: 2024年毕业生3966人，落实3824人(96.42%，初次91.65%/半年95.50%)，升学333人(8.40%)，月收入5302元"),
    ("陕西交通职业技术学院", 2024, 0.9772, 5078, 0.1737, None,
     "陕西交通职业技术学院_2024_c891d4aa.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生5078人，毕业去向落实率97.72%，升学882人(17.37%)"),
    ("青海农牧科技职业学院", 2024, 0.9302, 1132, 0.0088, 3330.0,
     "青海农牧科技职业学院_2024_1d28142e.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告: 毕业生1132人，落实1053人(93.02%)，升学10人(0.88%)，月收入3330元"),

    # --- 2018-2023 VOCATIONAL HISTORICAL TIER-1 GAP CLOSURES (+6) ---
    ("渤海理工职业学院", 2021, 0.9006, 2404, None, 3269.81,
     "渤海理工职业学院_2021_8677b113.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2021届毕业生就业质量年度报告: 毕业生2404人，落实2165人(90.06%)，月收入3269.81元"),
    ("青海农牧科技职业学院", 2021, 0.8588, 1190, None, 2969.0,
     "青海农牧科技职业学院_2021_a26b88e2.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2021届毕业生就业质量年度报告: 毕业生1190人，落实1022人(85.88%)，月收入2969元"),
    ("南京信息职业技术学院", 2020, 0.9833, 4255, 0.3544, None,
     "南京信息职业技术学院_2020_068eeee0.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2020届毕业生就业质量年度报告: 毕业生4255人，截至12月31日年终就业率98.33%(初次88.57%)，升学率35.44%"),
    ("长江职业学院", 2020, 0.8676, 4312, 0.1480, 4331.66,
     "长江职业学院_2020_fc79612c.html",
     "campaign_ah_offline_b3b_verbatim_voc_html",
     "2020届毕业生就业质量年度报告: 毕业生4312人，毕业去向落实率86.76%，升学638人(14.80%)，月收入4331.66元"),
    ("南京信息职业技术学院", 2019, 0.9806, None, None, 4548.0,
     "南京信息职业技术学院_2019_383bb082.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2019届毕业生就业质量年度报告: 截至12月25日年终就业率98.06%(初次93.23%)，月收入4548元"),
    ("南京信息职业技术学院", 2018, 0.9759, 4026, 0.2588, 4555.0,
     "南京信息职业技术学院_2018_ff5017a5.pdf",
     "campaign_ah_offline_b3b_verbatim_voc_pdf",
     "2018届毕业生就业质量年度报告: 毕业生4026人，截至12月31日年终就业率97.59%(初次87.38%)，升学率25.88%，月收入4555元"),
]

# Additional official companion files to archive losslessly alongside primary files
COMPANION_FILES: list[tuple[str, int]] = [
    ("广州体育职业技术学院_2025_d586c3cb.pdf", 2025),  # MinerU VLM PDF supplying inc=4759.37
    ("长江职业学院_2024_807b7929.html", 2024),  # HTML version with 表2-2 P1 major table
]


def _sha256(p: pathlib.Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _strip_tags(s: str) -> str:
    return re.sub(r"\s+", "", html.unescape(re.sub(r"<[^>]+>", "", s))).strip()


def _parse_donghua25_mineru_table(md_path: pathlib.Path, pdf_rel: str, pdf_sha: str) -> list[dict[str, Any]]:
    """Parse 表5.2025届毕业生总体去向落实率统计表 (41 majors) from 广州东华职业学院 2025 MinerU markdown."""
    txt = md_path.read_text(encoding="utf-8", errors="ignore")
    m = re.search(r"表\s*5\.?\s*2025\s*届毕业生总体去向落实率统计表[\s\S]{0,200}?(<table>[\s\S]*?</table>)", txt)
    if not m:
        return []
    rows: list[dict[str, Any]] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", m.group(1), flags=re.S):
        cells = [_strip_tags(td) for td in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S)]
        if len(cells) < 5 or not re.fullmatch(r"\d{1,3}", cells[0]):
            continue
        raw_m, g_s, p_s, r_s = cells[1], cells[2], cells[3], cells[4]
        if any(k in raw_m for k in ("合计", "总计", "小计", "专业名称")):
            continue
        major, _ = _clean_major_name(raw_m)
        if not major or not _is_valid_major(major):
            continue
        try:
            grads = int(re.sub(r"[^\d]", "", g_s))
            rm = re.search(r"(\d+(?:\.\d+)?)\s*%?", r_s)
            rate = round(float(rm.group(1)) / 100.0, 4) if rm else round(int(p_s) / grads, 4)
        except Exception:
            continue
        if grads <= 0 or not (0.0 <= rate <= 1.0):
            continue
        rows.append({
            "uni_name_cn": "广州东华职业学院",
            "cohort_year": 2025,
            "degree_level": "专科",
            "major_name_cn": major,
            "major_graduates": grads,
            "major_dest_rate": rate,
            "major_further_study_rate": None,
            "source_pdf": pdf_rel,
            "pdf_sha256": pdf_sha,
        })
    return rows


def _parse_gxeng24_mineru_table(md_path: pathlib.Path, pdf_rel: str, pdf_sha: str) -> list[dict[str, Any]]:
    """Parse 表 1.1 2024 届毕业生各专业人数分布一览表 (39 majors) from 广西工程职业学院 2024 MinerU markdown."""
    txt = md_path.read_text(encoding="utf-8", errors="ignore")
    # Table precedes "表 1.1 2024 届毕业生各专业人数分布一览表"
    m = re.search(r"(<table><tr><td>序号</td><td>院系名称</td><td>专业</td>[\s\S]*?</table>)", txt)
    if not m:
        return []
    rows: list[dict[str, Any]] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", m.group(1), flags=re.S):
        cells = [_strip_tags(td) for td in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S)]
        if len(cells) < 5 or not re.fullmatch(r"\d{1,3}", cells[0]):
            continue
        # Rows with rowspan on 院系名称 have 6 cells; continuation rows have 5 cells
        if len(cells) >= 6:
            raw_m, g_s, p_s, r_s = cells[2], cells[3], cells[4], cells[5]
        else:
            raw_m, g_s, p_s, r_s = cells[1], cells[2], cells[3], cells[4]
        if any(k in raw_m for k in ("合计", "总计", "小计", "专业")):
            continue
        major, _ = _clean_major_name(raw_m)
        if not major or not _is_valid_major(major):
            continue
        try:
            grads = int(re.sub(r"[^\d]", "", g_s))
            rm = re.search(r"(\d+(?:\.\d+)?)\s*%?", r_s)
            rate = round(float(rm.group(1)) / 100.0, 4) if rm else round(int(p_s) / grads, 4)
        except Exception:
            continue
        if grads <= 0 or not (0.0 <= rate <= 1.0):
            continue
        rows.append({
            "uni_name_cn": "广西工程职业学院",
            "cohort_year": 2024,
            "degree_level": "专科",
            "major_name_cn": major,
            "major_graduates": grads,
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
    t1_before = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}

    url_by_file: dict[str, str] = {}
    mf = UNPACKED_FILES.parent / "manifest.jsonl"
    if mf.exists():
        for ln in mf.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                if o.get("local_file") and o.get("source_url"):
                    url_by_file[o["local_file"]] = o["source_url"]

    staged_by_bucket: dict[str, list[pathlib.Path]] = {
        "2018_2023_pdf": [],
        "2024_pdf": [],
        "2025_pdf": [],
        "other": [],
    }
    staged_names: set[str] = set()

    def _stage(fname: str, yr: int) -> tuple[pathlib.Path, str, str]:
        src = UNPACKED_FILES / fname
        if not src.exists():
            raise FileNotFoundError(f"Missing unpacked file: {src}")
        dst = ARCHIVE_DIR / fname
        if not dst.exists():
            shutil.copy2(src, dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        if fname not in staged_names:
            staged_names.add(fname)
            if dst.suffix.lower() != ".pdf":
                staged_by_bucket["other"].append(dst)
            elif yr <= 2023:
                staged_by_bucket["2018_2023_pdf"].append(dst)
            elif yr == 2024:
                staged_by_bucket["2024_pdf"].append(dst)
            else:
                staged_by_bucket["2025_pdf"].append(dst)
        return dst, rel, sha

    added_t1 = 0
    upgraded_t2 = 0
    filled_t1 = 0
    pdf_jobs: list[tuple[str, int, pathlib.Path]] = []
    voc2425_upserts: list[dict[str, Any]] = []

    for uni, yr, dest, grads, fs, inc, fname, method, ev in VERBATIM_BATCH3B_ROWS:
        dst, rel, sha = _stage(fname, yr)
        surl = url_by_file.get(fname, "")
        rinfo = reg.get(uni, {})
        ex = by_key.get((uni, yr))
        if dst.suffix.lower() == ".pdf":
            pdf_jobs.append((uni, yr, dst))
        if ex is None:
            rec = {
                "uni_name_cn": uni,
                "uni_tier": rinfo.get("uni_tier", "Vocational_College_Public"),
                "province": rinfo.get("province", ""),
                "cohort_year": yr,
                "dest_rate": dest,
                "total_graduates": grads,
                "further_study_rate": fs,
                "monthly_income_rmb": inc,
                "extraction_method": method,
                "source_url": surl,
                "local_archive": rel,
                "sha256": sha,
                "audit_evidence": ev,
            }
            panel.append(rec)
            by_key[(uni, yr)] = rec
            added_t1 += 1
        else:
            was_t1 = is_t1(ex.get("extraction_method", ""))
            was_none = ex.get("dest_rate") is None
            ex["dest_rate"] = dest
            if grads is not None:
                ex["total_graduates"] = grads
            if fs is not None:
                ex["further_study_rate"] = fs
            if inc is not None:
                ex["monthly_income_rmb"] = inc
            if not was_t1 or was_none:
                ex["extraction_method"] = method
            if surl:
                ex["source_url"] = surl
            ex["local_archive"] = rel
            ex["sha256"] = sha
            ex["audit_evidence"] = ev
            if not was_t1:
                upgraded_t2 += 1
            elif was_none:
                filled_t1 += 1
            rec = ex

        if yr in (2024, 2025):
            voc2425_upserts.append({
                "uni_name_cn": uni,
                "uni_tier": rec.get("uni_tier", rinfo.get("uni_tier", "Vocational_College_Public")),
                "province": rec.get("province", rinfo.get("province", "")),
                "cohort_year": yr,
                "total_graduates": rec.get("total_graduates"),
                "dest_rate": rec.get("dest_rate"),
                "further_study_rate": rec.get("further_study_rate"),
                "monthly_income_rmb": rec.get("monthly_income_rmb"),
                "source_url": rec.get("source_url", surl),
                "sha256": sha,
                "local_archive": rel,
                "extraction_method": rec.get("extraction_method", method),
                "audit_note": ev[:180],
            })

    # Stage companion official files
    for cfn, cyr in COMPANION_FILES:
        if (UNPACKED_FILES / cfn).exists():
            _stage(cfn, cyr)

    t1_after = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    broken_zero_t1 = sorted(t1_after - t1_before)

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1 MASTER PANEL DONE] added_t1={added_t1} | upgraded_t2_to_t1={upgraded_t2} | "
        f"filled_t1={filled_t1} | ZERO_T1_BROKEN={len(broken_zero_t1)} {broken_zero_t1} | total_rows={len(panel)}",
        flush=True,
    )

    # --- STEP 2: Sync Vocational 2024-2025 Metrics Table ---
    voc_df = pd.read_parquet(VOC_PQ)
    upsert_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in voc2425_upserts}
    keep_mask = [
        (u, int(y)) not in upsert_keys
        for u, y in zip(voc_df["uni_name_cn"], voc_df["cohort_year"])
    ]
    voc_kept = voc_df[keep_mask].copy()
    add_voc = pd.DataFrame(voc2425_upserts)
    for col in voc_df.columns:
        if col not in add_voc.columns:
            add_voc[col] = None
    voc_merged = pd.concat([voc_kept, add_voc[voc_df.columns]], ignore_index=True)
    voc_merged = voc_merged.sort_values(["cohort_year", "uni_name_cn"]).reset_index(drop=True)
    voc_merged.to_parquet(VOC_PQ, index=False)
    voc_merged.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(
        f"[STEP 2 VOC 2024-2025 SYNC DONE] upserted={len(voc2425_upserts)} -> "
        f"voc_total={len(voc_merged)} ({voc_merged['cohort_year'].value_counts().to_dict()})",
        flush=True,
    )

    # --- STEP 3: Extract & clean new P1 School x Major x Year rows ---
    p1_df = pd.read_parquet(OUT_PQ)
    existing_sy = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int)))
    existing_keys = set(
        zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int), p1_df["degree_level"], p1_df["major_name_cn"])
    )

    raw_new_p1: list[dict[str, Any]] = []
    seen_sy: set[tuple[str, int]] = set()
    # Skip MinerU scanned PDFs for pdftotext parser (we use clean MinerU HTML tables below)
    mineru_sy = {("广州东华职业学院", 2025), ("广西工程职业学院", 2024)}
    for uni, yr, fp in pdf_jobs:
        if (uni, yr) in existing_sy or (uni, yr) in seen_sy or (uni, yr) in mineru_sy:
            continue
        seen_sy.add((uni, yr))
        extracted = _parse_single_pdf((str(fp), uni, yr))
        for rec in extracted:
            if _is_valid_major(rec["major_name_cn"]):
                rec["degree_level"] = "专科"
                rec["source_pdf"] = str(fp.relative_to(ROOT))
                raw_new_p1.append(rec)

    # Dedicated clean parsers for MinerU VLM HTML tables
    dh25_md = ROOT / "data/campaign_l/l4/mineru_md/56595c27_广州东华职业学院_2025_091ffbab.pdf.md"
    dh25_pdf = ARCHIVE_DIR / "广州东华职业学院_2025_091ffbab.pdf"
    if dh25_md.exists() and dh25_pdf.exists() and ("广州东华职业学院", 2025) not in existing_sy:
        raw_new_p1.extend(_parse_donghua25_mineru_table(dh25_md, str(dh25_pdf.relative_to(ROOT)), _sha256(dh25_pdf)))

    gx24_md = ROOT / "data/campaign_l/l4/mineru_md/56595c27_广西工程职业学院_2024_26c08ca8.pdf.md"
    gx24_pdf = ARCHIVE_DIR / "广西工程职业学院_2024_26c08ca8.pdf"
    if gx24_md.exists() and gx24_pdf.exists() and ("广西工程职业学院", 2024) not in existing_sy:
        raw_new_p1.extend(_parse_gxeng24_mineru_table(gx24_md, str(gx24_pdf.relative_to(ROOT)), _sha256(gx24_pdf)))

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
        r["uni_tier"] = rm.get("uni_tier", "Vocational_College_Public")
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
        assert merged_p1["major_dest_rate"].between(0.0, 1.0).all()
        assert merged_p1["major_further_study_rate"].dropna().between(0.0, 1.0).all()
        merged_p1.to_parquet(OUT_PQ, index=False)
        merged_p1.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")
        print(
            f"[STEP 3 P1 MAJOR PANEL DONE] +{len(clean_add)} rows across "
            f"+{len(p1_sy_added)} school-years -> total={len(merged_p1)} rows | "
            f"{merged_p1.groupby(['uni_name_cn','cohort_year']).ngroups} school-years | "
            f"{merged_p1['uni_name_cn'].nunique()} unis",
            flush=True,
        )
        for sy, mlist in sorted(p1_sy_added.items()):
            print(f"  [P1 AUDIT] {sy} ({len(mlist)}): {mlist}", flush=True)
    else:
        print("[STEP 3 P1 MAJOR PANEL] +0 new rows", flush=True)

    # --- STEP 4: Lossless Google Drive Archival ---
    import campaign_j3_provenance_and_archive as j3mod

    z_dir = ROOT / "data" / "campaign_ah_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}

    p_hist = sorted(staged_by_bucket["2018_2023_pdf"], key=lambda p: p.name)
    p24 = sorted(staged_by_bucket["2024_pdf"], key=lambda p: p.name)
    p25 = sorted(staged_by_bucket["2025_pdf"], key=lambda p: p.name)
    oth = sorted(staged_by_bucket["other"], key=lambda p: p.name)
    if p_hist:
        _pack_upload_group(p_hist, "campaign_ah_offline_b3b_voc2018_2023_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if p24:
        _pack_upload_group(p24, "campaign_ah_offline_b3b_voc2024_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if p25:
        _pack_upload_group(p25, "campaign_ah_offline_b3b_voc2025_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    if oth:
        _pack_upload_group(oth, "campaign_ah_offline_b3b_voc_htmls", "files", DRIVE_VOC_2025, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(
        f"[STEP 4 DRIVE ARCHIVE DONE] hist={len(p_hist)} voc2024={len(p24)} voc2025_2026={len(p25)} "
        f"other={len(oth)} -> {m_path}",
        flush=True,
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
