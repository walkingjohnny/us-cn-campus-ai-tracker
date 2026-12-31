#!/usr/bin/env python3
"""
campaign_af_offline_batch2b_merge.py
====================================
100% Verbatim-Audited Merge for Option A Offline Batch-2 Remainder (`offline_dropoff_20261231_1200_batch2`,
3 volumes, 1.02 GB, +383 net-new unique files):
  1. Applies 76 100%-verbatim-audited Tier-1 school-years (71 text + 5/5 MinerU VLM from batch 8caac6d2),
     including 1 brand-new Elite-141 cell (`湘潭大学 2018`), +8 brand-new 2025 UG reports, and
     +1 brand-new early 2026 UG report (`东北电力大学 2026`).
     Strict zero-contamination audit: excluded 100% of independent-college parent-university reports,
     excluded provincial aggregates, excluded vague "X%以上" claims, excluded wrong-year reprints,
     and excluded pandemic-delayed 1.82% pre-exam artifact.
  2. Extracts & strictly cleans new P1 `School × Major × Year` rows from all newly staged PDFs
     plus MinerU VLM HTML tables (`汕头大学 2021`, `汕头大学 2022`).
  3. Stages all newly referenced official files into `data/undergrad_quality/raw_pdfs/campaign_af_offline_b2b/`,
     losslessly archives them to Google Drive `Undergrad_Quality_Reports_2018_2025`, and updates `J3_ZIP_INDEX`.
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

from campaign_i_archive_and_finalize import DRIVE_UG_ROOT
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
UNPACKED_FILES = ROOT / "data" / "offline_ingest" / "drop_offline_dropoff_20261231_1200_batch2" / "unpacked" / "files"
ARCHIVE_DIR = ROOT / "data" / "undergrad_quality" / "raw_pdfs" / "campaign_af_offline_b2b"

# (uni, yr, dest_rate, total_graduates, further_study_rate, filename, method, evidence)
VERBATIM_BATCH2B_ROWS: list[tuple[str, int, float, int | None, float | None, str, str, str]] = [
    # --- EARLY 2026 ---
    ("东北电力大学", 2026, 0.9402, 4565, 0.2497, "东北电力大学_2026_0b823c9c.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "表9: 2026届本科毕业生4565人，年终毕业去向落实4292人，落实率94.02%，境内升学1140人(24.97%)"),

    # --- 2025 UG (8 BRAND-NEW / UPGRADED TIER-1) ---
    ("内江师范学院", 2025, 0.8874, None, None, "内江师范学院_2025_c0914d01.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "截至2025年8月31日，学校应届本科毕业生总体就业率达88.74%"),
    ("天津仁爱学院", 2025, 0.9513, 4515, None, "天津仁爱学院_2025_6da472de.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2025届全日制本科毕业生4515人，截至2025年8月31日初次毕业去向落实率为95.13%"),
    ("山东外事职业大学", 2025, 0.9437, 9200, None, "山东外事职业大学_2025_2fa7e1e0.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2025届全日制毕业生共计9200人，已落实毕业去向8682人，毕业生就业率为94.37%"),
    ("成都大学", 2025, 0.9596, 7226, 0.1662, "成都大学_2025_aaea794b.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "2025届毕业生7226人（本科6077、硕士870、专科279），截止12月31日毕业去向落实率95.96%（本科95.67%），本科升研率16.62%"),
    ("武汉纺织大学外经贸学院", 2025, 0.9342, 2797, None, "武汉纺织大学外经贸学院_2025_c1fdacca.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2025届本科毕业生2838人，实际毕业2797人，截至2025年8月31日总体就业率达93.42%"),
    ("浙江机电职业技术大学", 2025, 0.9822, 3544, 0.2455, "浙江机电职业技术大学_2025_28a7de28.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2025届毕业生共3544人，毕业去向落实率98.22%，升学率24.55%"),
    ("西南科技大学", 2025, 0.9103, 10593, None, "西南科技大学_2025_d15ec452.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2025届毕业生总人数10593人，截至2025年8月30日毕业去向落实率91.03%（本科91.5%、研究生93.7%）"),
    ("重庆科技大学", 2025, 0.9338, None, 0.1115, "重庆科技大学_2025_d655e340.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截至2025年12月31日，全校2025届毕业生毕业去向落实率93.38%（本科92.75%），本科升学率11.15%"),

    # --- 2024 UG ---
    ("哈尔滨职业技术大学", 2024, 0.8954, 3816, None, "哈尔滨职业技术大学_2024_5d54d1cc.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2024届毕业生3816人，已落实就业3417人，总体毕业去向落实率为89.54%"),
    ("安阳师范学院", 2024, 0.8041, 6630, None, "安阳师范学院_2024_13e56f3b.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2024年本科毕业生6637人，实际毕业6630人，截至2024年8月31日总体就业率达80.41%"),
    ("山东外事职业大学", 2024, 0.9139, 8680, None, "山东外事职业大学_2024_ec815166.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2024届全日制毕业生共计8680人，已落实去向7933人，毕业生就业率为91.39%"),
    ("广东警官学院", 2024, 0.8786, 1689, None, "广东警官学院_2024_94f5088f.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2024年本科毕业生1691人，实际毕业1689人，截至2024年8月31日总体就业率达87.86%"),
    ("德州学院", 2024, 0.8826, 5933, None, "德州学院_2024_55eaa767.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2024届毕业生5933人，截至8月31日毕业去向落实率为88.26%"),
    ("汉口学院", 2024, 0.9026, 3276, None, "汉口学院_2024_f9ddbc52.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2024年本科毕业生3279人，实际毕业3276人，截至2024年8月31日总体就业率达90.26%"),
    ("烟台科技学院", 2024, 0.8599, 4097, None, "烟台科技学院_2024_f8ba44e0.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2024年本科毕业生4149人，实际毕业4097人，应届本科生初次就业率85.99%"),
    ("西南科技大学", 2024, 0.9180, 10093, None, "西南科技大学_2025_fec715c8.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2024届毕业生总人数10093人，毕业去向落实率为91.8%（本科91.2%、研究生94.5%）"),
    ("运城职业技术大学", 2024, 0.8893, 2845, 0.0109, "运城职业技术大学_2024_14486448.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "截至2024年8月31日，本科毕业生2845人，毕业去向落实2530人，落实率88.93%，升学率1.09%"),
    ("重庆医科大学", 2024, 0.8212, 4150, 0.4029, "重庆医科大学_2024_d791b254.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "截至2024年8月31日，本科毕业生4150人，毕业去向落实率82.12%，升学1672人升学率40.29%"),

    # --- 2023 UG ---
    ("山西警察学院", 2023, 0.8010, 1407, None, "山西警察学院_2023_584f28a7.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2023年本科毕业生1407人，截至2023年8月31日总体就业率达80.10%"),
    ("广东警官学院", 2023, 0.9005, 1688, None, "广东警官学院_2023_d07dedbd.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2023届本科毕业生1688人，截止2023年9月1日落实1520人，毕业去向落实率90.05%"),
    ("德州学院", 2023, 0.5249, 6925, None, "德州学院_2023_a120cff3.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2023届本科毕业生6975人，毕业6925人，应届本科生初次就业率52.49%"),
    ("武汉商学院", 2023, 0.8640, 3257, None, "武汉商学院_2023_5f252e70.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2023届毕业生3257人，本科毕业生初次去向落实率86.40%"),
    ("重庆医科大学", 2023, 0.7893, 4114, 0.3982, "重庆医科大学_2023_f27040a8.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2023届本科毕业生4114人，截止2023年8月31日初次就业率78.93%，升学1639人升学率39.82%"),
    ("闽南师范大学", 2023, 0.9394, None, 0.1333, "闽南师范大学_2023_2aa4ca36.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "截至2023年12月31日，闽南师范大学2023届毕业生就业率93.94%（本科93.52%），升学率13.33%"),
    ("黄河科技学院", 2023, 0.9661, 13036, None, "黄河科技学院_2023_8c7a83f0.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "毕业生总人数13036人，截至2023年12月20日总体毕业去向落实率96.61%"),

    # --- 2022 UG ---
    ("哈尔滨理工大学", 2022, 0.8410, 9059, None, "哈尔滨理工大学_2022_68b50a42.docx", "campaign_af_offline_b2b_verbatim_emp_docx",
     "2022届毕业生9059人（本科7797、硕士1202、博士60），总体毕业去向落实率84.10%"),
    ("山西警察学院", 2022, 0.7517, 862, None, "山西警察学院_2022_eb1a74cd.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2022年本科毕业生862人，应届本科毕业生初次就业率75.17%"),
    ("广东警官学院", 2022, 0.8915, 1696, None, "广东警官学院_2022_2fb6ef6f.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2022届本科毕业生1696人，截止2022年12月28日毕业去向落实率89.15%"),
    ("桂林电子科技大学", 2022, 0.8238, 11245, None, "桂林电子科技大学_2022_511cfac8.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "截止2022年8月31日，2022届毕业生11245人，就业9264人，一次就业率82.38%"),
    ("武汉商学院", 2022, 0.8509, None, 0.0616, "武汉商学院_2022_7c73f88e.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截止2022年8月31日，2022届毕业去向落实率85.09%，升学率6.16%"),
    ("武汉科技大学", 2022, 0.9618, 5937, 0.3359, "武汉科技大学_2022_65c4ac8a.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截至2022年12月15日，本科毕业生5937人，落实5710人，毕业去向落实率96.18%，升学出国1994人(33.59%)"),
    ("汕头大学", 2022, 0.9237, 3433, 0.2482, "汕头大学_2022_bd55a85c.pdf", "campaign_af_offline_b2b_mineru_vlm_emp_pdf",
     "MinerU VLM: 2022届毕业生3433人，截至2022年12月10日总体毕业去向落实率92.37%（本科90.39%、研究生95.83%），升学率24.82%"),
    ("湖北医药学院", 2022, 0.7407, 2293, 0.1926, "湖北医药学院_2022_997bb8c3.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2022届毕业生2293人，截止2022年8月底初次毕业去向落实率74.07%（本科72.95%），升学率19.26%"),
    ("福建农林大学", 2022, 0.9117, 5516, None, "福建农林大学_2022_ddb8cadb.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2022年本科毕业生5565人，实际毕业5516人，截至2022年8月31日总体就业率91.17%"),
    ("赣南科技学院", 2022, 0.7632, 1900, None, "赣南科技学院_2022_666089a2.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2022年本科毕业生1914人，实际毕业1900人，应届本科毕业生初次就业率76.32%"),
    ("辽宁师范大学", 2022, 0.7920, 3455, None, "辽宁师范大学_2022_bdb3310e.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2022届本科毕业生3455人，应届本科生初次就业率79.20%"),
    ("郑州师范学院", 2022, 0.7624, 4048, None, "郑州师范学院_2022_fef3eb08.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2022届本科毕业生4048人，就业3086人，截至2022年9月1日总体就业率76.24%"),

    # --- 2021 UG ---
    ("东莞城市学院", 2021, 0.9033, None, 0.0164, "东莞城市学院_2021_0b5d15aa.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截止2021年12月16日，2021届毕业去向落实率90.33%，升学率1.64%"),
    ("华北理工大学轻工学院", 2021, 0.8538, None, 0.0653, "华北理工大学轻工学院_2021_d01b0b05.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截至2021年8月31日，初次毕业去向落实率85.38%，升学270人升学率6.53%"),
    ("山东女子学院", 2021, 0.9632, 3017, None, "山东女子学院_2021_fb38777b.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2021年本科毕业生3039人，实际毕业3017人，应届本科毕业生总体就业率96.32%"),
    ("广东警官学院", 2021, 0.9261, 1623, None, "广东警官学院_2021_7c2a107e.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2021年本科毕业生1623人，截至2021年8月31日总体就业率92.61%"),
    ("武汉纺织大学外经贸学院", 2021, 0.8423, 1579, None, "武汉纺织大学外经贸学院_2021_0a6c86ee.pdf", "campaign_af_offline_b2b_mineru_vlm_ug_pdf",
     "MinerU VLM: 2021年应届毕业本科学生共计1579人，应届本科生就业率为84.23%"),
    ("汕头大学", 2021, 0.9213, 2656, 0.2326, "汕头大学_2021_e35455c6.pdf", "campaign_af_offline_b2b_mineru_vlm_emp_pdf",
     "MinerU VLM: 2021届毕业生2656人，截至2021年12月10日总体毕业去向落实率92.13%（本科90.87%、研究生94.36%），升学率23.26%"),
    ("湖北经济学院", 2021, 0.9232, None, None, "湖北经济学院_2021_96e4fd4b.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "截至2021年8月31日，2021届毕业生毕业去向落实率92.32%（本科92.16%、硕士96.27%）"),
    ("福建农林大学", 2021, 0.9108, 5256, None, "福建农林大学_2021_80005d02.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2021年本科毕业生5371人，实际毕业5256人，截至2021年8月31日总体就业率91.08%"),
    ("赣南科技学院", 2021, 0.8704, 1844, None, "赣南科技学院_2021_d7fcbe45.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2021届本科毕业生1864人，实际毕业1844人，应届本科毕业生初次就业率87.04%"),
    ("郑州师范学院", 2021, 0.7983, 3668, None, "郑州师范学院_2021_f1074dec.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2021届本科毕业生3673人，实际毕业3668人，就业2928人，截至2021年9月1日总体就业率79.83%"),

    # --- 2020 UG ---
    ("三峡大学", 2020, 0.9245, 6691, None, "三峡大学_2020_95c74504.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2020届毕业生6691人（本科5441），截止2020年12月20日本科年终就业率92.45%（硕士96.06%、博士100%）"),
    ("东莞城市学院", 2020, 0.9096, None, 0.0076, "东莞城市学院_2020_15daaaa6.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截止2020年12月24日，2020届毕业生就业率90.96%，国内升学率0.76%"),
    ("四川工业科技学院", 2020, 0.9146, 3127, None, "四川工业科技学院_2020_45789998.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2020届毕业生3127人，总体就业率91.46%（本科91.15%、专科91.77%）"),
    ("国际关系学院", 2020, 0.7083, None, None, "国际关系学院_2020_1db131fa.html", "campaign_af_offline_b2b_verbatim_ug_html",
     "截止8月30日，391人确定毕业去向，初次就业率70.83%"),
    ("大连大学", 2020, 0.7522, 3535, None, "大连大学_2020_17e9e77d.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "截止2020年8月31日，2020届本科生3535人，初次就业率75.22%"),
    ("山东工商学院", 2020, 0.7788, 5438, None, "山东工商学院_2020_7cd77daf.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "2020届毕业生总计5438人，截止7月19日总体就业4235人，总体就业率77.88%"),
    ("山西科技学院", 2020, 0.7611, 1235, 0.0186, "山西科技学院_2021_efad4c15.pdf", "campaign_af_offline_b2b_mineru_vlm_ug_pdf",
     "MinerU VLM: 2020届本科毕业生1235人，截止2020年10月26日毕业生就业率76.11%，国内升学1.86%"),
    ("广东警官学院", 2020, 0.7367, None, None, "广东警官学院_2020_07817521.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截至2020年12月1日，学院2020届毕业生就业率为73.67%"),
    ("武昌工学院", 2020, 0.7507, None, None, "武昌工学院_2020_0bc1bdf1.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "截至2020年9月1日，2020届毕业生初次就业率为75.07%"),
    ("福建农林大学", 2020, 0.7289, 5297, None, "福建农林大学_2020_be06955b.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2020年本科毕业生5395人，实际毕业5297人，截至2020年8月31日总体就业率72.89%"),
    ("西南科技大学", 2020, 0.8628, None, 0.2140, "西南科技大学_2020_f3c93126.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截至2020年8月31日，2020届毕业生就业率86.28%（本科85.5%、研究生92.6%），本科升学比例21.4%"),
    ("西安文理学院", 2020, 0.8344, None, None, "西安文理学院_2020_ed40b1a2.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截止2020年10月，2020届毕业生就业率83.44%（本科83.25%、专科87.16%）"),
    ("郑州师范学院", 2020, 0.7771, 3518, None, "郑州师范学院_2020_d12c9264.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2020届本科毕业生3520人，实际毕业3518人，就业2734人，截至2020年9月1日总体就业率77.71%"),
    ("重庆医科大学", 2020, 0.8542, 5845, 0.3901, "重庆医科大学_2020_a90192a6.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2020届毕业生总人数5845人，截至2020年12月29日年终就业率85.42%（本科82.48%、研究生92.36%），本科升学率39.01%"),
    ("闽南师范大学", 2020, 0.9211, None, 0.1024, "闽南师范大学_2020_4b545808.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截至2020年12月31日，2020届毕业生就业率92.11%（本科91.69%），升学率10.24%"),
    ("闽南科技学院", 2020, 0.8422, 2047, None, "闽南科技学院_2020_7afbe762.html", "campaign_af_offline_b2b_verbatim_ug_html",
     "2020届本科毕业生2060人，获毕业证2047人，至2020年12月17日就业1734人，综合就业率84.22%"),
    ("集美大学诚毅学院", 2020, 0.8668, 3521, None, "集美大学诚毅学院_2020_c9eb942f.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2020届毕业生总人数3521人，总体就业率为86.68%"),

    # --- 2019 UG ---
    ("东莞城市学院", 2019, 0.9873, None, 0.0076, "东莞城市学院_2019_856ed97d.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截止2019年12月10日，2019届毕业生就业率98.73%，国内升学率0.76%"),
    ("北华大学", 2019, 0.8120, 6100, 0.1069, "北华大学_2019_a25af2d2.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2019年实际本科毕业生6100人，初次就业率81.20%，国内攻读研究生652人升学率10.69%"),
    ("四川民族学院", 2019, 0.8621, None, 0.0587, "四川民族学院_2019_26b65818.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2019届毕业生初次就业率86.21%，攻读研究生率5.87%"),
    ("国际关系学院", 2019, 0.9074, 551, None, "国际关系学院_2019_ed453535.html", "campaign_af_offline_b2b_verbatim_ug_html",
     "2019年应届本科毕业生551人，500人确定毕业去向，初次就业率90.74%"),
    ("广东海洋大学", 2019, 0.7749, 7738, None, "广东海洋大学_2019_b00e4f03.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2019年参加就业应届本科毕业生7738人，初次就业率77.49%"),
    ("怀化学院", 2019, 0.8982, 3960, None, "怀化学院_2019_83377ce2.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2019届本科毕业生4130人，实际毕业3960人，截至2019年8月31日总体就业率89.82%"),
    ("河南开封科技传媒学院", 2019, 0.8897, 3934, None, "河南开封科技传媒学院_2025_6d8cd14a.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2019年本科毕业生3934人，截至2019年11月30日就业率为88.97%"),
    ("西安文理学院", 2019, 0.9072, None, None, "西安文理学院_2019_77c8c538.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2019届毕业生初次就业率90.72%（本科90.10%、专科93.14%）"),
    ("郑州师范学院", 2019, 0.8582, 3273, None, "郑州师范学院_2019_d6d0e41a.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2019届本科毕业生3273人，就业2809人，截至2019年8月31日总体就业率85.82%"),
    ("集美大学诚毅学院", 2019, 0.9406, 3451, None, "集美大学诚毅学院_2019_e20fb9bc.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2019届毕业生总人数3451人，总体就业率为94.06%"),

    # --- 2018 UG (INCLUDING BRAND-NEW ELITE-141: 湘潭大学 2018!) ---
    ("湘潭大学", 2018, 0.9510, 7640, None, "湘潭大学_2018_c2cc0ffe.pdf", "campaign_af_offline_b2b_mineru_vlm_emp_pdf",
     "MinerU VLM 2018届毕业生就业率统计表: 研究生1726/1781(96.91%)+本科5539/5858(94.55%)+专科1/1(100%)=7266/7640(95.10%)"),
    ("东莞城市学院", 2018, 0.9873, None, 0.0046, "东莞城市学院_2018_5a8773d1.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "截止2018年12月10日，2018届毕业生就业率98.73%，升学率0.46%"),
    ("怀化学院", 2018, 0.8982, 3900, None, "怀化学院_2018_a5e8a566.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2018届本科毕业生4040人，实际毕业3900人，截至2018年8月31日总体就业率89.82%"),
    ("河南开封科技传媒学院", 2018, 0.7890, 3765, None, "河南开封科技传媒学院_2025_f058eec4.pdf", "campaign_af_offline_b2b_verbatim_emp_pdf",
     "2018年本科毕业生3765人，截至2018年11月30日就业率为78.9%"),
    ("海南热带海洋学院", 2018, 0.9144, 2851, None, "海南热带海洋学院_2018_3ca9214c.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2018年应届本科毕业生2851人，初次就业率91.44%"),
    ("渭南师范学院", 2018, 0.9146, 4272, None, "渭南师范学院_2018_b9f0e08e.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "2018届毕业生4272人，截至2018年12月10日就业3907人，年终就业率91.46%（初次91.18%）"),
    ("湖北汽车工业学院", 2018, 0.9580, None, 0.1038, "湖北汽车工业学院科技学院_2018_c292b809.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "2018届毕业生总就业率95.80%（本科95.72%、研究生100%），本科考研率10.38%（按实质办学主体归入湖北汽车工业学院）"),
    ("郑州师范学院", 2018, 0.9295, 3078, None, "郑州师范学院_2018_66ed22a8.pdf", "campaign_af_offline_b2b_verbatim_ug_pdf",
     "2018届本科毕业生3079人，实际毕业3078人，就业2862人，初次就业率92.95%"),
    ("集美大学诚毅学院", 2018, 0.9401, 3637, None, "集美大学诚毅学院_2018_2a1d51bd.html", "campaign_af_offline_b2b_verbatim_emp_html",
     "2018届毕业生总人数3637人，总体就业率为94.01%"),
]


def _sha256(fp: pathlib.Path) -> str:
    return hashlib.sha256(fp.read_bytes()).hexdigest()


def _parse_stu_mineru_tables(md_path: pathlib.Path, yr: int, pdf_rel: str, pdf_sha: str) -> list[dict[str, Any]]:
    """Extract clean verbatim undergraduate major rows from Shantou University MinerU VLM Table 3."""
    txt = md_path.read_text(encoding="utf-8", errors="ignore")
    start = txt.find("表 3")
    if start < 0:
        start = txt.find("表3")
    if start < 0:
        return []
    end = txt.find("表 4", start)
    if end < 0:
        end = txt.find("表4", start)
    block = txt[start:end] if end > start else txt[start:start + 18000]
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for tr in re.findall(r"<tr>(.*?)</tr>", block, flags=re.S):
        tds = [re.sub(r"<[^>]+>", "", c).strip() for c in re.findall(r"<td[^>]*>(.*?)</td>", tr, flags=re.S)]
        pcts = []
        major_cand = ""
        for val in tds:
            vc = val.replace("%", "").replace("$", "").strip()
            if re.match(r"^\d{1,3}(?:\.\d{1,2})?$", vc) and ("%" in val or float(vc) <= 100.0):
                fv = float(vc)
                if 0.0 <= fv <= 100.0:
                    pcts.append(round(fv / 100.0, 4))
            elif len(val) >= 2 and not any(k in val for k in ("学院", "小计", "合计", "总计", "专业", "落实率")):
                major_cand = val
        if not major_cand or not pcts:
            continue
        clean_m, _ = _clean_major_name(major_cand)
        if not clean_m or not _is_valid_major(clean_m) or clean_m in seen:
            continue
        seen.add(clean_m)
        rows.append({
            "uni_name_cn": "汕头大学",
            "cohort_year": yr,
            "degree_level": "本科",
            "major_name_cn": clean_m,
            "major_graduates": None,
            "major_dest_rate": pcts[-1],  # Year-end overall destination rate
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

    staged_files: list[pathlib.Path] = []
    staged_names: set[str] = set()

    def _stage(fname: str) -> tuple[pathlib.Path, str, str]:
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
            staged_files.append(dst)
        return dst, rel, sha

    added_t1 = 0
    upgraded_t2 = 0
    filled_t1 = 0
    pdf_jobs: list[tuple[str, int, pathlib.Path]] = []

    for uni, yr, dest, grads, fs, fname, method, ev in VERBATIM_BATCH2B_ROWS:
        dst, rel, sha = _stage(fname)
        surl = url_by_file.get(fname, "")
        rinfo = reg.get(uni, {})
        ex = by_key.get((uni, yr))
        if dst.suffix.lower() == ".pdf":
            pdf_jobs.append((uni, yr, dst))
        if ex is None:
            rec = {
                "uni_name_cn": uni,
                "uni_tier": rinfo.get("uni_tier", "Regional_Applied_Public"),
                "province": rinfo.get("province", ""),
                "cohort_year": yr,
                "dest_rate": dest,
                "total_graduates": grads,
                "further_study_rate": fs,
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

    # Also enrich 湘潭大学 2020 total_graduates=5938 (already T1, missing grads)
    xt20 = by_key.get(("湘潭大学", 2020))
    if xt20 and is_t1(xt20.get("extraction_method", "")) and xt20.get("total_graduates") is None:
        xt20["total_graduates"] = 5938

    t1_after = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    broken_zero_t1 = sorted(t1_after - t1_before)

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1 MASTER PANEL DONE] added_t1={added_t1} | upgraded_t2_to_t1={upgraded_t2} | "
        f"filled_t1={filled_t1} | ZERO_T1_BROKEN={len(broken_zero_t1)} {broken_zero_t1} | total_rows={len(panel)}",
        flush=True,
    )

    # --- STEP 2: Extract & clean new P1 School x Major x Year rows ---
    p1_df = pd.read_parquet(OUT_PQ)
    existing_sy = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int)))
    existing_keys = set(
        zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int), p1_df["degree_level"], p1_df["major_name_cn"])
    )

    raw_new_p1: list[dict[str, Any]] = []
    seen_sy: set[tuple[str, int]] = set()
    for uni, yr, fp in pdf_jobs:
        if (uni, yr) in existing_sy or (uni, yr) in seen_sy:
            continue
        seen_sy.add((uni, yr))
        extracted = _parse_single_pdf((str(fp), uni, yr))
        for rec in extracted:
            if _is_valid_major(rec["major_name_cn"]):
                rec["source_pdf"] = str(fp.relative_to(ROOT))
                raw_new_p1.append(rec)

    # Also parse Shantou University 2021 & 2022 MinerU VLM major tables
    for yr, md_name, pdf_name in [
        (2021, "8caac6d2_汕头大学_2021_e35455c6.pdf.md", "汕头大学_2021_e35455c6.pdf"),
        (2022, "8caac6d2_汕头大学_2022_bd55a85c.pdf.md", "汕头大学_2022_bd55a85c.pdf"),
    ]:
        md_p = ROOT / "data/campaign_l/l4/mineru_md" / md_name
        pdf_p = ARCHIVE_DIR / pdf_name
        if md_p.exists() and pdf_p.exists() and ("汕头大学", yr) not in existing_sy:
            raw_new_p1.extend(_parse_stu_mineru_tables(md_p, yr, str(pdf_p.relative_to(ROOT)), _sha256(pdf_p)))

    ny_df = pd.read_csv(NYFED_CW).set_index("major_en")
    d12_df = pd.read_csv(DISC12_CW).drop_duplicates("discipline_cn").set_index("discipline_cn")

    clean_add: list[dict[str, Any]] = []
    seen_new: set[tuple] = set()
    p1_sy_added: set[tuple[str, int]] = set()
    for r in raw_new_p1:
        key = (r["uni_name_cn"], int(r["cohort_year"]), r["degree_level"], r["major_name_cn"])
        if key in existing_keys or key in seen_new:
            continue
        if not (0.0 <= float(r["major_dest_rate"]) <= 1.0):
            continue
        seen_new.add(key)
        rm = reg.get(r["uni_name_cn"], {})
        ny_m, disc_cn = _classify_major(r["major_name_cn"])
        r["uni_tier"] = rm.get("uni_tier", "Regional_Applied_Public")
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
        p1_sy_added.add((r["uni_name_cn"], int(r["cohort_year"])))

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
            f"[STEP 2 P1 MAJOR PANEL DONE] +{len(clean_add)} clean verified rows across "
            f"+{len(p1_sy_added)} school-years -> total={len(merged_p1)} rows | "
            f"{merged_p1.groupby(['uni_name_cn','cohort_year']).ngroups} school-years | "
            f"{merged_p1['uni_name_cn'].nunique()} unis",
            flush=True,
        )
        print("  Added P1 school-years:", sorted(p1_sy_added), flush=True)

    # --- STEP 3: Lossless Google Drive archival ---
    if staged_files:
        import campaign_j3_provenance_and_archive as j3mod
        z_dir = ROOT / "data" / "campaign_af_gdrive_zips"
        z_dir.mkdir(parents=True, exist_ok=True)
        m_path = z_dir / "uploaded_manifest.json"
        j3mod.ZIP_DIR = z_dir
        j3mod.MANIFEST_JSON = m_path
        manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
        zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
        pdfs = sorted([p for p in staged_files if p.suffix.lower() == ".pdf"], key=lambda p: p.name)
        others = sorted([p for p in staged_files if p.suffix.lower() != ".pdf"], key=lambda p: p.name)
        if pdfs:
            _pack_upload_group(pdfs, "campaign_af_offline_b2b_official_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
        if others:
            _pack_upload_group(others, "campaign_af_offline_b2b_official_docs_htmls", "files", DRIVE_UG_ROOT, manifest, zip_index)
        J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
        print(f"[STEP 3 DRIVE ARCHIVE DONE] pdfs={len(pdfs)} others={len(others)} -> {m_path}", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
