#!/usr/bin/env python3
"""
campaign_ag_offline_batch3a_merge.py
====================================
100% Verbatim-Audited Merge for Option A Offline Batch-3A Vocational Dropoff
(`offline_dropoff_20261231_1319_batch3`, 3 volumes, 951.6 MB, +174 net-new unique files
from the first 400 vocational colleges in Batch 3):
  1. Applies 50 100%-verbatim-audited Tier-1 Vocational school-years
     (+1 Zero-T1 Vocational breakthrough `上海南湖职业技术学院`, +2 early 2026 releases,
      +27 VOC 2025 reports incl. MinerU VLM `山西同文职业技术学院 2025` batch `06e0b1a7`,
      and +21 VOC 2024 reports incl. 3 visually audited image-scorecard PDFs:
      `山东职业学院 2024`, `威海海洋职业学院 2024`, `上海出版印刷高等专科学校 2024`),
     plus enriches existing T1 `昆明冶金高等专科学校 2025` with verbatim `total_graduates=8624`
     and `further_study_rate=0.2644`.
     Strict zero-contamination audit: rejected vague "95%以上" claims (`四川财经 2025`),
     internship-rate false positives (`四川应用技术 2025`), provincial retention rates
     (`威海海洋 2024` prose), subgroup/gender rates (`安徽警官 2024` male rate, `内蒙古丰州 2024`
     priority-group rate), wrong-year prior-cohort quotes (`上海济光 2024`, `青岛工程 2024`,
     `昆明铁道 2025`), partner-company reports, and zero-rate qualitative MinerU PDFs (`青岛港湾 2025`).
  2. Syncs all 2024 & 2025 Vocational Tier-1 rows into
     `data/vocational_2024_2025/vocational_2024_2025_metrics.{parquet,csv}`.
  3. Extracts & strictly cleans new P1 `School × Major × Year` rows from all newly staged PDFs
     plus MinerU VLM HTML table (`山西同文职业技术学院 2025` 表2-4) and structured table
     (`内蒙古丰州职业学院 2025` 表3-2).
  4. Stages all newly referenced official files into
     `data/vocational_2024_2025/raw_pdfs/campaign_ag_offline_b3a/`, losslessly archives them
     to Google Drive (`DRIVE_VOC_2024` / `DRIVE_VOC_2025`), and updates `J3_ZIP_INDEX`.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import shutil
import subprocess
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
UNPACKED_FILES = ROOT / "data" / "offline_ingest" / "drop_offline_dropoff_20261231_1319_batch3" / "unpacked" / "files"
ARCHIVE_DIR = ROOT / "data" / "vocational_2024_2025" / "raw_pdfs" / "campaign_ag_offline_b3a"

# (uni, yr, dest_rate, total_graduates, further_study_rate, monthly_income_rmb, filename, method, evidence)
VERBATIM_BATCH3A_ROWS: list[tuple[str, int, float, int | None, float | None, float | None, str, str, str]] = [
    # --- EARLY 2026 OFFICIAL VOCATIONAL RELEASES (+2) ---
    ("山东胜利职业学院", 2026, 0.9170, None, None, None, "山东胜利职业学院_2026_4ad089c2.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "职业教育质量报告(2026年度,2026年12月): 2026届毕业生初次就业率91.7%"),
    ("自贡职业技术学院", 2026, 0.8809, 2595, 0.0867, None, "自贡职业技术学院_2026_28253ba9.html",
     "campaign_ag_offline_b3a_verbatim_voc_html",
     "2026届毕业生就业质量年度报告公示(2026-12-31): 2026届毕业生2595人，去向落实率88.09%，升学225人(8.67%)"),

    # --- 2025 VOCATIONAL TIER-1 OFFICIAL REPORTS (+27) ---
    ("上海南湖职业技术学院", 2025, 0.9702, 470, 0.0830, 5432.5, "上海南湖职业技术学院_2025_f0fbe879.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "表8/表9 2025届毕业生就业数据汇总: 合计470人，毕业去向落实456人(97.02%)，升学39人(8.30%)，平均起薪5432.5元"),
    ("上海济光职业技术学院", 2025, 0.9430, None, None, None, "上海济光职业技术学院_2025_fb910c98.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "职业教育质量报告(2025年度): 2025届毕业生就业率为94.3%，257名通过专升本考试被国内外高校录取"),
    ("内蒙古丰州职业学院", 2025, 0.9311, 479, 0.0793, None, "内蒙古丰州职业学院_2025_e2b2f2d5.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "表3-2/表3-3(内蒙古24365平台截至2025-11-30): 2025届毕业生479人，去向落实446人(93.11%)，专升本38人(7.93%)"),
    ("内蒙古化工职业学院", 2025, 0.9637, 3198, 0.1582, None, "内蒙古化工职业学院_2025_01a4c5e3.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "表1-2: 2025届毕业生3198人，截至2025年8月30日毕业去向落实率96.37%，升学506人(15.82%)"),
    ("内蒙古建筑职业技术学院", 2025, 0.9895, 3523, 0.1873, None, "内蒙古建筑职业技术学院_2025_b94caedd.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告: 应届毕业生3523人，毕业去向落实率达98.95%；专升本660人，升学率18.73%"),
    ("吉林工程职业学院", 2025, 0.8768, None, None, None, "吉林工程职业学院_2025_96643af2.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.45: 2025届毕业生毕业去向落实率达87.68%，留省就业1632人"),
    ("吉林电子信息职业技术学院", 2025, 0.9208, 4473, None, 4705.3, "吉林电子信息职业技术学院_2025_ca1754ba.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生4473人，截止8月31日毕业去向落实率92.08%，月收入4705.3元"),
    ("四川三河职业学院", 2025, 0.9430, 6896, 0.1671, 4255.0, "四川三河职业学院_2025_fabd9bdb.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生6896人，截至11月10日落实6522人，去向落实率94.3%，升本率16.71%，初始薪资4255元/月"),
    ("四川商务职业学院", 2025, 0.9502, 4422, 0.2372, 3654.0, "四川商务职业学院_2025_107ccd59.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生4422人，总体毕业去向落实率95.02%，升学1049人(23.72%)，平均税后月收入3654元"),
    ("太原幼儿师范高等专科学校", 2025, 0.8584, 2098, 0.2641, None, "太原幼儿师范高等专科学校_2025_d14b3ec0.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.49-50: 2025届毕业生2098人，截止6月30日落实1801人(85.84%)，专升本554人(26.41%)"),
    ("宁夏财经职业技术学院", 2025, 0.9303, 2053, None, 2819.0, "宁夏财经职业技术学院_2025_ec09c298.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告: 2025届高职毕业生2053人，截止9月去向落实率93.03%，2025届平均月收入2819元"),
    ("安徽国际商务职业学院", 2025, 0.9552, 3949, None, None, "安徽国际商务职业学院_2025_43aefbf1.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.33: 截至11月30日，2025届毕业生3949人中有3772人落实去向，毕业去向落实率95.52%"),
    ("山东医学高等专科学校", 2025, 0.9136, 7433, 0.3984, None, "山东医学高等专科学校_2025_17fa8734.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.22/p.162: 2025届毕业生7433人，年终去向落实率91.36%(初始状态平台88.2%)，本科录取2974人(39.84%)"),
    ("山东旅游职业学院", 2025, 0.9091, 3344, None, 4071.05, "山东旅游职业学院_2025_76447fd1.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告: 2025届毕业生3344人，全校总体就业率90.91%(3040人)，计分卡月收入4071.05元"),
    ("山东电力高等专科学校", 2025, 0.9624, 1356, None, None, "山东电力高等专科学校_2025_ae302c98.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.89: 2025届毕业生1356人，截至2025年12月31日落实1305人，就业去向落实率96.24%"),
    ("山东职业学院", 2025, 0.9675, 3719, 0.1842, None, "山东职业学院_2025_16271f67.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.29: 2025届毕业生3719人，毕业去向落实率96.75%，应届升入本科685人(18.42%)"),
    ("山东胜利职业学院", 2025, 0.9110, 2303, 0.1046, None, "山东胜利职业学院_2025_e2bb06f5.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.20: 2025届毕业生2303人，已落实2096人，去向落实率91.1%，专升本238人+留学3人(10.46%)"),
    ("山西同文职业技术学院", 2025, 0.8531, 2430, None, None, "山西同文职业技术学院_2025_2e449e75.pdf",
     "campaign_ag_offline_b3a_mineru_vlm_06e0b1a7",
     "MinerU VLM 表2-4(全国高校毕业生就业管理系统): 2025届毕业人数2430人，落实2073人，初次就业落实率85.31%"),
    ("山西水利职业技术学院", 2025, 0.9518, 4692, 0.1364, 4240.82, "山西水利职业技术学院_2025_39639257.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年毕业生就业质量年度报告: 2025届毕业生4692人，截至11月30日去向落实率95.18%，升学640人(13.64%)，月收入4240.82元"),
    ("山西警官职业学院", 2025, 0.8163, 849, 0.4499, None, "山西警官职业学院_2025_3e9442e7.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.73: 2025届毕业生849人，落实693人，毕业去向落实率81.63%，升学率44.99%(专升本382人)"),
    ("德宏职业学院", 2025, 0.9728, 4045, 0.1555, None, "德宏职业学院_2025_e1904505.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.12/表1-7: 2025届毕业生4045人，2025年终毕业去向落实率97.28%，升学629人(15.55%)"),
    ("昆明铁道职业技术学院", 2025, 0.9219, 2779, None, None, "昆明铁道职业技术学院_2025_b63e7690.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告1.6.2: 2025届2779名毕业生，截止8月31日落实2562人，初次毕业去向落实率92.19%"),
    ("莱芜职业技术学院", 2025, 0.9176, 4830, 0.1346, None, "莱芜职业技术学院_2025_f05f79cd.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告表1-2: 2025届应届毕业生4830人，去向落实率91.76%，升学649人(13.46%)"),
    ("蚌埠经济技术职业学院", 2025, 0.9138, 1439, 0.1015, None, "蚌埠经济技术职业学院_2024_d2d4ae6a.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025届毕业生就业质量年度报告表1-2: 2025届毕业生1439人，落实1315人(91.38%)，境内升学146人(10.15%)"),
    ("铜陵职业技术学院", 2025, 0.9491, 5497, None, None, "铜陵职业技术学院_2025_d407d224.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告2.5.3: 2025届5497名毕业生中已落实去向5217人，毕业去向落实率94.91%"),
    ("长春金融高等专科学校", 2025, 0.9729, 3214, None, 4312.0, "长春金融高等专科学校_2025_3b3b355c.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告: 截至2025年12月，2025届毕业生3214人，去向落实率97.29%，平均月收入4312.00元"),
    ("青岛工程职业学院", 2025, 0.9553, None, None, None, "青岛工程职业学院_2025_c47b8d7e.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告p.37/p.43: 2025届毕业生去向落实率95.53%(3402人落实就业)"),

    # --- 2024 VOCATIONAL TIER-1 OFFICIAL REPORTS (+21) ---
    ("上海南湖职业技术学院", 2024, 0.9653, 144, 0.1944, None, "上海南湖职业技术学院_2024_6b37233d.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告表4: 2024届毕业生144人，落实139人(96.53%)，升学28人(19.44%)"),
    ("上海出版印刷高等专科学校", 2024, 0.9979, 1871, 0.2731, 4255.0, "上海出版印刷高等专科学校_2024_13abff69.pdf",
     "campaign_ag_offline_b3a_visual_scorecard_pdf",
     "2024年度质量报告表1计分卡(p.183视觉核验): 2024年毕业生1871人，落实1867人(99.79%)，升学511人(27.31%)，月收入4255.00元"),
    ("上海旅游高等专科学校", 2024, 0.9487, 1189, 0.1892, None, "上海旅游高等专科学校_2024_9255c7a9.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024届毕业生就业质量报告表3: 截至2024年8月26日，毕业生1189人，落实1128人(94.87%)，升学225人(18.92%)"),
    ("上海济光职业技术学院", 2024, 0.9495, None, None, None, "上海济光职业技术学院_2024_c336407e.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告p.9: 2024届毕业生就业率为94.95%，371名通过专升本考试被国内外高校录取"),
    ("内蒙古丰州职业学院", 2024, 0.8666, 607, 0.0758, 3368.0, "内蒙古丰州职业学院_2024_0f18d7cf.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告表4-4/表4-1: 2024届高职毕业生607人，初次去向落实526人(86.66%)，专升本46人(7.58%)，2024年月收入3368元"),
    ("内蒙古化工职业学院", 2024, 0.9670, 3223, 0.1297, None, "内蒙古化工职业学院_2024_7e88f502.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告p.15(+2025年报表1-2): 截至2024年9月，2024届毕业生3223人，去向落实率96.70%，升学418人(12.97%)"),
    ("内蒙古建筑职业技术学院", 2024, 0.9855, 2680, None, None, "内蒙古建筑职业技术学院_2024_14ce1009.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告p.12: 2024届专科毕业生2680人，截至2024年8月31日落实2665人，总体毕业去向落实率98.55%"),
    ("四川财经职业学院", 2024, 0.9740, 2650, 0.3743, None, "四川财经职业学院_2024_74745ee8.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生2650人，落实2581人(97.40%)，升学992人(37.43%)"),
    ("天津公安警官职业学院", 2024, 0.9075, 1308, None, None, "天津公安警官职业学院_2024_93cd7046.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告p.25: 2024年应届毕业生1308名，落实毕业去向1187人，全体毕业生去向落实率90.75%"),
    ("威海海洋职业学院", 2024, 0.9220, 4383, 0.1104, 4960.40, "威海海洋职业学院_2024_e3651984.pdf",
     "campaign_ag_offline_b3a_visual_scorecard_pdf",
     "2024年度质量报告附表1计分卡(p.95视觉核验): 2024年毕业生4383人，落实4041人(92.20%)，升学484人(11.04%)，月收入4960.40元"),
    ("安徽卫生健康职业学院", 2024, 0.9447, 3111, 0.0485, None, "安徽卫生健康职业学院_2024_021cf3fd.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告: 2024届毕业生3111人，毕业去向落实率94.47%，专升本150人(4.82%)+境外留学1人(0.03%)=4.85%"),
    ("安徽警官职业学院", 2024, 0.8991, 3408, 0.2500, None, "安徽警官职业学院_2024_34f62cbb.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024届毕业生就业质量年度报告: 2024届毕业生3408人，截至8月31日落实3064人(89.91%)，升学852人(25.00%)"),
    ("山东旅游职业学院", 2024, 0.9117, 3294, 0.1396, None, "山东旅游职业学院_2024_86662f14.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告p.20: 2024届毕业生3294人，截止12月31日总体就业率91.17%(3003人)，升学460人(13.96%)"),
    ("山东电力高等专科学校", 2024, 0.9833, 1314, 0.2268, 4925.0, "山东电力高等专科学校_2025_9aecb91c.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告3.3.3/表1计分卡: 2024届毕业生1314人，截至12月31日落实1292人(98.33%)，升学298人(22.68%)，月收入4925.00元"),
    ("山东职业学院", 2024, 0.9706, 3433, 0.2118, 6700.0, "山东职业学院_2025_e0d9b3e0.pdf",
     "campaign_ag_offline_b3a_visual_scorecard_pdf",
     "2024年度质量报告表1计分卡(p.161视觉核验): 2024年毕业生3433人，落实3332人(97.06%)，升学727人(21.18%)，月收入6700.00元"),
    ("山西同文职业技术学院", 2024, 0.8597, 1739, None, None, "山西同文职业技术学院_2025_7756b9b7.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告表2-6: 截至2024年12月31日，2024届毕业人数1739人，落实1495人，总体就业率85.97%"),
    ("德宏职业学院", 2024, 0.9729, 3471, 0.2276, 3617.80, "德宏职业学院_2024_8eaf7980.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告表9-1计分卡: 2024届毕业生3471人，落实3377人(年终去向落实率97.29%)，升学790人(22.76%)，月收入3617.80元"),
    ("昆明铁道职业技术学院", 2024, 0.9717, 2086, 0.1213, None, "昆明铁道职业技术学院_2025_b63e7690.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告1.6.2/表2: 2024届毕业生2086人，截止2024年12月31日落实2027人(97.17%)，专升本253人(12.13%)"),
    ("莱芜职业技术学院", 2024, 0.9136, 4155, 0.1198, None, "莱芜职业技术学院_2025_f05f79cd.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2025年度质量报告表1-2: 2024年应届毕业生4155人，去向落实率91.36%，升学489人(11.98%)"),
    ("铜陵职业技术学院", 2024, 0.9504, 5885, None, 4577.59, "铜陵职业技术学院_2025_42007dfd.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告: 2024届5885名毕业生落实去向5593人(95.04%)，计分卡月收入4577.59元"),
    ("青岛工程职业学院", 2024, 0.9022, 3067, None, None, "青岛工程职业学院_2024_a23bbed0.pdf",
     "campaign_ag_offline_b3a_verbatim_voc_pdf",
     "2024年度质量报告表2-9: 2024届毕业生3067人，落实2767人，毕业去向落实率90.22%"),
]


def _sha256(p: pathlib.Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def _parse_tongwen25_mineru_table(md_path: pathlib.Path, pdf_rel: str, pdf_sha: str) -> list[dict[str, Any]]:
    """Parse 表 2-4 2025 届毕业生就业去向落实率-按专业分 from MinerU VLM HTML."""
    txt = md_path.read_text(encoding="utf-8", errors="ignore")
    m = re.search(r"表\s*2-4\s*2025\s*届毕业生就业去向落实率.{0,60}?<table>(.*?)</table>", txt, re.S)
    if not m:
        return []
    rows: list[dict[str, Any]] = []
    for tr in re.findall(r"<tr>(.*?)</tr>", m.group(1), re.S):
        tds = [re.sub(r"<[^>]+>", "", td).strip() for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
        if len(tds) < 4:
            continue
        major, _ = _clean_major_name(tds[0])
        if not major or major in ("专业", "合计", "总计") or not _is_valid_major(major):
            continue
        try:
            grads = int(re.sub(r"[^\d]", "", tds[1]))
            pct_m = re.search(r"(\d+(?:\.\d+)?)%", tds[3])
            rate = round(float(pct_m.group(1)) / 100.0, 4) if pct_m else None
        except Exception:
            continue
        if rate is None or not (0.0 <= rate <= 1.0) or grads <= 0:
            continue
        rows.append({
            "uni_name_cn": "山西同文职业技术学院",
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


def _parse_fengzhou25_table(pdf_path: pathlib.Path, pdf_rel: str, pdf_sha: str) -> list[dict[str, Any]]:
    """Parse 表 3-2 专业、教学系毕业生去向人数 (16 majors) from 内蒙古丰州职业学院 2025 PDF."""
    txt = subprocess.run(["pdftotext", str(pdf_path), "-"], capture_output=True, text=True, errors="ignore").stdout
    txt = re.sub(r"\s+", " ", txt)
    m = re.search(r"表\s*3-2\s*专业、教学系毕业生去向人数(.*?)总计", txt)
    if not m:
        return []
    body = m.group(1)
    rows: list[dict[str, Any]] = []
    for mm in re.finditer(r"(?:\b\d{1,2}\s+)([\u4e00-\u9fff（）()]{2,20})\s+(\d{1,4})\s+(\d{1,4})", body):
        raw_m, g_s, p_s = mm.group(1), mm.group(2), mm.group(3)
        if raw_m.endswith("系") or raw_m in ("专业", "学院", "毕业生数", "去向落实人数"):
            continue
        major, _ = _clean_major_name(raw_m)
        if not major or not _is_valid_major(major):
            continue
        g, pl = int(g_s), int(p_s)
        if g <= 0 or pl > g:
            continue
        rows.append({
            "uni_name_cn": "内蒙古丰州职业学院",
            "cohort_year": 2025,
            "degree_level": "专科",
            "major_name_cn": major,
            "major_graduates": g,
            "major_dest_rate": round(pl / g, 4),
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

    staged_by_bucket: dict[str, list[pathlib.Path]] = {"2024_pdf": [], "2025_pdf": [], "other": []}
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
            elif yr <= 2024:
                staged_by_bucket["2024_pdf"].append(dst)
            else:
                staged_by_bucket["2025_pdf"].append(dst)
        return dst, rel, sha

    added_t1 = 0
    upgraded_t2 = 0
    filled_t1 = 0
    pdf_jobs: list[tuple[str, int, pathlib.Path]] = []
    voc2425_upserts: list[dict[str, Any]] = []

    for uni, yr, dest, grads, fs, inc, fname, method, ev in VERBATIM_BATCH3A_ROWS:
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

    # Enrich existing T1 昆明冶金高等专科学校 2025 with verbatim grads=8624 & fs=0.2644
    km25 = by_key.get(("昆明冶金高等专科学校", 2025))
    if km25 and is_t1(km25.get("extraction_method", "")):
        if km25.get("total_graduates") is None:
            km25["total_graduates"] = 8624
        if km25.get("further_study_rate") is None:
            km25["further_study_rate"] = 0.2644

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
    for uni, yr, fp in pdf_jobs:
        if (uni, yr) in existing_sy or (uni, yr) in seen_sy:
            continue
        seen_sy.add((uni, yr))
        extracted = _parse_single_pdf((str(fp), uni, yr))
        for rec in extracted:
            if _is_valid_major(rec["major_name_cn"]):
                rec["degree_level"] = "专科"
                rec["source_pdf"] = str(fp.relative_to(ROOT))
                raw_new_p1.append(rec)

    # Dedicated clean parsers for MinerU VLM 山西同文 2025 & structured 内蒙古丰州 2025
    tw25_md = ROOT / "data/campaign_l/l4/mineru_md/06e0b1a7_山西同文职业技术学院_2025_2e449e75.pdf.md"
    tw25_pdf = ARCHIVE_DIR / "山西同文职业技术学院_2025_2e449e75.pdf"
    if tw25_md.exists() and tw25_pdf.exists() and ("山西同文职业技术学院", 2025) not in existing_sy:
        raw_new_p1.extend(_parse_tongwen25_mineru_table(tw25_md, str(tw25_pdf.relative_to(ROOT)), _sha256(tw25_pdf)))

    fz25_pdf = ARCHIVE_DIR / "内蒙古丰州职业学院_2025_e2b2f2d5.pdf"
    if fz25_pdf.exists() and ("内蒙古丰州职业学院", 2025) not in existing_sy:
        raw_new_p1.extend(_parse_fengzhou25_table(fz25_pdf, str(fz25_pdf.relative_to(ROOT)), _sha256(fz25_pdf)))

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
            f"[STEP 3 P1 MAJOR PANEL DONE] +{len(clean_add)} clean verified rows across "
            f"+{len(p1_sy_added)} school-years -> total={len(merged_p1)} rows | "
            f"{merged_p1.groupby(['uni_name_cn','cohort_year']).ngroups} school-years | "
            f"{merged_p1['uni_name_cn'].nunique()} unis",
            flush=True,
        )
        print("  Added P1 school-years:", sorted(p1_sy_added), flush=True)
    else:
        print("[STEP 3 P1 MAJOR PANEL] +0 new rows", flush=True)

    # --- STEP 4: Lossless Google Drive Archival ---
    import campaign_j3_provenance_and_archive as j3mod

    z_dir = ROOT / "data" / "campaign_ag_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}

    p24 = sorted(staged_by_bucket["2024_pdf"], key=lambda p: p.name)
    p25 = sorted(staged_by_bucket["2025_pdf"], key=lambda p: p.name)
    oth = sorted(staged_by_bucket["other"], key=lambda p: p.name)
    if p24:
        _pack_upload_group(p24, "campaign_ag_offline_b3a_voc2024_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if p25:
        _pack_upload_group(p25, "campaign_ag_offline_b3a_voc2025_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    if oth:
        _pack_upload_group(oth, "campaign_ag_offline_b3a_voc2026_htmls", "files", DRIVE_VOC_2025, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 4 DRIVE ARCHIVE DONE] voc2024={len(p24)} voc2025_2026={len(p25)} other={len(oth)} -> {m_path}", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
