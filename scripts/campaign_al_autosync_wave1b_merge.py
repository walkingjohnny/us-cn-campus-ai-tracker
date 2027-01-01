#!/usr/bin/env python3
"""
campaign_al_autosync_wave1b_merge.py
====================================
100% Verbatim-Audited Merge for Local Agent Reach Autosync Wave-1B
(the 2 recovered large ZIP volumes: 1547_vol01_56files 448.5 MB + 1747_vol01_48files 385.0 MB,
total 104 unique official files / 833.5 MB):
  1. Applies 92 100%-verbatim-audited Tier-1 official records:
     - 86 visually audited text-parsed reports (with explicit line-by-line overrides for
       scorecard 2024-vs-2023 column disambiguation, initial-vs-year-end upgrades, exact
       graduate counts, and 7 strict rejections for vague-"以上"/single-major/policy-target/duplicate)
     - 5 manual/visual rescues (`内蒙古体育职业学院 2025`, `吉林工程职业学院 2024`,
       `天津滨海汽车工程职业学院 2024`, `武汉工贸职业学院 2024`, `武汉工贸职业学院 2025`)
     - 1 MinerU VLM `69f24733` full-OCR rescue (`湖南司法警官职业学院 2025`, 121p scanned PDF)
  2. Syncs all 2024-2025 Vocational rows into `vocational_2024_2025_metrics.{parquet,csv}`.
  3. Extracts new P1 `School x Major x Year` rows from all staged PDFs and writes
     `data/offline_ingest/al_p1_added_audit.txt` for visual noise verification.
  4. Losslessly archives all 92 official files into Google Drive (`DRIVE_VOC_2024`,
     `DRIVE_VOC_2025`, `DRIVE_UG_ROOT`) and updates `J3_ZIP_INDEX`.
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "al_autosync_candidates.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
UG_ARCHIVE_DIR = ROOT / "data" / "undergrad_quality_2018_2025" / "raw_pdfs" / "campaign_al_autosync_w1b"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_2024_2025" / "raw_pdfs" / "campaign_al_autosync_w1b"

# Strict rejections from auto-parsed table (zero contamination)
REJECT_AUTO: set[tuple[str, int]] = {
    ("保险职业学院", 2024),        # 93.24% is 74-person 订单班; scorecard 1142/1142 is portal copy bug
    ("吉林铁道职业技术学院", 2025),  # 86.34% is single major 铁道车辆技术专业
    ("四川财经职业学院", 2025),     # vague "稳定在 95%以上" only
    ("天津轻工职业技术学院", 2025),  # actually 2024届就业质量报告 (cutoff 2024-09-01), duplicate of 2024
    ("安徽国防科技职业学院", 2025),  # vague "始终保持在 98%以上" only
    ("河南建筑职业技术学院", 2025),  # 95.2% is 持证书 subgroup only; whole-school is approximate "约为 73%"
    ("河南经贸职业学院", 2025),     # 0.9 came from "毕业生就业率（A 类≥90%）" policy target
}

# Exact verbatim overrides for parsed_hits
OVERRIDES: dict[tuple[str, int], dict[str, Any]] = {
    ("乌兰察布职业学院", 2024): {
        "dest": 0.9564, "grads": 2019, "fs": 0.1496, "inc": 3475.0,
        "quote": "表1 人才培养质量计分卡(2024年): 毕业生人数2019, 毕业去向落实人数1931 (95.64%), 升学302 (14.96%), 月收入3475.00元",
    },
    ("乌兰察布职业学院", 2025): {
        "dest": 0.9242, "grads": 3630,
        "quote": "学院2025届毕业生人数为3630人，毕业生去向落实率达到92.42%",
    },
    ("乐山职业技术学院", 2025): {
        "dest": 0.9164, "grads": 4703, "fs": 0.1769,
        "quote": "表4-5合计: 2025届毕业生4703人, 落实4310人, 就业落实率91.64%; 升学832人(17.69%)",
    },
    ("云南理工职业学院", 2025): {
        "dest": 0.8534, "grads": 2142, "inc": 4000.0,
        "quote": "2025届毕业生共计2142人，初次毕业去向落实率达85.34%，平均薪酬4000元/月",
    },
    ("仙桃职业学院", 2024): {
        "dest": 0.9184, "grads": 4825, "fs": 0.1033,
        "quote": "2024届应届毕业生共4825人，初次毕业去向落实率85.93%，年终就业率91.84%，升学率10.33%",
    },
    ("合肥共达职业技术学院", 2025): {
        "dest": 0.9148, "grads": 2006, "fs": 0.0528,
        "quote": "2025届毕业去向落实人数1835人，待就业171人(合计2006人)，总体毕业去向落实率91.48%，境内升学5.28%",
    },
    ("吉林职业技术学院", 2024): {
        "dest": 0.8560, "grads": 1694, "fs": 0.1317, "inc": 3000.0,
        "quote": "2024年毕业生共1694人，截止9月1日已落实1450人，初次毕业去向落实率85.60%，升学13.17%",
    },
    ("四川信息职业技术学院", 2024): {
        "dest": 0.9530, "grads": 3180, "fs": 0.1730,
        "quote": "2024届毕业生总人数为3180人，毕业去向落实率为95.3%，17.3%选择升学",
    },
    ("四川工商职业技术学院", 2025): {
        "dest": 0.9608, "grads": 3957, "fs": 0.2209, "inc": None,
        "quote": "2025届毕业生共3957人，毕业去向落实率达96.08%，其中单位就业2868人(72.48%)，专升本874人(22.09%)",
    },
    ("四川机电职业技术学院", 2025): {
        "dest": 0.9502, "grads": 4199, "fs": 0.0684,
        "quote": "截至2025年8月31日，2025届毕业生毕业去向落实率达95.02%，境内升学占比6.84%",
    },
    ("四川汽车职业技术学院", 2025): {
        "dest": 0.9221, "grads": 2698, "inc": None,
        "quote": "学校2025届共有毕业生2698人，2025届毕业生最终就业率达92.21%",
    },
    ("四川邮电职业技术学院", 2024): {
        "dest": 0.9525, "grads": 2106, "fs": 0.1733, "inc": 4500.0,
        "quote": "表格3 2024届毕业人数2106人，落实2006人，总体毕业去向落实率95.25%；计分卡2024年月收入4500元",
    },
    ("四川铁道职业学院", 2024): {
        "dest": 0.9656, "grads": 1919,
        "quote": "学校2024届毕业生总人数为1919人，毕业去向落实人数1853人，落实率为96.56%",
    },
    ("天津轻工职业技术学院", 2024): {
        "dest": 0.9542, "grads": 3844, "fs": 0.0481,
        "quote": "截至2024年9月1日，2024届高职毕业生3844人，毕业去向落实人数3668人，毕业去向落实率95.42%，升学率4.81%",
    },
    ("娄底职业技术学院", 2025): {
        "dest": 0.9139, "grads": 6621, "inc": None,
        "quote": "2025年毕业生总人数6621人，初次去向落实率达到91.39%，共6051人成功落实毕业去向",
    },
    ("宁夏民族职业技术学院", 2024): {
        "dest": 0.9791, "grads": 2629, "fs": 0.1967, "inc": 3385.03,
        "quote": "表1 人才培养质量计分卡(2024年): 毕业生2629人, 落实2574人(97.91%), 升学517人(19.67%), 月收入3385.03元",
    },
    ("安徽商贸职业技术学院", 2025): {
        "dest": 0.9482, "grads": 4152, "fs": 0.2531, "inc": 4102.0,
        "quote": "2025届全部4152名毕业生，截至12月1日年终毕业去向落实率94.82%，升学25.31%，税前月均收入4102元",
    },
    ("安徽国防科技职业学院", 2024): {
        "dest": 0.9639, "grads": 3578, "fs": 0.0386,
        "quote": "学校2024届毕业生总人数3578人，截至2024年12月31日毕业去向落实率为96.39%",
    },
    ("安徽机电职业技术学院", 2024): {
        "dest": 0.9179, "grads": 3692, "fs": 0.1639,
        "quote": "2024届毕业生总数3692人，截至8月31日毕业去向落实率为91.79%，升学16.39%",
    },
    ("安徽电子信息职业技术学院", 2025): {
        "dest": 0.9504, "grads": 3810, "fs": 0.1013,
        "quote": "学院2025届毕业生整体毕业去向落实率为95.04%，共有385人升学占10.13%",
    },
    ("宜宾职业技术学院", 2025): {
        "dest": 0.9264, "grads": 5505,
        "quote": "2025届5505名毕业生去向落实率达92.64%，其中70.28%选择留川",
    },
    ("巴中职业技术学院", 2020): {
        "dest": 0.9038, "grads": 1976, "fs": 0.1827,
        "quote": "2020年专科毕业生1976人，截至12月20日总就业率达到90.38%，升学就业率18.27%",
    },
    ("张家界航空工业职业技术学院", 2024): {
        "dest": 0.9666, "grads": 3980, "fs": 0.0633,
        "quote": "2024届毕业生总人数3980人，实际就业3847人，占比96.66%；专升本录取252人占6.33%",
    },
    ("成都工贸职业技术学院", 2024): {
        "dest": 0.9762, "grads": 2272, "fs": 0.1474,
        "quote": "2024届毕业生初次就业落实率95.55%，毕业半年后最终就业率97.62%，升学占比14.74%",
    },
    ("成都工贸职业技术学院", 2025): {
        "dest": 0.9544, "grads": None, "fs": 0.1159,
        "quote": "截至2025年8月31日，2025届毕业生毕业去向落实率达95.44%",
    },
    ("曲靖医学高等专科学校", 2024): {
        "dest": 0.9770, "grads": 3107, "fs": 0.2568,
        "quote": "2024届毕业生总人数3107人，截至12月31日年终毕业去向落实率97.7%，升学798人(25.68%)",
    },
    ("桐城师范高等专科学校", 2024): {
        "dest": 0.9619, "grads": 2020, "fs": 0.3881,
        "quote": "学校2024届毕业生总人数2020人，毕业去向落实率为96.19%，境内升学784人(38.81%)",
    },
    ("桐城师范高等专科学校", 2025): {
        "dest": 0.9424, "grads": None, "fs": None,
        "quote": "2025届初次落实率92.85%；截止12月1日去向落实人数2420人，毕业去向落实率94.24%",
    },
    ("武汉科技职业学院", 2024): {
        "dest": 0.8585, "grads": 735, "fs": 0.0776,
        "quote": "截止2024年9月30日毕业735人，就业人数631人(85.85%)，协议74.15%+升学7.76%+灵活3.81%+创业0.14%",
    },
    ("江汉艺术职业学院", 2024): {
        "dest": 0.9524, "grads": 3553, "fs": 0.1272, "inc": 3416.0,
        "quote": "2024年全校毕业生3553人，就业3384人，就业率95.24%，升学率12.72%，毕业半年后月收入3416.0元",
    },
    ("江汉艺术职业学院", 2025): {
        "dest": 0.9726, "grads": 4299, "fs": 0.1372, "inc": 3263.18,
        "quote": "表2-3 2025年就业率97.26%，毕业生4299人，升学率13.72%，毕业半年后月收入3263.18元",
    },
    ("池州职业技术学院", 2024): {
        "dest": 0.8555, "grads": 4311, "fs": 0.0608,
        "quote": "2024届毕业生总数4311人，3688人落实，年终毕业去向落实率85.55%，升学262人(6.08%)",
    },
    ("池州职业技术学院", 2025): {
        "dest": 0.9522, "grads": 4496,
        "quote": "2025届毕业生共有4496人，初次毕业去向落实率89.70%，年终毕业生去向落实率95.22%",
    },
    ("河南应用技术职业学院", 2024): {
        "dest": 0.9669, "grads": 6276, "fs": 0.2618, "inc": 4222.0,
        "quote": "表1计分卡(2024年): 毕业生6276人, 落实6068人(96.69%), 升学1643人(26.18%), 月收入4222元",
    },
    ("河南建筑职业技术学院", 2024): {
        "dest": 0.8065, "grads": 5421,
        "quote": "2024届毕业生共5421人，截止2024年8月31日总就业率80.65%，就业4372人",
    },
    ("河南护理职业学院", 2024): {
        "dest": 0.9559, "grads": 4837, "fs": 0.0713,
        "quote": "2024届毕业生4837人，8月31日70.85%，半年后截至12月31日毕业去向落实率达到95.59%",
    },
    ("河南水利与环境职业学院", 2024): {
        "dest": 0.8326, "grads": 6949, "fs": 0.1865, "inc": 4335.0,
        "quote": "表1计分卡(2024年): 毕业生6949人, 落实5786人(83.26%), 升学1296人(18.65%), 月收入4335.00元",
    },
    ("河南水利与环境职业学院", 2025): {
        "dest": 0.9674, "grads": 8378, "fs": 0.1629,
        "quote": "学校2025届毕业生共8378人，落实率为96.74%，其中单位就业79.33%，升学16.29%",
    },
    ("河南职业技术学院", 2024): {
        "dest": 0.9274, "fs": 0.3684,
        "quote": "2024应届毕业去向落实率达92.74%，直接就业率55.21%，升学率36.84%",
    },
    ("洛阳科技职业学院", 2024): {
        "dest": 0.9842, "grads": 7873,
        "quote": "学校2024届毕业生总数7873人(不含中职)，截至2024年12月已落实7749人，毕业去向落实率98.42%",
    },
    ("济源职业技术学院", 2025): {
        "dest": 0.9533, "grads": 6953, "fs": 0.0735,
        "quote": "截至2025年12月31日，2025届毕业生6953人，毕业去向落实率95.33%，升学率7.35%",
    },
    ("浙江东方职业技术学院", 2024): {
        "dest": 0.9859, "grads": 5302, "fs": 0.0458, "inc": 6027.57,
        "quote": "表1计分卡(2024年): 毕业生5302人, 落实5227人(98.59%), 升学243人(4.58%), 月收入6027.57元",
    },
    ("浙江安防职业技术学院", 2024): {
        "dest": 0.9893, "grads": 3744, "fs": 0.1111, "inc": 6236.0,
        "quote": "表1计分卡(2024年): 毕业生3744人, 落实3704人(98.93%), 升学416人(11.11%), 月收入6236元",
    },
    ("浙江安防职业技术学院", 2025): {
        "dest": 0.9811, "grads": 3431, "fs": 0.1067,
        "quote": "2025届毕业生3431人，就业人数3367人，毕业去向落实率98.11%，升学366人(10.67%)",
    },
    ("浙江特殊教育职业学院", 2024): {
        "dest": 0.9911, "fs": 0.1095,
        "quote": "2024届应届生就业率达99.11%，升本率达10.95%",
    },
    ("浙江金融职业学院", 2024): {
        "dest": 0.9818, "grads": 4021, "fs": 0.4273,
        "quote": "学校2024届毕业生总人数4021人，毕业去向落实率为98.18%",
    },
    ("湖南体育职业学院", 2024): {
        "dest": 0.8931, "fs": None, "inc": 5005.0,
        "quote": "2024届毕业生就业去向落实率89.31%，对口就业率79.25%，2024年就业起薪点5005元",
    },
    ("湖南信息职业技术学院", 2024): {
        "dest": 0.9044, "grads": 3986, "fs": 0.1212, "inc": 4564.0,
        "quote": "2024年毕业生总人数3986人，截止8月31日落实3605人，毕业去向落实率90.44%，升学率12.12%",
    },
    ("湖南信息职业技术学院", 2025): {
        "dest": 0.9028, "grads": 4004, "fs": 0.0780, "inc": 4568.0,
        "quote": "截至2025年8月31日毕业生总人数4004人，落实3615人，毕业去向落实率90.28%，升学率7.80%",
    },
    ("湖南司法警官职业学院", 2024): {
        "dest": 0.8350, "grads": 1842, "fs": 0.2161,
        "quote": "截至2024年8月31日毕业生总人数1842人，落实1538人，毕业去向落实率83.50%，升学率21.61%",
    },
    ("白城职业技术学院", 2025): {
        "dest": 0.7113, "grads": 1202,
        "quote": "学院2025届毕业生共有1202人，已就业855人，初次就业率为71.13%",
    },
    ("绵阳职业技术学院", 2025): {
        "dest": 0.9399, "grads": 4558, "fs": 0.1987, "inc": 4004.0,
        "quote": "截止2025年8月31日2025届毕业人数4558人，初次就业4284人，初次就业率93.99%，平均起薪4004元",
    },
    ("自贡职业技术学院", 2025): {
        "dest": 0.7219, "grads": 1413, "fs": 0.0850,
        "quote": "表5 2025届毕业生1413人，落实1020人(72.19%)，专升本120人(8.5%)",
    },
    ("芜湖职业技术学院", 2025): {
        "dest": 0.9680, "grads": 7647, "fs": 0.2883,
        "quote": "截至12月31日2025届专科毕业生7647人，落实7402人，毕业去向落实率96.80%，升学2205人(28.83%)",
    },
    ("资阳环境科技职业学院", 2025): {
        "dest": 0.9181, "grads": 3320, "fs": 0.0783, "inc": 4200.0,
        "quote": "表13 2025届毕业生3320人，落实3048人(91.81%)，升学260人(7.83%)，月收入4200元",
    },
    ("辽源职业技术学院", 2025): {
        "dest": 0.7086, "grads": 3295, "fs": 0.1387,
        "quote": "2025届毕业生3295人，就业2335人，毕业去向落实率70.86%，专升本437人(13.87%)",
    },
    ("郑州城市职业学院", 2025): {
        "dest": 0.9898, "grads": None, "fs": 0.0804,
        "quote": "表5 2025届毕业去向落实人数5753人，年终毕业去向落实率98.98%，升学467人(8.04%)",
    },
    ("郑州轨道工程职业学院", 2025): {
        "dest": 0.8634,
        "quote": "2025届毕业生的毕业去向落实率达到86.34%",
    },
}

# Rescued from manual_text (5) + MinerU VLM (1)
# Tuple: (uni, year, dest, grads, fs, inc, filename, method, evidence)
MANUAL_AND_MINERU_ROWS: list[tuple[str, int, float, int | None, float | None, float | None, str, str, str]] = [
    (
        "内蒙古体育职业学院", 2025, 0.9320, 294, 0.1667, None,
        "内蒙古体育职业学院_2025_07ce4f99.html",
        "campaign_al_autosync_w1b_voc_html_manual",
        "2025届毕业生294人，截至12月31日就业70.07%+升学16.67%+入伍6.46%=93.20%，完成90%目标",
    ),
    (
        "吉林工程职业学院", 2024, 0.8040, 1748, None, 4310.0,
        "吉林工程职业学院_2024_e47db090.pdf",
        "campaign_al_autosync_w1b_voc_pdf_visual",
        "表2-21近三年毕业生去向落实率及留省率: 2024届去向落实率80.40%，留省率74.62%；表1计分卡月收入4310.00元",
    ),
    (
        "天津滨海汽车工程职业学院", 2024, 0.8649, 2014, None, None,
        "天津滨海汽车工程职业学院_2024_ffb8e65b.pdf",
        "campaign_al_autosync_w1b_voc_pdf_manual",
        "2024年度质量报告p27: 毕业生人数2014人，落实去向人数1742人(1742/2014=86.49%)，本省去向落实率45.17%",
    ),
    (
        "武汉工贸职业学院", 2024, 0.6957, 368, 0.0842, None,
        "武汉工贸职业学院_2024_89073bf4.pdf",
        "campaign_al_autosync_w1b_voc_pdf_visual",
        "表2-1就业率构成统计表(p11): 2024届368人，就业率69.57%(256/368)，升学出国8.42%(31/368)",
    ),
    (
        "武汉工贸职业学院", 2025, 0.8571, 7, 0.2857, None,
        "武汉工贸职业学院_2025_376e1c0b.pdf",
        "campaign_al_autosync_w1b_voc_pdf_visual",
        "表2-1就业率构成统计表(p9): 2025届7人，毕业去向落实率85.71%(6/7)，升学率28.57%(2/7)",
    ),
    (
        "湖南司法警官职业学院", 2025, 0.8990, 2050, 0.2073, 4460.0,
        "湖南司法警官职业学院_2025_cdd8c2ea.pdf",
        "campaign_al_autosync_w1b_voc_pdf_mineru_vlm",
        "MinerU VLM 表1-7/1-8: 2025届总人数2050，就业率89.90%，升学20.73%，平均就业起薪点4460元/月",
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

    cands = json.loads(CANDS_JSON.read_text(encoding="utf-8"))
    file_index: dict[str, dict] = {}
    for bucket in ("already_t1", "parsed_hits", "manual_text", "scanned"):
        for it in cands.get(bucket, []):
            file_index[it["filename"]] = it

    final_records: dict[tuple[str, int], dict[str, Any]] = {}

    # 1. Process all 93 parsed_hits (rejecting 7, overriding audited edge cases)
    for x in cands["parsed_hits"]:
        u = x["uni_name_cn"]
        y = int(x["cohort_year"])
        if (u, y) in REJECT_AUTO:
            continue
        p = x["parsed"]
        ov = OVERRIDES.get((u, y), {})
        dest = _norm_rate(ov["dest"] if "dest" in ov else p.get("dest_rate"))
        if dest is None or not (0.20 <= dest <= 1.0):
            raise ValueError(f"Unexpected dest_rate for {(u, y)}: {dest}")
        grads = ov["grads"] if "grads" in ov else p.get("total_graduates")
        if grads is not None:
            grads = int(grads)
            if grads < 5 or grads > 50000:
                grads = None
        fs = _norm_rate(ov["fs"] if "fs" in ov else p.get("further_study_rate"))
        inc = ov["inc"] if "inc" in ov else p.get("monthly_income_rmb")
        if inc is not None:
            inc = round(float(inc), 2)
            if not (1500 <= inc <= 25000):
                inc = None
        quote = ov.get("quote") or (x["snippets"][0] if x.get("snippets") else "")
        lvl = reg.get(u, {}).get("level", x.get("uni_level", "专科"))
        ext_sfx = pathlib.Path(x["filename"]).suffix.lower().lstrip(".")
        method = f"campaign_al_autosync_w1b_{'ug' if lvl == '本科' else 'voc'}_{ext_sfx}"
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl,
            "dest": dest, "grads": grads, "fs": fs, "inc": inc,
            "filename": x["filename"], "path": x["path"], "source_url": x.get("source_url", ""),
            "method": method, "evidence": str(quote)[:200],
        }

    # 2. Add/override with 6 MANUAL + VISUAL + MINERU rows
    for u, y, dest, grads, fs, inc, fname, method, ev in MANUAL_AND_MINERU_ROWS:
        it = file_index.get(fname)
        if not it:
            raise FileNotFoundError(f"Cannot locate {fname} in al_autosync_candidates.json")
        lvl = reg.get(u, {}).get("level", "专科")
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl,
            "dest": _norm_rate(dest), "grads": grads, "fs": _norm_rate(fs), "inc": inc,
            "filename": fname, "path": it["path"], "source_url": it.get("source_url", ""),
            "method": method, "evidence": ev[:200],
        }

    print(f"[VERIFIED INPUT] total_records={len(final_records)}", flush=True)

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
    pdf_jobs: list[tuple[str, int, str, pathlib.Path]] = []
    voc2425_upserts: list[dict[str, Any]] = []

    for (u, y), rec_in in sorted(final_records.items()):
        dst, rel, sha = _stage(rec_in["path"], rec_in["filename"], rec_in["level"], y)
        surl = rec_in["source_url"]
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        if dst.suffix.lower() == ".pdf" and "mineru" not in rec_in["method"] and "visual" not in rec_in["method"]:
            pdf_jobs.append((u, y, rec_in["level"], dst))
        if ex is None:
            rec = {
                "uni_name_cn": u,
                "uni_tier": rinfo.get("uni_tier", "Vocational_College_Public"),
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
            added_t1 += 1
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
                if not was_t1:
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
    broken_zero_t1 = sorted(t1_after - t1_before)

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1 MASTER PANEL DONE] verified_input={len(final_records)} | added_t1={added_t1} | "
        f"upgraded_t2_to_t1={upgraded_t2} | filled_t1={filled_t1} | "
        f"ZERO_T1_BROKEN={len(broken_zero_t1)} | total_rows={len(panel)}",
        flush=True,
    )
    print(f"  Zero-T1 broken ({len(broken_zero_t1)}): {broken_zero_t1}", flush=True)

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
        merged_p1.to_parquet(OUT_PQ, index=False)
        merged_p1.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")
        print(
            f"[STEP 3 P1 MAJOR PANEL DONE] +{len(clean_add)} rows across +{len(p1_sy_added)} school-years -> "
            f"total={len(merged_p1)} rows | {merged_p1.groupby(['uni_name_cn','cohort_year']).ngroups} school-years | "
            f"{merged_p1['uni_name_cn'].nunique()} unis",
            flush=True,
        )
        p1_audit_p = ROOT / "data/offline_ingest/al_p1_added_audit.txt"
        with p1_audit_p.open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
        print(f"  Wrote full P1 audit list -> {p1_audit_p}", flush=True)

    # --- STEP 4: Lossless Google Drive Archival ---
    import campaign_j3_provenance_and_archive as j3mod

    z_dir = ROOT / "data" / "campaign_al_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}

    if staged_buckets["ug"]:
        _pack_upload_group(sorted(staged_buckets["ug"]), "campaign_al_autosync_w1b_ug_files", "files", DRIVE_UG_ROOT, manifest, zip_index)
    if staged_buckets["voc2024"]:
        _pack_upload_group(sorted(staged_buckets["voc2024"]), "campaign_al_autosync_w1b_voc2024_files", "files", DRIVE_VOC_2024, manifest, zip_index)
    if staged_buckets["voc2025"]:
        _pack_upload_group(sorted(staged_buckets["voc2025"]), "campaign_al_autosync_w1b_voc2025_files", "files", DRIVE_VOC_2025, manifest, zip_index)

    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(
        f"[STEP 4 DRIVE ARCHIVE DONE] ug={len(staged_buckets['ug'])} voc2024={len(staged_buckets['voc2024'])} "
        f"voc2025_2026={len(staged_buckets['voc2025'])} -> {m_path}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
