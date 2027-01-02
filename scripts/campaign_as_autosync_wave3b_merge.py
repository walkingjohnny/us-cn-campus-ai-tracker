#!/usr/bin/env python3
"""
campaign_as_autosync_wave3b_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Session #2 / Wave-3B
(6 autosync ZIPs / 147.5 MB, 36 unique official vocational files):
  - Applies 31 100%-verbatim-audited Tier-1 official vocational records:
    * 19 from parsed_hits (fixing 云南轻纺 2024 grads=3824 vs 1174 poor grads,
      淄博师专 2020 98.15% vs 99%, 湖南外贸 2018 85.58% vs 2017 92.76%,
      云南农职 2024 col 4667/4466=95.69% vs 2023 col, 辽宁师专 2025 84.56% vs 90.86%,
      民办合肥经济技术 2025 95.13% / fs=7.06% / inc=5009.06 vs 2023 cols,
      上海东海 2025 fs=22.85% / inc=7718)
    * 10 from manual_text (incl. 7/7 garbled-font 2018 scorecards visually audited
      via PNG renders + 天府新区航空旅游 2021, 武汉航海 2020, 石家庄人民医专 2019)
    * 2/2 scanned PDFs visually audited (防城港 2024 T2->T1 + 防城港 2025 new T1)
    * Strictly rejects 5 files lacking valid cohort dest_rate / 0 grads
      (天府新区航空旅游 2019, 红河 2020, 重庆护理 2018, 河南司法警官 2021, 防城港 2023)
  - Extracts P1 major rows -> `data/offline_ingest/as_p1_added_audit.txt`
  - Losslessly archives all 31 verified files into exact Drive folders
    (`DRIVE_TECH_NET_CN`, `DRIVE_VOC_2024`, `DRIVE_VOC_2025`).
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

from campaign_i_archive_and_finalize import DRIVE_VOC_2024, DRIVE_VOC_2025
from campaign_j3_provenance_and_archive import (
    DRIVE_TECH_NET_CN,
    ZIP_INDEX_JSON as J3_ZIP_INDEX,
    _pack_upload_group,
)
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "as_wave3b_candidates.json"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_quality_2018_2025" / "raw_pdfs" / "campaign_as_autosync_w3b"

# (uni, year, fname, dest, grads, inc, match, emp_sat, home_prov, fs, direct, flex, soe, pub, it_tech, quote)
VERIFIED_RECORDS: list[tuple[Any, ...]] = [
    ("云南财经职业学院", 2021, "云南财经职业学院_2021_1e22eaa6.pdf", 0.9002, 1604, None, 0.7509, None, 0.9292, 0.6116, 0.2799, 0.0156, None, None, 0.0796,
     "2021届就业质量报告: 截至9月1日去向落实率90.02%, 升学61.16%, 单位就业27.99%, 省内92.92%, 对口75.09%"),
    ("云南财经职业学院", 2024, "云南财经职业学院_2024_7083d6e9.pdf", 0.9428, 2990, None, None, None, None, 0.5548, None, None, None, None, 0.1295,
     "2024年度质量报告p21: 2024届毕业生2990人, 落实2819人(94.28%), 升学1659人(55.48%)"),
    ("云南轻纺职业学院", 2024, "云南轻纺职业学院_2024_8342e7d9.pdf", 0.9120, 3824, 3800.0, None, None, 0.9064, 0.2866, None, None, None, None, None,
     "2024年度报告p9+表1计分卡(2024列): 毕业生3824人(正文3877), 8月31日落实率91.2%(表1 3550/3824), 升学1096(28.66%), 本省90.64%, 月收入3800"),
    ("呼伦贝尔职业技术学院", 2022, "呼伦贝尔职业技术学院_2022_0b2875a2.pdf", 0.9526, 1626, None, 0.6792, None, None, None, None, None, None, None, None,
     "2023质量年报p6: 2022届毕业生1626人, 截至9月1日1547人就业, 初次去向落实率95.26%"),
    ("呼伦贝尔职业技术学院", 2023, "呼伦贝尔职业技术学院_2023_e9c87fd0.pdf", 0.9624, 2031, None, 0.6792, None, 0.8679, None, None, 0.1799, None, None, None,
     "2023年度质量报告p21: 2023届大专毕业生2031人, 去向落实率96.24%, 区内86.79%, 灵活就业17.99%"),
    ("淄博师范高等专科学校", 2020, "淄博师范高等专科学校_2020_91153582.html", 0.9815, 1941, 3100.0, 0.8286, None, None, None, None, None, None, None, None,
     "2019-2020质量年报HTML: 截至2020年8月31日, 1941人中1905人落实, 就业率98.15%(非99%), 专业相关度82.86%"),
    ("辽宁师范高等专科学校", 2024, "辽宁师范高等专科学校_2024_20f75a42.pdf", 0.8983, 419, None, None, None, 0.6056, 0.3079, 0.0651, None, None, 0.0651, None,
     "2024年度质量报告p71: 截至2024年8月31日2024届毕业生419人, 初次去向落实率89.83%, 升学30.79%"),
    ("内蒙古交通职业技术学院", 2018, "内蒙古交通职业技术学院_2018_08736314.pdf", 0.9134, None, 2060.0, 0.9196, None, 0.7145, None, None, None, None, None, None,
     "2019质量年报正文: 2018届毕业生9月1日前平均就业率91.34%, 月收入2060元, 理工农医相关度91.96%, 本省71.45%"),
    ("内蒙古交通职业技术学院", 2019, "内蒙古交通职业技术学院_2019_a15bc5e9.pdf", 0.9708, None, 3061.95, 0.9206, None, 0.7145, None, None, None, None, None, None,
     "2019质量年报p6: 2019届毕业生9月1日前平均就业率97.08%, 月收入3061.95元, 理工农医相关度92.06%"),
    ("四川应用技术职业学院", 2018, "四川应用技术职业学院_2018_0ce38734.pdf", 0.8231, 735, 3115.99, 0.8645, None, None, None, None, None, None, None, None,
     "表1计分卡+表5(2018列): 毕业生735人(就业605), 就业率82.31%, 月收入3115.99, 相关度86.45%"),
    ("四川航天职业技术学院", 2020, "四川航天职业技术学院_2020_99a0ec96.pdf", 0.9312, None, 3813.40, 0.6726, 0.9418, 0.7582, None, None, None, None, None, None,
     "表11计分卡(2020列): 就业率93.12%, 本省75.82%, 月收入3813.40, 相关度67.26%, 雇主满意94.18%"),
    ("湖南外贸职业学院", 2018, "湖南外贸职业学院_2018_20ddc380.pdf", 0.8558, 2420, 2976.11, None, 0.9356, None, None, None, None, None, None, None,
     "2.6计分卡+表5(2018列): 毕业生2420人(就业2071), 就业率85.58%(非2017年92.76%), 月收入2976.11, 雇主满意93.56%"),
    ("西安健康工程职业学院", 2018, "西安健康工程职业学院_2018_87c87250.pdf", 0.9012, 81, 3400.0, None, 0.95, None, None, None, None, None, None, None,
     "表1计分卡+表5(2018列): 毕业生81人(就业71), 就业率90.12%, 月收入3400, 雇主满意95%"),
    ("上海东海职业技术学院", 2025, "上海东海职业技术学院_2025_39097cfa.pdf", 0.9536, 2783, 7718.0, 0.9017, None, 0.7488, 0.2285, 0.7183, 0.0032, 0.0418, 0.0334, 0.0582,
     "2025届就业质量年报: 毕业生2783人, 截至8月25日去向落实率95.36%(单位就业71.83%+升学22.85%), 月均收入7718元"),
    ("云南农业职业技术学院", 2024, "云南农业职业技术学院_2024_994fa089.pdf", 0.9569, 4667, 3757.0, 0.52, 0.9147, 0.8498, 0.2503, None, None, None, None, None,
     "附表1计分卡(2024列): 毕业生4667人, 落实4466人(95.69%; 正文初落率89.2%), 升学1168(25.03%), 本省84.98%, 月收入3757"),
    ("辽宁师范高等专科学校", 2023, "辽宁师范高等专科学校_2023_1db53174.pdf", 0.9301, 372, 3000.0, 0.7554, 0.9630, 0.9059, 0.3038, 0.1075, None, None, None, 0.1111,
     "2023年度报告: 首届毕业生372人, 去向落实率93.01%, 升学30.38%, 本省90.59%, 月收入3000, 雇主满意96.3%"),
    ("上海思博职业技术学院", 2025, "上海思博职业技术学院_2025_b4cd1da4.pdf", 0.9675, 2371, None, 0.8395, None, 0.7200, 0.1729, 0.7908, 0.0030, None, None, None,
     "2025年度质量报告p34: 2025届毕业生2371人, 截至8月28日落实2294人(96.75%), 单位79.08%, 升学17.29%, 本省72%, 对口83.95%"),
    ("民办合肥经济技术职业学院", 2025, "民办合肥经济技术职业学院_2025_f6ffc10b.pdf", 0.9513, None, 5009.06, 0.5821, None, 0.7328, 0.0706, None, None, None, None, None,
     "2025年度质量报告p34-36: 2025届去向落实率95.13%, 专升本7.06%, 月均收入5009.06元, 留省73.28%"),
    ("辽宁师范高等专科学校", 2025, "辽宁师范高等专科学校_2025_c8ef8f69.pdf", 0.8456, 434, None, 0.7320, None, 0.8952, 0.1751, 0.6705, None, None, None, None,
     "2025年度报告3.3+表3-2: 截至8月31日2025届毕业生434人, 初次落实率84.56%(单位291人67.05%+升学76人17.51%), 对口73.20%"),
    # --- manual_text verified (7/7 visual PNG 2018 scorecards + 3 clean text PDFs) ---
    ("商丘职业技术学院", 2018, "商丘职业技术学院_2018_67aa2426.pdf", 0.9142, 3830, 2952.0, 0.6117, 0.9830, None, None, None, None, None, None, None,
     "目视核验表21计分卡(2018列): 毕业生3830人, 截至8月31日就业率91.42%, 月收入2952, 相关度61.17%, 雇主满意98.3%"),
    ("天府新区航空旅游职业学院", 2021, "天府新区航空旅游职业学院_2021_fc9cd845.pdf", 0.9759, 290, 3078.79, 0.0950, None, None, None, None, None, None, None, None,
     "表1学生发展(2021列): 首届毕业生290人(就业283), 初次就业率97.59%, 月收入3078.79"),
    ("太原城市职业技术学院", 2018, "太原城市职业技术学院_2018_1b9b9d8a.pdf", 0.9248, 1914, 2821.65, 0.6558, 0.99, None, None, None, None, None, None, None,
     "目视核验表4.2计分卡+表5(2018列): 毕业生1914人(就业1771), 就业率92.48%, 月收入2821.65, 相关度65.58%, 雇主满意99%"),
    ("山东商业职业技术学院", 2018, "山东商业职业技术学院_2018_209f67f7.pdf", 0.9951, None, 3635.0, 0.8768, 1.0, None, None, None, None, None, None, None,
     "目视核验表3-1计分卡(2018列): 就业率99.51%, 月收入3635, 相关度87.68%, 雇主满意100%"),
    ("山西机电职业技术学院", 2018, "山西机电职业技术学院_2018_67ed927f.pdf", 0.9146, None, 3887.0, 0.8685, 1.0, None, None, None, None, None, None, None,
     "目视核验表1计分卡(2018列): 就业率91.46%, 月收入3887, 相关度86.85%, 雇主满意100%"),
    ("武汉航海职业技术学院", 2020, "武汉航海职业技术学院_2020_8f55f582.pdf", 0.4771, None, None, None, None, None, None, None, None, None, None, None,
     "2021年质量年报原文: 我校2020届毕业生就业率为47.71%"),
    ("济南职业学院", 2018, "济南职业学院_2018_26b3f8d9.pdf", 1.0, None, 2835.12, 0.8340, 0.9969, None, None, None, None, None, None, None,
     "目视核验表1-1记分卡(2018列): 就业率100%, 月收入2835.12, 相关度83.4%, 雇主满意99.69%"),
    ("石家庄人民医学高等专科学校", 2019, "石家庄人民医学高等专科学校_2019_3d0d2edf.pdf", 0.4615, 2964, None, None, None, None, None, None, None, None, None, None,
     "2020年质量年报p7原文: 2019年我校毕业2964人, 首次就业率46.15%"),
    ("重庆公共运输职业学院", 2018, "重庆公共运输职业学院_2018_1b0706fa.pdf", 0.9690, None, 3425.82, 0.7726, None, None, None, None, None, None, None, None,
     "目视核验表1计分卡(2018列): 就业率96.90%, 月收入3425.82, 相关度77.26%"),
    ("镇江市高等专科学校", 2018, "镇江市高等专科学校_2018_68b6c50f.pdf", 0.9625, None, 3686.99, None, None, None, None, None, None, None, None, None,
     "目视核验表1计分卡(2018列): 就业率96.25%, 月收入3686.99"),
    # --- 2/2 scanned PDFs visually audited ---
    ("防城港职业技术学院", 2024, "防城港职业技术学院_2024_e4c79426.pdf", 0.7929, 198, None, None, None, None, 0.2071, 0.4899, 0.0758, None, None, 0.1491,
     "目视核验2024届就业质量报告p2+p9+p10: 首届毕业生198人, 8月31日去向落实率79.29%(9月30日85.35%), 升本20.71%, 签约48.99%, 灵活7.58%, IT业14.91%"),
    ("防城港职业技术学院", 2025, "防城港职业技术学院_2025_7618a64c.pdf", 0.8606, 2798, None, None, None, None, None, None, None, None, None, None,
     "目视核验2025届就业质量报告p4+p6: 2025届毕业生2798人, 截至8月31日毕业去向落实率86.06%(截至11月25日累计95.70%)"),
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
    VOC_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    reg = {r["uni_name_cn"]: r for r in json.loads(REG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in panel}
    cands = json.loads(CANDS_JSON.read_text(encoding="utf-8"))
    file_index = {it["filename"]: it for b in ("already_t1", "parsed_hits", "manual_text", "scanned") for it in cands.get(b, [])}

    buckets: dict[str, list[pathlib.Path]] = {"hist": [], "2024": [], "2025": []}
    added_t1 = upgraded_t2 = 0
    pdf_jobs = []
    for row in VERIFIED_RECORDS:
        (u, y, fname, dest, grads, inc, match, emp_sat, home_prov, fs, direct, flex, soe, pub, it_tech, quote) = row
        it = file_index[fname]
        dst = VOC_ARCHIVE_DIR / fname
        if not dst.exists():
            shutil.copy2(it["path"], dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        if y == 2024:
            buckets["2024"].append(dst)
        elif y == 2025:
            buckets["2025"].append(dst)
        else:
            buckets["hist"].append(dst)
        if dst.suffix.lower() == ".pdf" and "防城港" not in u:
            pdf_jobs.append((u, y, "专科", dst))
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        ext_sfx = dst.suffix.lower().lstrip(".")
        method = f"campaign_as_autosync_w3b_voc_{'vlm' if '防城港' in u else ext_sfx}"
        extras = {
            "total_graduates": grads,
            "monthly_income_rmb": round(float(inc), 2) if inc is not None else None,
            "major_match_rate": _norm_rate(match),
            "employer_satisfaction": _norm_rate(emp_sat),
            "home_prov_emp_rate": _norm_rate(home_prov),
            "further_study_rate": _norm_rate(fs),
            "direct_emp_rate": _norm_rate(direct),
            "flexible_emp_rate": _norm_rate(flex),
            "soe_emp_rate": _norm_rate(soe),
            "public_sector_rate": _norm_rate(pub),
            "it_tech_ind_rate": _norm_rate(it_tech),
        }
        if ex is None:
            rec = {
                "uni_name_cn": u,
                "uni_tier": rinfo.get("uni_tier", "Vocational_College"),
                "province": rinfo.get("province", ""),
                "cohort_year": y,
                "dest_rate": _norm_rate(dest),
                "extraction_method": method,
                "source_url": it.get("source_url", ""),
                "local_archive": rel,
                "sha256": sha,
                "audit_evidence": quote[:200],
            }
            for fk, fv in extras.items():
                if fv is not None:
                    rec[fk] = fv
            panel.append(rec)
            by_key[(u, y)] = rec
            added_t1 += 1
        else:
            was_t1 = is_t1(ex.get("extraction_method", ""))
            if not (was_t1 and ex.get("dest_rate") is not None):
                ex["dest_rate"] = _norm_rate(dest)
                for fk, fv in extras.items():
                    if fv is not None:
                        ex[fk] = fv
                ex["extraction_method"] = method
                if it.get("source_url"):
                    ex["source_url"] = it["source_url"]
                ex["local_archive"] = rel
                ex["sha256"] = sha
                ex["audit_evidence"] = quote[:200]
                if not was_t1:
                    upgraded_t2 += 1

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[STEP 1 MASTER PANEL DONE] verified_input={len(VERIFIED_RECORDS)} | added_t1={added_t1} | upgraded_t2_to_t1={upgraded_t2} | total_rows={len(panel)}", flush=True)

    # P1 extraction
    p1_df = pd.read_parquet(OUT_PQ)
    existing_sy = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int)))
    existing_keys = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int), p1_df["degree_level"], p1_df["major_name_cn"]))
    NOISE_RE = re.compile(
        r"(?:学院|系$|系汇总$|学部$|书院$|分院$|校区$|教学资源库|资源库$|汇总$|合计$|总计$|小计$|"
        r"满意度|保险$|公积金|长三角|长江经济带|一带一路|珠三角|京津冀|招聘|职业道德|位数$|"
        r"^[省市县区]|市$|省$|区$|族$|兴趣|收入|行业$|职位$|单独$|用不上|不完善|相结合|"
        r"支出$|资产$|资金$|额度$|款$|课程$|平台$|帮助度$|掌握度$|满足度$|完成率$|平均水平$|"
        r"困难生|贫困|城镇|农村|建档立卡|理工类|文史类|外语类|艺体类|业率$|评教|职称|中职生|二元制|五年专|"
        r"技$|工$|学$|应$|设$|管$|服$|药$|旅$|网$|试$|会$|贸$|数$|开$|质$|信$|机器$)"
    )
    raw_new_p1 = []
    for u, y, lvl, fp in pdf_jobs:
        if (u, y) in existing_sy:
            continue
        try:
            extracted = _parse_single_pdf((str(fp), u, y))
        except Exception:
            continue
        vb = [
            dict(rec, source_pdf=str(fp.relative_to(ROOT)))
            for rec in extracted
            if _is_valid_major(str(rec.get("major_name_cn", "")).strip())
            and not NOISE_RE.search(str(rec.get("major_name_cn", "")).strip())
            and 2 <= len(str(rec.get("major_name_cn", "")).strip()) <= 22
        ]
        if len(vb) >= 3:
            raw_new_p1.extend(vb)

    ny_df = pd.read_csv(NYFED_CW).set_index("major_en")
    d12_df = pd.read_csv(DISC12_CW).drop_duplicates("discipline_cn").set_index("discipline_cn")
    clean_add, seen_new, p1_sy_added = [], set(), {}
    for r in raw_new_p1:
        key = (r["uni_name_cn"], int(r["cohort_year"]), r["degree_level"], r["major_name_cn"])
        if key in existing_keys or key in seen_new or not (0.0 <= float(r["major_dest_rate"]) <= 1.0):
            continue
        seen_new.add(key)
        rm = reg.get(r["uni_name_cn"], {})
        ny_m, disc_cn = _classify_major(r["major_name_cn"])
        r["uni_tier"], r["province"], r["discipline_cn"], r["nyfed_major_en"] = rm.get("uni_tier", "Vocational_College"), rm.get("province", ""), disc_cn, ny_m
        if ny_m in ny_df.index:
            nyr = ny_df.loc[ny_m]
            r["eloundou_alpha"], r["eloundou_beta"], r["eloundou_tool_wedge"], r["felten_lm_aioe"], r["dingel_teleworkable"] = round(float(nyr["major_eloundou_alpha"]), 4), round(float(nyr["major_eloundou_beta"]), 4), round(float(nyr["major_eloundou_tool_wedge"]), 4), round(float(nyr["major_felten_lm_aioe"]), 4), round(float(nyr["major_dingel_teleworkable"]), 4)
        elif disc_cn in d12_df.index:
            dr = d12_df.loc[disc_cn]
            r["eloundou_alpha"], r["eloundou_beta"], r["eloundou_tool_wedge"], r["felten_lm_aioe"], r["dingel_teleworkable"] = round(float(dr["disc_eloundou_alpha"]), 4), round(float(dr["disc_eloundou_beta"]), 4), round(float(dr["disc_tool_wedge"]), 4), None, round(float(dr["disc_teleworkable"]), 4)
        else:
            r["eloundou_alpha"] = r["eloundou_beta"] = r["eloundou_tool_wedge"] = r["felten_lm_aioe"] = r["dingel_teleworkable"] = None
        clean_add.append(r)
        p1_sy_added.setdefault((r["uni_name_cn"], int(r["cohort_year"])), []).append(r["major_name_cn"])

    if clean_add:
        add_df = pd.DataFrame(clean_add)
        for col in p1_df.columns:
            if col not in add_df.columns:
                add_df[col] = None
        merged_p1 = pd.concat([p1_df, add_df[p1_df.columns]], ignore_index=True).sort_values(["uni_name_cn", "cohort_year", "degree_level", "major_name_cn"]).reset_index(drop=True)
        merged_p1.to_parquet(OUT_PQ, index=False)
        merged_p1.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")
        print(f"[STEP 2 P1 DONE] +{len(clean_add)} rows across +{len(p1_sy_added)} school-years -> total={len(merged_p1)}", flush=True)
        with (ROOT / "data/offline_ingest/as_p1_added_audit.txt").open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 DONE] +0 new P1 rows.", flush=True)

    # Lossless Drive archive into exact target folders
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_as_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR, j3mod.MANIFEST_JSON = z_dir, m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    if buckets["hist"]:
        _pack_upload_group(sorted(buckets["hist"]), "campaign_as_autosync_w3b_voc_hist_files", "files", DRIVE_TECH_NET_CN, manifest, zip_index)
    if buckets["2024"]:
        _pack_upload_group(sorted(buckets["2024"]), "campaign_as_autosync_w3b_voc_2024_files", "files", DRIVE_VOC_2024, manifest, zip_index)
    if buckets["2025"]:
        _pack_upload_group(sorted(buckets["2025"]), "campaign_as_autosync_w3b_voc_2025_files", "files", DRIVE_VOC_2025, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] hist={len(buckets['hist'])} v24={len(buckets['2024'])} v25={len(buckets['2025'])}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
