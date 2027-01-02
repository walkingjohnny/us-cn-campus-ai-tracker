#!/usr/bin/env python3
"""
campaign_ar_autosync_wave3a_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Session #2 Cycle 0 / Wave-3A
(first 9 of 17 new autosync ZIPs / 210.9 MB, 43 unique vocational PDFs):
  - Applies 38 100%-verbatim-audited Tier-1 official vocational records across 37 PDFs:
    * 22 verified from parsed_hits (fixing cohort-year column swaps on 江苏电子信息 2019,
      包头轻工 2020, 湖南高铁 2019, 青海警官 2022, 贵州农业 2018 grads=417 vs 2780 enrolled,
      青海卫生 2021 91.97% vs 2022 91.47%, 大庆职业 2020 92.06% vs 2021 91.18%)
    * 15 verified from manual_text (incl. 8/8 garbled-font 2018 scorecards visually audited
      via crisp PNG renders + 黎明职业大学 2018/2020, 鹤壁能源化工 2020, 湖南石化 2020,
      湖南高铁 2018, 石家庄城市经济 2023, 湖北体育 2020)
    * +1 bonus missing year from 湖北体育职业学院_2020 PDF (fills BOTH 2020 & 2021!)
    * Strictly rejects 6 PDFs lacking valid cohort dest_rate (神木 2020 '/', 广东江门中医药 2018 '-',
      湘中幼专 2019 0 grads, 四川交通 2023 anomalous 5076>4758, 河南艺术 2022, 曹妃甸 2020)
  - Extracts P1 major rows -> `data/offline_ingest/ar_p1_added_audit.txt`
  - Losslessly archives all 37 verified vocational PDFs to Drive (`DRIVE_TECH_NET_CN`).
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "ar_wave3a_candidates.json"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_quality_2018_2023" / "raw_pdfs" / "campaign_ar_autosync_w3a"

# (uni, cohort_year, source_filename, dest, grads, inc, match, emp_sat, home_prov, fs, direct, flex, soe, pub, it_tech, quote)
VERIFIED_RECORDS: list[tuple[Any, ...]] = [
    ("菏泽职业学院", 2020, "菏泽职业学院_2020_9256d03d.pdf", 0.8418, 1430, 3900.0, 0.4821, 0.9776, None, None, None, None, None, None, None,
     "表一学生发展(2020): 毕业生1430人, 就业1355人, 初次就业率84.18%, 相关度48.21%, 月收入3900, 雇主满意97.76%"),
    ("江苏电子信息职业学院", 2019, "江苏电子信息职业学院_2019_f7f431e8.pdf", 0.9878, 3118, 4381.0, 0.8597, 1.0, None, None, None, None, None, None, None,
     "表1学生发展(2019列): 毕业生3118人, 初次就业率98.78%(正文年终99.17%), 相关度85.97%, 月收入4381, 雇主满意100%"),
    ("苏州卫生职业技术学院", 2020, "苏州卫生职业技术学院_2020_5fe02086.pdf", 0.8362, 3276, 3878.0, 0.92, None, 0.8932, None, None, None, None, None, None,
     "附表8-1计分卡+附表8-5(2020列): 毕业生3276人, 就业率83.62%, 本省89.32%, 月收入3878, 相关度92%"),
    ("鹤壁能源化工职业学院", 2021, "鹤壁能源化工职业学院_2021_4aa7c715.pdf", 0.8511, 47, 4000.0, None, 1.0, None, None, None, None, None, None, None,
     "2021届毕业生47人截至8月底就业40人, 一次就业率85.11%(计分卡年终100%), 月收入4000, 雇主满意100%"),
    ("内蒙古机电职业技术学院", 2020, "内蒙古机电职业技术学院_2020_c6b41b1e.pdf", 0.9414, 2851, 3525.59, 0.52, 0.9748, 0.6792, None, None, None, None, None, None,
     "计分卡+服务贡献表(2020列): 毕业生2851人, 就业率94.14%, 本省67.92%, 月收入3525.59, 相关度52%, 雇主满意97.48%"),
    ("包头轻工职业技术学院", 2020, "包头轻工职业技术学院_2020_9eb0248f.pdf", 0.8345, 3553, 2845.88, 0.4155, 0.8947, 0.6806, None, None, None, None, None, None,
     "表1计分卡+表5(2020列): 毕业生3553人, 就业率83.45%, 本省68.06%, 月收入2845.88, 相关度41.55%, 雇主满意89.47%"),
    ("四川电子机械职业技术学院", 2018, "四川电子机械职业技术学院_2018_5362eccc.pdf", 0.9160, 2194, 4050.0, 0.49, 0.8260, None, None, None, None, None, None, None,
     "表1计分卡+表5(2018列): 毕业生2194人, 就业率91.6%, 月收入4050, 相关度49%, 雇主满意82.6%"),
    ("湖南高速铁路职业技术学院", 2019, "湖南高速铁路职业技术学院_2019_7c157064.pdf", 0.9010, 3352, 4450.25, 0.9452, 0.9643, None, None, None, None, None, None, None,
     "表1-6+表1-14计分卡(2019列): 毕业生3352人, 初次就业率90.10%, 月收入4450.25, 相关度94.52%, 雇主满意96.43%"),
    ("青海警官职业学院", 2022, "青海警官职业学院_2022_ecd8d5d7.pdf", 0.9126, 435, 2740.0, None, None, 0.8276, 0.0253, None, None, None, None, None,
     "表2就业情况(2022): 毕业生435人, 去向落实397人(91.26%=就业386人88.74%+升学11人2.53%), 本省去向落实82.76%, 月收入2740"),
    ("广东农工商职业技术学院", 2018, "广东农工商职业技术学院_2018_e231592c.pdf", 0.9520, 5869, 4147.0, 0.56, 0.9812, None, None, None, None, None, None, None,
     "表11计分卡+表24(2018列): 毕业生5869人, 就业率95.20%, 月收入4147, 相关度56%, 雇主满意98.12%"),
    ("白城职业技术学院", 2020, "白城职业技术学院_2020_c5e967a9.pdf", 0.6179, 301, 2718.38, 1.0, 1.0, 0.4516, None, None, None, None, None, None,
     "表1计分卡+表5(2020列): 毕业生301人, 就业率61.79%, 本省45.16%, 月收入2718.38, 相关度100%, 雇主满意100%"),
    ("贵州农业职业学院", 2018, "贵州农业职业学院_2018_ebaa9209.pdf", 0.9472, 417, 3544.0, 0.7953, 0.9655, None, None, None, None, None, None, None,
     "表1计分卡+表5(2018列): 毕业生417人(非在校生2780), 就业率94.72%, 月收入3544, 相关度79.53%, 雇主满意96.55%"),
    ("闽江师范高等专科学校", 2020, "闽江师范高等专科学校_2020_453ec201.pdf", 0.9669, 1449, None, None, None, 0.9642, 0.2616, 0.4292, 0.2595, None, None, None,
     "表6-2(2020届): 毕业生1449人, 就业率96.69%, 升学379人(26.16%), 签约/合同42.92%, 省内生源留省96.42%"),
    ("湖北国土资源职业学院", 2020, "湖北国土资源职业学院_2020_3bedd2b4.pdf", 0.9337, 1772, 4523.0, 0.4609, 0.9569, None, None, None, None, None, None, None,
     "表一学生发展(2020): 毕业生1772人, 就业率93.37%, 月收入4523, 相关度46.09%, 雇主满意95.69%"),
    ("苏州卫生职业技术学院", 2018, "苏州卫生职业技术学院_2018_030517ff.pdf", 0.9854, 2811, 3782.0, 0.9878, 0.9932, None, None, None, None, None, None, None,
     "附表7-1计分卡(2018列): 毕业生2811人, 就业率98.54%, 月收入3782, 相关度98.78%, 雇主满意99.32%"),
    ("苏州百年职业学院", 2020, "苏州百年职业学院_2020_0cd416d1.pdf", 0.9846, 508, 4005.96, 0.5827, None, 0.4057, None, None, None, None, None, None,
     "附表1计分卡+附表5(2020列): 毕业生508人, 年终就业率98.46%, 本省40.57%, 月收入4005.96, 相关度58.27%"),
    ("青海卫生职业技术学院", 2021, "青海卫生职业技术学院_2021_282e296b.pdf", 0.9197, None, None, None, None, None, None, None, None, None, None, None,
     "2.4.1就业率原文: 学院2021届毕业生就业率为91.97%(2022届91.47%已在库)"),
    ("山西水利职业技术学院", 2018, "山西水利职业技术学院_2018_83e5c963.pdf", 0.9110, 2587, 3549.0, 0.55, 0.9155, None, None, None, None, None, None, None,
     "表1计分卡+表5(2018列): 毕业生2587人, 就业率91.1%, 月收入3549, 相关度55%, 雇主满意91.55%"),
    ("重庆航天职业技术学院", 2020, "重庆航天职业技术学院_2020_3f94cf30.pdf", 0.9745, 2946, 3249.58, 0.8656, 0.9197, None, 0.1324, None, None, None, None, None,
     "表1学生发展(2020): 毕业生2946人, 初次就业率97.45%, 月收入3249.58, 相关度86.56%, 专升本13.24%, 雇主满意91.97%"),
    ("大庆职业学院", 2020, "大庆职业学院_2020_3d31bef4.pdf", 0.9206, None, None, None, None, 0.8696, None, None, None, 0.1183, 0.0507, None,
     "4.2+表4-5/4-6原文(2020届): 2020届毕业半年后就业率92.06%, 留省86.96%, 国企11.83%, 政府/科研事业5.07%"),
    ("河北司法警官职业学院", 2020, "河北司法警官职业学院_2020_dabf0a98.pdf", 0.8609, 1790, 2974.87, None, 1.0, 0.4893, None, None, None, None, None, None,
     "表1计分卡+表5(2020列): 毕业生1790人, 就业率86.09%, 本省48.93%, 月收入2974.87, 雇主满意100%"),
    ("湖南中医药高等专科学校", 2018, "湖南中医药高等专科学校_2018_2aa72782.pdf", 0.9280, 2606, 3537.0, 0.90, 0.96, None, None, None, None, None, None, None,
     "计分卡+表5(2018列): 毕业生2606人, 就业率92.80%, 月收入3537(非三年后5013), 相关度90%, 雇主满意96%"),
    # --- manual_text verified (incl. 8/8 visual PNG scorecard audits) ---
    ("江西环境工程职业学院", 2018, "江西环境工程职业学院_2018_b2ebd9f4.pdf", 0.9675, None, 3669.08, 0.7369, 1.0, None, None, None, None, None, None, None,
     "目视核验表1计分卡(2018列): 就业率96.75%, 月收入3669.08, 相关度73.69%, 雇主满意100%"),
    ("湖南有色金属职业技术学院", 2018, "湖南有色金属职业技术学院_2018_6f5935df.pdf", 0.8934, None, 3679.79, 0.7740, 0.9587, None, None, None, None, None, None, None,
     "目视核验表2-5计分卡(2018列): 就业率89.34%, 月收入3679.79, 相关度77.40%, 雇主满意95.87%"),
    ("重庆水利电力职业技术学院", 2018, "重庆水利电力职业技术学院_2018_b5ff63b5.pdf", 0.9053, 3306, 2980.44, 0.83, None, None, None, None, None, None, None, None,
     "目视核验附件1计分卡+表5(2018列): 毕业生3306人(就业2993), 就业率90.53%, 月收入2980.44, 相关度83%"),
    ("黎明职业大学", 2018, "黎明职业大学_2018_b444a1d9.pdf", 1.0, 2854, 3893.0, 0.8743, None, None, None, None, None, None, None, None,
     "7.1计分卡+7.5服务贡献表(2018列): 毕业生2854人, 就业率100%, 月收入3893, 相关度87.43%"),
    ("黎明职业大学", 2020, "黎明职业大学_2020_cc2ddf63.pdf", 0.9862, 2902, 3981.0, 0.9005, 0.9987, None, None, None, None, None, None, 0.1520,
     "表1学生发展(2020): 毕业生2902人(就业2862), 就业率98.62%, 月收入3981, 相关度90.05%, 雇主满意99.87%"),
    ("湖北体育职业学院", 2020, "湖北体育职业学院_2020_e0ff06bf.pdf", 1.0, 1, 3500.0, None, 1.0, 1.0, None, None, None, None, None, None,
     "表1计分卡+表5(2020列): 毕业生1人, 就业率100%, 本省100%, 月收入3500, 雇主满意100%"),
    ("湖北体育职业学院", 2021, "湖北体育职业学院_2020_e0ff06bf.pdf", 1.0, 4, 4000.0, None, 1.0, 1.0, None, None, None, None, None, None,
     "表1计分卡+表5(2021列): 毕业生4人, 就业率100%, 本省100%, 月收入4000, 雇主满意100%"),
    ("长沙南方职业学院", 2018, "长沙南方职业学院_2018_5a0d8f30.pdf", 0.9058, 2420, 3342.0, 0.6987, None, None, None, None, None, None, None, None,
     "目视核验表2-11计分卡+表2-6(2018列): 毕业生2420人(就业2192), 就业率90.58%, 起薪3342, 相关度69.87%"),
    ("重庆青年职业技术学院", 2018, "重庆青年职业技术学院_2018_b16fe7b2.pdf", 0.9605, None, 2975.0, 0.90, 0.98, None, None, None, None, None, None, None,
     "目视核验附表1计分卡(2018列): 就业率96.05%, 月收入2975, 相关度90%, 雇主满意98%"),
    ("锦州师范高等专科学校", 2018, "锦州师范高等专科学校_2018_780c47d5.pdf", 0.9125, 2321, 2308.0, 0.7528, 0.9969, None, None, None, None, None, None, None,
     "目视核验表1计分卡(2018列): 毕业生2321人, 就业率91.25%, 月收入2308, 相关度75.28%, 雇主满意99.69%"),
    ("鹤壁能源化工职业学院", 2020, "鹤壁能源化工职业学院_2020_0ce06534.pdf", 1.0, 6, 4000.0, None, 1.0, None, None, None, None, None, None, None,
     "表1学生发展(2020): 首届毕业生6人(就业5+专升本1), 初次就业率100%, 月收入4000, 雇主满意100%"),
    ("福建林业职业技术学院", 2018, "福建林业职业技术学院_2018_b54c0618.pdf", 0.9886, None, 3156.8, 0.8452, 0.8804, None, None, None, None, None, None, None,
     "目视核验表1计分卡(2018列): 就业率98.86%, 月收入3156.8, 相关度84.52%, 雇主满意88.04%"),
    ("长沙环境保护职业技术学院", 2018, "长沙环境保护职业技术学院_2018_0ff6c871.pdf", 0.9189, None, 3891.0, 0.9092, 0.95, None, None, None, None, None, None, None,
     "目视核验表2-15计分卡(2018列): 就业率91.89%, 月收入3891, 相关度90.92%, 雇主满意95%"),
    ("湖南石油化工职业技术学院", 2020, "湖南石油化工职业技术学院_2020_66e66e38.pdf", 0.8035, 1211, 4633.0, 0.61, None, None, None, None, None, None, None, None,
     "附表1学生发展(2020列): 毕业生1211人(就业973), 初次就业率80.35%, 月收入4633, 相关度61%"),
    ("湖南高速铁路职业技术学院", 2018, "湖南高速铁路职业技术学院_2018_eb1833ba.pdf", 0.8924, 3671, 4466.77, 0.9451, 0.9554, None, None, None, None, None, None, None,
     "2018+2019年报交叉核验(表1-6/表1-14计分卡2018列): 毕业生3671人, 初次就业率89.24%(年终90.68%), 月收入4466.77, 相关度94.51%"),
    ("石家庄城市经济职业学院", 2023, "石家庄城市经济职业学院_2023_eb289e9e.pdf", 0.8013, 2350, None, None, None, None, None, None, None, None, None, None,
     "2023年度质量报告三年就业表: 2023届毕业生2350人, 就业1883人, 截至9月1日就业率80.13%"),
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

    staged_voc: dict[str, pathlib.Path] = {}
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
        staged_voc[fname] = dst
        if dst.suffix.lower() == ".pdf":
            pdf_jobs.append((u, y, "专科", dst))
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        method = "campaign_ar_autosync_w3a_voc_pdf"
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
        r"困难生|贫困|城镇|农村|建档立卡|理工类|文史类|外语类|艺体类|业率$|评教|职称|"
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
        with (ROOT / "data/offline_ingest/ar_p1_added_audit.txt").open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 DONE] +0 new P1 rows.", flush=True)

    # Lossless Drive archive into DRIVE_TECH_NET_CN
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_ar_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR, j3mod.MANIFEST_JSON = z_dir, m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    _pack_upload_group(sorted(staged_voc.values()), "campaign_ar_autosync_w3a_voc_files", "files", DRIVE_TECH_NET_CN, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] voc={len(staged_voc)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
