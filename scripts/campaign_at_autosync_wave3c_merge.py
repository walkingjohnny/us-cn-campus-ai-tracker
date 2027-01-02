#!/usr/bin/env python3
"""
campaign_at_autosync_wave3c_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Session #2 Cycle 1 / Wave-3C
(6 autosync ZIPs / 172.1 MB, 18 unique 2024-2025 vocational PDFs):
  - Applies 17 100%-verbatim-audited Tier-1 official 2024/2025 vocational records:
    * 7x 2025 VOC Tier-1 + 10x 2024 VOC Tier-1 (incl. 5 T2->T1 upgrades)
    * Visual scorecard audit fixes: 长春信息技术 2024 (84.98% vs 74%), 天津石油 2024 (95.83% vs 96%),
      民办四川天一 2024 (89.18% rescued from manual_text), 眉山职院 2024 (95.18% vs 73.42%),
      安徽中医药 2024 (inc=3810 vs 2024), 四川国际标榜 2024 (grads=4332 vs 1170),
      西昌民族幼专 2025 (grads=1820 vs 2474), 民办四川天一 2025 (fs=6.96% vs 2024's 6.05%),
      四川电子机械 2025 (home_prov=78.56% vs 41.43%)
    * Strictly rejects 天府新区信息职业学院 2025 (copy-pasted 2021 stats, no 2025 scorecard)
  - Extracts P1 major rows -> `data/offline_ingest/at_p1_added_audit.txt`
  - Losslessly archives all 17 PDFs to `DRIVE_VOC_2024` and `DRIVE_VOC_2025`.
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "at_wave3c_candidates.json"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_quality_2024_2025" / "raw_pdfs" / "campaign_at_autosync_w3c"

# (uni, year, fname, dest, grads, inc, match, emp_sat, home_prov, fs, direct, flex, soe, pub, it_tech, quote)
VERIFIED_RECORDS: list[tuple[Any, ...]] = [
    ("四川长江职业学院", 2025, "四川长江职业学院_2025_aa078ba1.pdf", 0.9028, 6067, 4567.0, 0.95, None, 0.8033, 0.0621, 0.8177, 0.0073, None, None, None,
     "表1-4(2025列): 2025届毕业生6067人, 落实5477人(90.28%), 协议合同81.77%, 升学377人(6.21%), 本省直接就业80.33%, 月收入4567"),
    ("长春信息技术职业学院", 2024, "长春信息技术职业学院_2024_b11ccbb9.pdf", 0.8498, 1817, 3554.0, 0.66, 0.9018, 0.6100, 0.1299, None, None, None, None, None,
     "目视核验表1计分卡(2024列): 毕业生1817人, 落实1544人(84.98%), 升学236人(12.99%), 本省61.00%, 月收入3554"),
    ("长春师范高等专科学校", 2025, "长春师范高等专科学校_2025_6915e09a.pdf", 0.9032, 2468, None, 0.4447, None, 0.9400, 0.4445, 0.4562, None, None, None, None,
     "2025质量年报2.6.2+p34: 毕业生2468人, 截至8月31日去向落实率90.32%(单位45.62%+升学44.45%), 省内94.00%"),
    ("安徽中医药高等专科学校", 2024, "安徽中医药高等专科学校_2024_d3735e0b.pdf", 0.9240, 3015, 3810.0, None, None, None, 0.5672, None, None, None, None, 0.0431,
     "2024年度质量报告+表2-7: 2024届毕业生3015人, 去向落实率92.40%, 升学56.72%, 平均月收入3810元"),
    ("四川信息职业技术学院", 2025, "四川信息职业技术学院_2025_614ff673.pdf", 0.9540, None, None, 0.8791, None, 0.7510, 0.1218, 0.8296, None, None, None, 0.1090,
     "2025年度质量报告3.2: 去向落实率95.4%, 协议合同82.96%, 升学12.18%, 四川本地75.1%, 信息技术服务业10.9%"),
    ("四川国际标榜职业学院", 2024, "四川国际标榜职业学院_2024_e465009d.pdf", 0.9078, 4332, None, None, None, None, None, None, None, None, None, 0.0974,
     "2024年度质量报告: 2024届高职毕业生总数4332人, 截至8月31日就业率90.78%"),
    ("四川护理职业学院", 2024, "四川护理职业学院_2024_6d7478ef.pdf", 0.9515, 3257, None, 0.8578, 0.9583, 0.8691, 0.1486, None, None, None, None, None,
     "2024年度质量报告2.5.2: 毕业生3257人, 就业3099人(95.15%), 专升本484人(14.86%), 省内86.91%, 对口85.78%, 用人单位满意95.83%"),
    ("四川电子机械职业技术学院", 2025, "四川电子机械职业技术学院_2025_2510098a.pdf", 0.9768, 2625, None, None, None, 0.7856, 0.1029, 0.7486, None, 0.0792, None, 0.1737,
     "2025届就业质量年报表1-5: 毕业生2625人, 落实2564人(97.68%), 签协议74.86%, 升学10.29%, 四川78.56%, 国企7.92%, IT业17.37%"),
    ("四川长江职业学院", 2024, "四川长江职业学院_2024_e78d7e76.pdf", 0.9453, 4110, 4280.0, None, 0.9537, 0.8582, 0.0869, 0.8416, 0.0019, None, None, None,
     "2024年度报告p8: 毕业生4110人, 截至12月31日落实3885人(94.53%), 协议合同84.16%, 升学8.69%, 省内85.82%, 月收入4280"),
    ("民办四川天一学院", 2025, "民办四川天一学院_2025_66044979.pdf", 0.8732, 3778, 3044.0, None, None, 0.6551, 0.0696, None, None, None, None, None,
     "表01计分卡+表02(2025): 毕业生3778人, 截至8月31日落实3299人(87.32%), 升学263人(6.96%), 本省65.51%, 月收入3044"),
    ("绵阳职业技术学院", 2024, "绵阳职业技术学院_2024_b7c1656a.pdf", 0.9639, 3855, None, 0.7777, None, 0.8099, 0.2324, None, None, None, None, None,
     "2024年度质量报告p42: 2024届毕业生3855人, 初次就业3716人(含升本896人=23.24%), 初次就业率96.39%, 省内80.99%"),
    ("西昌民族幼儿师范高等专科学校", 2025, "西昌民族幼儿师范高等专科学校_2025_3c8785d9.pdf", 0.8577, 1820, 3500.0, None, None, 0.8939, 0.3890, None, None, None, None, None,
     "目视核验表1计分卡(2025列): 毕业生1820人, 落实1561人(85.77%), 升学708人(38.90%), 本省89.39%, 月收入3500"),
    ("天津机电职业技术学院", 2025, "天津机电职业技术学院_2025_0d5e16c0.pdf", 0.9089, 3724, None, 0.6392, None, 0.6896, 0.0382, None, None, None, None, None,
     "2025年度报告表1-3+p36: 2025届毕业生3724人, 截至9月1日去向落实率90.89%, 升学158人(3.82%), 留省68.96%, 对口63.92%"),
    ("天津石油职业技术学院", 2024, "天津石油职业技术学院_2024_552125b2.pdf", 0.9583, 3214, 4962.0, 0.8570, None, 0.3370, 0.0286, 0.0977, None, None, None, 0.1682,
     "目视核验表1计分卡(2024列): 毕业生3214人, 落实3080人(95.83%), 升学92人(2.86%), 本省33.70%, 月收入4962"),
    ("安徽中澳科技职业学院", 2024, "安徽中澳科技职业学院_2024_2f3644c2.pdf", 0.9577, 2035, 4439.88, None, 1.0, 0.7409, 0.1283, 0.8010, 0.0103, None, None, None,
     "附件1计分卡(2024): 毕业生2035人, 落实1949人(95.77%; 正文95.54%), 升学261人(12.83%), 单位80.10%, 本省74.09%, 月收入4439.88"),
    ("眉山职业技术学院", 2024, "眉山职业技术学院_2024_7324c2ef.pdf", 0.9518, 3380, 3000.0, 0.6953, 0.9445, 0.9518, 0.2577, None, None, None, None, None,
     "表1计分卡(2024列): 毕业生3380人, 落实3217人(95.18%; 正文95.40%), 升学871人(25.77%), 本省95.18%, 对口69.53%, 单位满意94.45%"),
    ("民办四川天一学院", 2024, "民办四川天一学院_2024_02b3fcd6.pdf", 0.8918, 2404, 3850.0, None, None, 0.8918, 0.0894, 0.6289, None, None, None, None,
     "目视核验表1计分卡(2024列): 毕业生2404人, 落实2144人(89.18%), 升学215人(8.94%), 本省89.18%, 月收入3850"),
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

    buckets: dict[str, list[pathlib.Path]] = {"2024": [], "2025": []}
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
        buckets[str(y)].append(dst)
        pdf_jobs.append((u, y, "专科", dst))
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        method = "campaign_at_autosync_w3c_voc_pdf"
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
        with (ROOT / "data/offline_ingest/at_p1_added_audit.txt").open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 DONE] +0 new P1 rows.", flush=True)

    # Lossless Drive archive into exact target folders
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_at_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR, j3mod.MANIFEST_JSON = z_dir, m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    if buckets["2024"]:
        _pack_upload_group(sorted(buckets["2024"]), "campaign_at_autosync_w3c_voc_2024_files", "files", DRIVE_VOC_2024, manifest, zip_index)
    if buckets["2025"]:
        _pack_upload_group(sorted(buckets["2025"]), "campaign_at_autosync_w3c_voc_2025_files", "files", DRIVE_VOC_2025, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] v24={len(buckets['2024'])} v25={len(buckets['2025'])}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
