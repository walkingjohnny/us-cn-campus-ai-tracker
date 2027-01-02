#!/usr/bin/env python3
"""
campaign_aw_autosync_wave3f_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Session #2 Cycle 4 / Wave-3F
(4 autosync ZIPs at 19:49 & 20:11 BJT / 95.5 MB, 10 unique official vocational files):
  - Applies 9 100%-verbatim-audited Tier-1 official 2024/2025 vocational records:
    * 4x 2024 VOC Tier-1 + 5x 2025 VOC Tier-1 (incl. 3 T2->T1 upgrades)
    * Major audit fixes: 广东南方 2024 (scorecard 4235/4500=94.11%, fs=7.16% vs 98.3%/16.21%),
      广东南方 2025 (94.39% vs 98.65%), 潮汕职院 2024 (2024 col 1336/1377=97.02% vs 2023 col),
      珠海艺术 2024 (scorecard 1439/1460=98.56% vs 5838 grads), 广西工商 2025 (grads=7530 vs 4439),
      长治幼专 2024 rescued from manual_text (744/890=83.60%, inc=2000)
    * Strictly rejects 广西工商_2022 PDF (mislabeled 2021 report already in T1)
  - Extracts P1 major rows -> `data/offline_ingest/aw_p1_added_audit.txt`
  - Losslessly archives all 9 PDFs to `DRIVE_VOC_2024` and `DRIVE_VOC_2025`.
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "aw_wave3f_candidates.json"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_quality_2024_2025" / "raw_pdfs" / "campaign_aw_autosync_w3f"

# (uni, year, fname, dest, grads, inc, match, emp_sat, home_prov, fs, direct, flex, soe, pub, it_tech, quote)
VERIFIED_RECORDS: list[tuple[Any, ...]] = [
    ("广东邮电职业技术学院", 2025, "广东邮电职业技术学院_2025_8e153b65.pdf", 0.9871, None, None, None, None, None, None, None, None, None, None, None,
     "2025年度质量报告: 2025届毕业生整体就业率达98.71%, 专业对口率超90%"),
    ("潮汕职业技术学院", 2025, "潮汕职业技术学院_2025_667a76ca.pdf", 0.9050, 2357, 3471.13, 0.7238, None, 0.9561, 0.0445, None, None, None, None, 0.1021,
     "2025年度质量报告2.4+3.2: 毕业生2357人, 截至9月1日落实2133人(90.5%), 升学105人(4.45%), 省内95.61%, 对口72.38%, 月薪3471.13元"),
    ("广东南方职业学院", 2024, "广东南方职业学院_2024_5f214f2a.pdf", 0.9411, 4500, 3970.0, None, 1.0, 0.8911, 0.0716, None, None, None, None, None,
     "目视核验表1计分卡+表2(2024列): 毕业生4500人, 落实4235人(94.11%), 升学322人(7.16%), 本省89.11%, 月收入3970, 用人单位满意100%"),
    ("广东南方职业学院", 2025, "广东南方职业学院_2025_eab751ea.pdf", 0.9439, 5362, 3995.0, None, None, None, 0.0595, 0.8312, 0.0367, None, None, 0.0914,
     "2025年度质量报告p53: 毕业生5362人, 落实5061人(94.39%), 直接就业83.12%, 升学319人(5.95%), 灵活3.67%, 月收入3995元"),
    ("潮汕职业技术学院", 2024, "潮汕职业技术学院_2024_bfe87268.pdf", 0.9702, 1377, 3956.54, 0.8084, None, 0.9426, 0.0167, None, None, None, None, 0.1110,
     "表14计分卡(2024列): 毕业生1377人, 落实1336人(97.02%), 升学23人(1.67%), 本省94.26%, 月收入3956.54, 对口80.84%"),
    ("珠海艺术职业学院", 2024, "珠海艺术职业学院_2024_701b6a60.pdf", 0.9856, 1460, 3774.57, None, 0.9765, 0.8550, 0.1219, None, None, None, None, None,
     "表1计分卡(2024列): 毕业生1460人, 落实1439人(98.56%; 表3-6初落率94.05%), 升学178人(12.19%), 本省85.50%, 月收入3774.57, 雇主满意97.65%"),
    ("广西工商职业技术学院", 2025, "广西工商职业技术学院_2025_90ab153c.pdf", 0.8649, 7530, None, None, None, None, 0.1708, None, None, 0.0731, None, 0.0702,
     "2025年就业质量年报第一章: 2025届毕业生总人数7530人, 截至8月31日初次去向落实率86.49%, 升学17.08%, 国企7.31%"),
    ("铁门关职业技术学院", 2025, "铁门关职业技术学院_2025_6a9227c7.pdf", 0.9914, 1592, None, None, None, None, 0.5620, None, None, None, None, None,
     "2025年度质量报告p31: 2025届高职毕业生1592人(含中职2040人), 就业率99.14%, 专升本录取率56.2%"),
    ("长治幼儿师范高等专科学校", 2024, "长治幼儿师范高等专科学校_2024_f2559623.pdf", 0.8360, 890, 2000.0, None, None, 0.5436, None, None, None, None, None, None,
     "2024年度质量报告p50+表1计分卡: 高职毕业生890人, 就业744人含升学(83.60%), 本省去向落实率54.36%, 月收入2000元"),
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
        method = "campaign_aw_autosync_w3f_voc_pdf"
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
        with (ROOT / "data/offline_ingest/aw_p1_added_audit.txt").open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 DONE] +0 new P1 rows.", flush=True)

    # Lossless Drive archive
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_aw_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR, j3mod.MANIFEST_JSON = z_dir, m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    if buckets["2024"]:
        _pack_upload_group(sorted(buckets["2024"]), "campaign_aw_autosync_w3f_voc_2024_files", "files", DRIVE_VOC_2024, manifest, zip_index)
    if buckets["2025"]:
        _pack_upload_group(sorted(buckets["2025"]), "campaign_aw_autosync_w3f_voc_2025_files", "files", DRIVE_VOC_2025, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] v24={len(buckets['2024'])} v25={len(buckets['2025'])}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
