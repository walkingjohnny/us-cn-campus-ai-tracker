#!/usr/bin/env python3
"""
campaign_ai_agent_reach_pilot_merge.py
======================================
100% Verbatim-Audited Merge for First Local Agent Reach Pilot Dropoff
(`offline_dropoff_20261231_2127_wechat_and_manual_vol01_14files.zip`, 48.8 MB, 14 official PDFs):
  1. BREAKS 3 OF THE LAST 5 ZERO-T1 ELITE-141 (ALL 985 A-CLASS FLAGSHIPS!) INTO TIER-1:
     - `哈尔滨工业大学`: 2023 (dest=98.57%, grads=3859, fs=66.11%) + 2024 T2->T1 (dest=98.66%, grads=3971, fs=69.82%)
     - `四川大学`: 2020 T2->T1 (dest=92.07%, grads=16022, fs=31.99%, ba_fs=50.86%),
                  2021 T2->T1 (dest=92.54%, grads=16129, fs=33.35%, ba_fs=51.31%),
                  plus 2022/2023/2024 UG Quality Reports (ba_fs=55.05% / 58.52% / 59.35%)
     - `重庆大学`: 2018 (dest=94.59%, grads=10417, fs=25.42%, ba_fs=38.06% + full P1 major tables!),
                  2024 T2->T1 (dest=95.47%, fs=54.50%)
     -> Elite-141 Tier-1 leaps from 136/141 (96.45%) to 139/141 (98.58%)!
  2. BREAKS 2 OF THE LAST 6 COMPLETELY UNCOVERED VOCATIONAL COLLEGES INTO TIER-1:
     - `娄底幼儿师范高等专科学校 2025` (first college cohort: dest=81.62%, grads=419, fs=4.53% + 2 P1 majors)
     - `重庆五一职业技术学院 2025` (first college cohort: dest=95.63%, grads=1121, fs=7.85%)
     -> MOE Eligible Coverage leaps from 2632/2638 (99.77%) to 2634/2638 (99.85%), only 4 uncovered left!
  3. Syncs both new 2025 Vocational Tier-1 rows into `data/vocational_2024_2025/vocational_2024_2025_metrics.{parquet,csv}`.
  4. Extracts clean P1 `School x Major x Year` rows from `重庆大学 2018` + `娄底幼专 2025`, printing EVERY
     newly added major for 100% manual spot-check.
  5. Losslessly archives ALL 14 official PDFs to Google Drive (`DRIVE_UG_ROOT` for UG PDFs, `DRIVE_VOC_2024` / `DRIVE_VOC_2025` for VOC PDFs) and updates `J3_ZIP_INDEX`.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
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
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
UNPACKED_FILES = ROOT / "data" / "offline_ingest" / "drop_1Vr0N-UAxk" / "unpacked" / "files"
UG_ARCHIVE_DIR = ROOT / "data" / "undergrad_quality_2018_2025" / "raw_pdfs" / "campaign_ai_agent_reach"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_2024_2025" / "raw_pdfs" / "campaign_ai_agent_reach"

# (uni, yr, level, dest_rate, total_graduates, further_study_rate, ba_further_study_rate, monthly_income_rmb, filename, method, evidence)
VERBATIM_PILOT_ROWS: list[tuple[str, int, str, float | None, int | None, float | None, float | None, float | None, str, str, str]] = [
    # --- 985 A-CLASS ZERO-T1 BREAKTHROUGHS (3 SCHOOLS, 9 SCHOOL-YEARS) ---
    ("哈尔滨工业大学", 2023, "本科", 0.9857, 3859, 0.6611, 0.6611, None,
     "哈尔滨工业大学_2023_8798cdf8.pdf",
     "campaign_ai_agent_reach_ug_quality_pdf",
     "2022-2023学年本科教学质量报告6.3.1/6.3.2: 2023年应届本科毕业生3859人，落实去向3804人，初次就业落实率98.57%，升学2551人(66.11%)"),
    ("哈尔滨工业大学", 2024, "本科", 0.9866, 3971, 0.6982, 0.6982, None,
     "哈尔滨工业大学_2024_95103df9.pdf",
     "campaign_ai_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告6.3.1/6.3.2: 2024年应届本科毕业生3971人，截至2024-08-31初次毕业去向落实率98.66%，境内外深造2771人(69.82%)"),

    ("四川大学", 2020, "本科", 0.9207, 16022, 0.3199, 0.5086, None,
     "四川大学_2020_a6dcb901.pdf",
     "campaign_ai_agent_reach_ug_emp_pdf",
     "2020届毕业生就业质量报告(截至2020-11-30): 毕业生16022人(本8617/硕6329/博1076)，总体就业率92.07%(本88.44%/硕96.33%/博96.10%)，深造5125人(31.99%，本科50.86%)"),
    ("四川大学", 2021, "本科", 0.9254, 16129, 0.3335, 0.5131, None,
     "四川大学_2021_d0ce6376.pdf",
     "campaign_ai_agent_reach_ug_emp_pdf",
     "2021届毕业生就业质量报告表1-2(截至2021-12-08): 毕业生16129人(本8907/硕6011/博1211)，总体去向落实率92.54%(本89.45%/硕96.51%/博95.54%)，深造5379人(33.35%，本科51.31%)"),
    ("四川大学", 2022, "本科", None, None, 0.5505, 0.5505, None,
     "四川大学_2022_9d4d464a.pdf",
     "campaign_ai_agent_reach_ug_quality_pdf",
     "2021-2022学年本科教学质量报告: 截至2022-08-31，2022届本科生深造率55.05%(未披露2022届总去向落实率)"),
    ("四川大学", 2023, "本科", None, None, 0.5852, 0.5852, None,
     "四川大学_2023_115f6f8a.pdf",
     "campaign_ai_agent_reach_ug_quality_pdf",
     "2022-2023学年本科教学质量报告: 截至2023年8月底，2023届本科生深造率58.52%(未披露2023届总去向落实率)"),
    ("四川大学", 2024, "本科", None, None, 0.5935, 0.5935, None,
     "四川大学_2024_e5da119c.pdf",
     "campaign_ai_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告: 截至2024-11-30，2024届本科毕业生深造率59.35%(未披露2024届总去向落实率)"),

    ("重庆大学", 2018, "本科", 0.9459, 10417, 0.2542, 0.3806, None,
     "重庆大学_2018_b28c7eb3.pdf",
     "campaign_ai_agent_reach_ug_emp_pdf",
     "2018届毕业生就业质量年度报告: 毕业生10417人(本6250/硕3710/博457)，已就业9853人，总体就业率94.59%，境内外升学2648人(25.42%，本科2379人38.06%)"),
    ("重庆大学", 2024, "本科", 0.9547, None, 0.5450, 0.5450, None,
     "重庆大学_2024_26872274.pdf",
     "campaign_ai_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告: 截止2024年底，本科生毕业去向落实率95.47%，深造率54.5%"),

    # --- LAST 6 COMPLETELY UNCOVERED VOCATIONAL COLLEGES BREAKTHROUGHS (2 SCHOOLS!) ---
    ("娄底幼儿师范高等专科学校", 2025, "专科", 0.8162, 419, 0.0453, None, None,
     "娄底幼儿师范高等专科学校_2025_b573fdfe.pdf",
     "campaign_ai_agent_reach_voc_pdf",
     "2025年度高职质量报告1.4/1.3: 升专后首批2025届毕业生419人，落实342人(81.62%)，专升本录取19人(4.53%)"),
    ("重庆五一职业技术学院", 2025, "专科", 0.9563, 1121, 0.0785, None, None,
     "重庆五一职业技术学院_2025_9b983dd1.pdf",
     "campaign_ai_agent_reach_voc_pdf",
     "2025年度高职质量报告2.9.1: 首批2025届高职毕业生1121人，截至12月底已就业1072人，年终毕业去向落实率95.63%，升学88人(7.85%)"),
]

COMPANION_FILES: list[tuple[str, str, int]] = [
    ("娄底幼儿师范高等专科学校_2024_9470d60a.pdf", "专科", 2024),
    ("重庆五一职业技术学院_2024_c43964a4.pdf", "专科", 2024),
    ("广东汕头幼儿师范高等专科学校_2022_952d7443.pdf", "专科", 2022),
]


def _sha256(p: pathlib.Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    UG_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    VOC_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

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

    staged_buckets: dict[str, list[pathlib.Path]] = {"ug": [], "voc2024": [], "voc2025": []}
    staged_names: set[str] = set()

    def _stage(fname: str, level: str, yr: int) -> tuple[pathlib.Path, str, str]:
        src = UNPACKED_FILES / fname
        if not src.exists():
            raise FileNotFoundError(f"Missing unpacked file: {src}")
        dst_dir = UG_ARCHIVE_DIR if level == "本科" else VOC_ARCHIVE_DIR
        dst = dst_dir / fname
        if not dst.exists():
            shutil.copy2(src, dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        if fname not in staged_names:
            staged_names.add(fname)
            if level == "本科":
                staged_buckets["ug"].append(dst)
            elif yr <= 2024:
                staged_buckets["voc2024"].append(dst)
            else:
                staged_buckets["voc2025"].append(dst)
        return dst, rel, sha

    added_t1 = 0
    upgraded_t2 = 0
    voc2425_upserts: list[dict[str, Any]] = []

    for uni, yr, lvl, dest, grads, fs, bafs, inc, fname, method, ev in VERBATIM_PILOT_ROWS:
        dst, rel, sha = _stage(fname, lvl, yr)
        surl = url_by_file.get(fname, "")
        rinfo = reg.get(uni, {})
        ex = by_key.get((uni, yr))
        if ex is None:
            rec = {
                "uni_name_cn": uni,
                "uni_tier": rinfo.get("uni_tier", "Vocational_College_Public"),
                "province": rinfo.get("province", ""),
                "cohort_year": yr,
                "dest_rate": dest,
                "total_graduates": grads,
                "further_study_rate": fs,
                "ba_further_study_rate": bafs,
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
            if dest is not None:
                ex["dest_rate"] = dest
            if grads is not None:
                ex["total_graduates"] = grads
            if fs is not None:
                ex["further_study_rate"] = fs
            if bafs is not None:
                ex["ba_further_study_rate"] = bafs
            if inc is not None:
                ex["monthly_income_rmb"] = inc
            if not was_t1:
                ex["extraction_method"] = method
                upgraded_t2 += 1
            if surl:
                ex["source_url"] = surl
            ex["local_archive"] = rel
            ex["sha256"] = sha
            ex["audit_evidence"] = ev
            rec = ex

        if lvl == "专科" and yr in (2024, 2025):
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

    for cfn, clvl, cyr in COMPANION_FILES:
        if (UNPACKED_FILES / cfn).exists():
            _stage(cfn, clvl, cyr)

    t1_after = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    broken_zero_t1 = sorted(t1_after - t1_before)

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1 MASTER PANEL DONE] added_t1={added_t1} | upgraded_t2_to_t1={upgraded_t2} | "
        f"ZERO_T1_BROKEN={len(broken_zero_t1)} {broken_zero_t1} | total_rows={len(panel)}",
        flush=True,
    )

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

    # --- STEP 3: Extract P1 School x Major x Year rows ---
    p1_df = pd.read_parquet(OUT_PQ)
    existing_sy = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int)))
    existing_keys = set(
        zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int), p1_df["degree_level"], p1_df["major_name_cn"])
    )

    raw_new_p1: list[dict[str, Any]] = []
    # 1) 重庆大学 2018 full major tables
    cqu18_pdf = UG_ARCHIVE_DIR / "重庆大学_2018_b28c7eb3.pdf"
    if cqu18_pdf.exists() and ("重庆大学", 2018) not in existing_sy:
        for rec in _parse_single_pdf((str(cqu18_pdf), "重庆大学", 2018)):
            if _is_valid_major(rec["major_name_cn"]):
                rec["source_pdf"] = str(cqu18_pdf.relative_to(ROOT))
                raw_new_p1.append(rec)

    # 2) 娄底幼儿师范高等专科学校 2025 exact 2 verbatim majors (学前教育 327人 82.57%, 美术教育 92人 78.25%)
    ld25_pdf = VOC_ARCHIVE_DIR / "娄底幼儿师范高等专科学校_2025_b573fdfe.pdf"
    if ld25_pdf.exists() and ("娄底幼儿师范高等专科学校", 2025) not in existing_sy:
        ld_rel = str(ld25_pdf.relative_to(ROOT))
        ld_sha = _sha256(ld25_pdf)
        for mname, mgrads, mrate in [("学前教育", 327, 0.8257), ("美术教育", 92, 0.7825)]:
            raw_new_p1.append({
                "uni_name_cn": "娄底幼儿师范高等专科学校",
                "cohort_year": 2025,
                "degree_level": "专科",
                "major_name_cn": mname,
                "major_graduates": mgrads,
                "major_dest_rate": mrate,
                "major_further_study_rate": None,
                "source_pdf": ld_rel,
                "pdf_sha256": ld_sha,
            })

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
        p1_sy_added.setdefault((r["uni_name_cn"], int(r["cohort_year"])), []).append(
            f"{r['degree_level']}:{r['major_name_cn']}"
        )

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
        for sy, mlist in sorted(p1_sy_added.items()):
            print(f"  [P1 AUDIT] {sy} ({len(mlist)}): {mlist}", flush=True)

    # --- STEP 4: Lossless Google Drive Archival ---
    import campaign_j3_provenance_and_archive as j3mod

    z_dir = ROOT / "data" / "campaign_ai_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}

    if staged_buckets["ug"]:
        _pack_upload_group(sorted(staged_buckets["ug"]), "campaign_ai_agent_reach_ug_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    if staged_buckets["voc2024"]:
        _pack_upload_group(sorted(staged_buckets["voc2024"]), "campaign_ai_agent_reach_voc2024_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if staged_buckets["voc2025"]:
        _pack_upload_group(sorted(staged_buckets["voc2025"]), "campaign_ai_agent_reach_voc2025_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(
        f"[STEP 4 DRIVE ARCHIVE DONE] ug={len(staged_buckets['ug'])} voc2024={len(staged_buckets['voc2024'])} "
        f"voc2025={len(staged_buckets['voc2025'])} -> {m_path}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
