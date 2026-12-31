#!/usr/bin/env python3
"""
campaign_aj_agent_reach_batch1_merge.py
=======================================
100% Verbatim-Audited Merge for Local Agent Reach Batch-1 Elite/WAF Dropoff
(`offline_dropoff_20261231_2326_wechat_and_manual_vol01_22files.zip`, 36.4 MB, 22 files):
  1. Applies 13 100%-verbatim-audited Tier-1 Elite-141 / WAF-8 Undergraduate school-years
     (10 with exact `dest_rate` + 3 with verified exact `further_study_rate`/`public_sector_rate`):
     - `华东师范大学 2025` (985 A + WAF-8, NEW 2025: dest=96.47%, grads=10010, ba_fs=59.96%)
     - `华东师范大学 2024` (985 A + WAF-8, T2->T1: dest=96.71%, grads=9434, fs=22.95%, ba_fs=58.53%)
     - `北京航空航天大学 2025` (985 A, NEW 2025: dest=95.29%, fs=78.94%)
     - `西安电子科技大学 2025` (211, T2->T1: dest=97.22%, grads=10076, fs=30.35%, ba_fs=54.10%)
     - `西安电子科技大学 2024` (211, T2->T1: dest=97.04%, grads=9751, fs=31.37%, ba_fs=54.79%)
     - `南京理工大学 2024` (211, T2->T1: dest=94.61%, grads=3974, fs=55.80%)
     - `南京理工大学 2023` (211, bonus T2->T1 from 2024 report: dest=93.47%, fs=54.39%)
     - `南京工程学院 2024` (WAF-8, T2->T1: dest=91.67%, grads=6218)
     - `南京工程学院 2023` (WAF-8, bonus T2->T1 from 2024 report: dest=97.13%)
     - `天津医科大学 2023` (211, T2->T1: dest=83.74%, grads=1218, fs=61.58%)
     - `北京理工大学 2024` (985 A, T2->T1: grads=3680, fs=71.90%, dest=None)
     - `中南财经政法大学 2024` (211, NEW: fs=52.89%, dest=None)
     - `华北电力大学 2025` (211, NEW official WeChat infographic visually audited: grads=10747,
       public_sector_rate=83.75%, dest=None since poster states ">93%")
     Strict zero-contamination audit: rejected qualitative-only reports/stories without exact
     rates (`中国人民大学 2024/2025`, `北京理工大学 2025` story, `北京大学 2025`, `中科大 2025`,
     `对外经贸 2024`, `浙江大学 2024`, `中央民族大学 2024`) while preserving official PDFs cleanly.
  2. Losslessly archives all staged official files to Google Drive (`DRIVE_UG_ROOT`) and updates `J3_ZIP_INDEX`.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import shutil
import sys
from typing import Any

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_i_archive_and_finalize import DRIVE_UG_ROOT
from campaign_j3_provenance_and_archive import ZIP_INDEX_JSON as J3_ZIP_INDEX, _pack_upload_group
from finalize_campaign_f_audit import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REG_JSON = ROOT / "data" / "cn_master_university_registry.json"
UNPACKED_FILES = ROOT / "data" / "offline_ingest" / "drop_1DPtsyQAyB" / "unpacked" / "files"
UG_ARCHIVE_DIR = ROOT / "data" / "undergrad_quality_2018_2025" / "raw_pdfs" / "campaign_aj_agent_reach"

# (uni, yr, dest_rate, total_graduates, further_study_rate, ba_further_study_rate, public_sector_rate, filename, method, evidence)
VERBATIM_AJ_ROWS: list[tuple[str, int, float | None, int | None, float | None, float | None, float | None, str, str, str]] = [
    ("华东师范大学", 2025, 0.9647, 10010, None, 0.5996, None,
     "华东师范大学_2025_24eef962.pdf",
     "campaign_aj_agent_reach_ug_emp_pdf",
     "2025年华东师范大学毕业生就业质量报告(信息公开版): 2025届毕业生10010人(全日制8259/本科3605)，截至2025-10-31全体去向落实率96.47%(全日制96.25%/本科96.67%/硕97.00%/博91.09%)，本科升学率59.96%"),
    ("华东师范大学", 2024, 0.9671, 9434, 0.2295, 0.5853, None,
     "华东师范大学_2024_0f2fa6ae.pdf",
     "campaign_aj_agent_reach_ug_emp_pdf",
     "2024年华东师范大学毕业生就业质量报告: 2024届毕业生9434人(全日制7879/本科3452)，截至2024-10-31总体去向落实率96.71%(本科96.32%/硕97.62%/博92.43%)，全日制升学率22.95%(本科58.53%)"),
    ("北京航空航天大学", 2025, 0.9529, None, 0.7894, 0.7894, None,
     "北京航空航天大学_2025_7a072cb1.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2024-2025学年北京航空航天大学相关数据公示表: 本科毕业生毕业去向落实率95.29%，本科毕业生深造率78.94%"),
    ("西安电子科技大学", 2025, 0.9722, 10076, 0.3035, 0.5410, None,
     "西安电子科技大学_2025_f4aa1e00.pdf",
     "campaign_aj_agent_reach_ug_emp_pdf",
     "2025年毕业生就业质量年度报告1.2.1/表1-5(截至2025-12): 毕业生10076人(本5399/硕4307/博370)，总体去向落实率97.22%，本科升学54.10%/研究生升学2.93%(加权总升学30.35%)"),
    ("西安电子科技大学", 2024, 0.9704, 9751, 0.3137, 0.5479, None,
     "西安电子科技大学_2024_2b2f14d5.pdf",
     "campaign_aj_agent_reach_ug_emp_pdf",
     "2024年毕业生就业质量年度报告1.2.1/表1-5(截至2024-12): 毕业生9751人(本5317/硕4086/博348)，总体去向落实率97.04%，本科升学54.79%/研究生升学3.29%(加权总升学31.37%)"),
    ("南京理工大学", 2024, 0.9461, 3974, 0.5580, 0.5580, None,
     "南京理工大学_2024_d1e56789.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告: 2024届本科毕业生3974人，毕业去向落实率94.61%，本科毕业生深造率55.80%"),
    ("南京理工大学", 2023, 0.9347, None, 0.5439, 0.5439, None,
     "南京理工大学_2024_d1e56789.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告回溯: 2023届毕业生年终毕业去向落实率93.47%，2023届本科毕业生深造率54.39%"),
    ("南京工程学院", 2024, 0.9167, 6218, None, None, None,
     "南京工程学院_2024_fdb7e4ca.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告: 2024届毕业生6218人，截至2024年8月底应届本科毕业生总体就业率91.67%"),
    ("南京工程学院", 2023, 0.9713, None, None, None, None,
     "南京工程学院_2024_fdb7e4ca.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告回溯: 2023届本科毕业生年终就业去向落实率97.13%(研究生98.46%)"),
    ("天津医科大学", 2023, 0.8374, 1218, 0.6158, 0.6158, None,
     "天津医科大学_2023_e0f43bee.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2022-2023学年本科教学质量报告5.1: 2023届本科毕业生总数1218人，其中升学750人(61.58%)，就业270人，就业率83.74%"),
    ("北京理工大学", 2024, None, 3680, 0.7190, 0.7190, None,
     "北京理工大学_2024_de77822e.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告: 2024年应届毕业生3680人，国内深造62.93%+出国(境)8.97%=总体深造率71.90%(未披露精确去向落实率)"),
    ("中南财经政法大学", 2024, None, None, 0.5289, 0.5289, None,
     "中南财经政法大学_2024_ad84b10e.pdf",
     "campaign_aj_agent_reach_ug_quality_pdf",
     "2023-2024学年本科教学质量报告p.14: 2024年本科毕业生去向为升学(含留学)的占比为52.89%(未披露精确去向落实率)"),
    ("华北电力大学", 2025, None, 10747, None, None, 0.8375,
     "华北电力大学_2025_4ee1c0c7_wximgs.pdf",
     "campaign_aj_agent_reach_wechat_visual_pdf",
     "华北电力大学官方公众号2025届毕业生就业大数据长图视觉核验(截至2025-12-31): 毕业生10747人(本5948/硕4570/博229)，机关/事业/科研/国企合计83.75%(落实率表述为'超过93%'故dest_rate留空)"),
]

COMPANION_FILES: list[str] = [
    "华北电力大学_2025_4ee1c0c7_wx.html",
]


def _sha256(p: pathlib.Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    UG_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    reg = {r["uni_name_cn"]: r for r in json.loads(REG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in panel}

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
        dst = UG_ARCHIVE_DIR / fname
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

    for uni, yr, dest, grads, fs, bafs, pubr, fname, method, ev in VERBATIM_AJ_ROWS:
        dst, rel, sha = _stage(fname)
        surl = url_by_file.get(fname, "")
        rinfo = reg.get(uni, {})
        ex = by_key.get((uni, yr))
        if ex is None:
            rec = {
                "uni_name_cn": uni,
                "uni_tier": rinfo.get("uni_tier", "211_DoubleFirstClass"),
                "province": rinfo.get("province", ""),
                "cohort_year": yr,
                "dest_rate": dest,
                "total_graduates": grads,
                "further_study_rate": fs,
                "ba_further_study_rate": bafs,
                "public_sector_rate": pubr,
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
            if pubr is not None:
                ex["public_sector_rate"] = pubr
            if not was_t1:
                ex["extraction_method"] = method
                upgraded_t2 += 1
            if surl:
                ex["source_url"] = surl
            ex["local_archive"] = rel
            ex["sha256"] = sha
            ex["audit_evidence"] = ev

    for cfn in COMPANION_FILES:
        if (UNPACKED_FILES / cfn).exists():
            _stage(cfn)

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1 MASTER PANEL DONE] added_t1={added_t1} | upgraded_t2_to_t1={upgraded_t2} | total_rows={len(panel)}",
        flush=True,
    )

    # --- STEP 2: Lossless Google Drive Archival ---
    import campaign_j3_provenance_and_archive as j3mod

    z_dir = ROOT / "data" / "campaign_aj_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}

    _pack_upload_group(sorted(staged_files), "campaign_aj_agent_reach_ug_files", "files", DRIVE_UG_ROOT, manifest, zip_index)
    # Guard against any regex misparse of Drive ID in _pack_upload_group
    # (check uploaded_manifest.json for the real ID)
    real_id = None
    for v in manifest.values():
        if isinstance(v, dict) and v.get("drive_id"):
            real_id = v["drive_id"]
        elif isinstance(v, str) and len(v) > 20 and "campaign_aj" not in v:
            real_id = v
    if real_id:
        for k, v in list(zip_index.items()):
            if isinstance(v, dict) and "campaign_aj" in str(v.get("zip_drive_id", "")):
                v["zip_drive_id"] = real_id
            elif isinstance(v, str) and "campaign_aj" in v:
                zip_index[k] = real_id

    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 2 DRIVE ARCHIVE DONE] files={len(staged_files)} -> {m_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
