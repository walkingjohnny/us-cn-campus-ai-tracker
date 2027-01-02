#!/usr/bin/env python3
"""
campaign_av_autosync_wave3e_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Session #2 Cycle 3 / Wave-3E
(3 autosync ZIPs at 19:28 BJT / 87.4 MB, 3 unique 2024-2025 vocational PDFs):
  - Applies 3 100%-verbatim-audited Tier-1 official vocational records:
    * 聊城职业技术学院 2024 (T2->T1: grads=6433, dest=96.08% vs rounded 96%, fs=8.67%)
    * 烟台文化旅游职业学院 2024 (dest=95.43%, home_prov=94.88%)
    * 烟台文化旅游职业学院 2025 (grads=2351, dest=95.32%, home_prov=89.61%, match=84.35%)
  - Extracts P1 major rows (if any) -> `data/offline_ingest/av_p1_added_audit.txt`
  - Losslessly archives all 3 PDFs to `DRIVE_VOC_2024` and `DRIVE_VOC_2025`.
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "av_wave3e_candidates.json"
VOC_ARCHIVE_DIR = ROOT / "data" / "vocational_quality_2024_2025" / "raw_pdfs" / "campaign_av_autosync_w3e"

VERIFIED_RECORDS: list[tuple[Any, ...]] = [
    ("聊城职业技术学院", 2024, "聊城职业技术学院_2024_f3c45fc1.pdf", 0.9608, 6433, None, 0.90, None, None, 0.0867,
     "2024年度质量年报p28合计: 2024届毕业生6433人, 落实6181人(96.08%), 升学558人(8.67%)"),
    ("烟台文化旅游职业学院", 2024, "烟台文化旅游职业学院_2024_8e236381.pdf", 0.9543, None, None, None, None, 0.9488, None,
     "2024年度质量报告p16: 2024届毕业生毕业去向落实率95.43%, 留鲁就业1248人(94.88%)"),
    ("烟台文化旅游职业学院", 2025, "烟台文化旅游职业学院_2025_c80b4d1c.pdf", 0.9532, 2351, None, 0.8435, None, 0.8961, None,
     "2025年度质量报告p25: 2025届2351名毕业生去向落实率95.32%, 留鲁1854人(89.61%), 对口率84.35%"),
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
    file_by_key = {(it["uni_name_cn"], int(it["cohort_year"])): it for it in cands["parsed_hits"]}

    buckets: dict[str, list[pathlib.Path]] = {"2024": [], "2025": []}
    added_t1 = upgraded_t2 = 0
    pdf_jobs = []
    for u, y, _fname_hint, dest, grads, inc, match, emp_sat, home_prov, fs, quote in VERIFIED_RECORDS:
        it = file_by_key[(u, y)]
        fname = it["filename"]
        dst = VOC_ARCHIVE_DIR / fname
        if not dst.exists():
            shutil.copy2(it["path"], dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        buckets[str(y)].append(dst)
        pdf_jobs.append((u, y, "专科", dst))
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        method = "campaign_av_autosync_w3e_voc_pdf"
        extras = {
            "total_graduates": grads,
            "monthly_income_rmb": round(float(inc), 2) if inc is not None else None,
            "major_match_rate": _norm_rate(match),
            "employer_satisfaction": _norm_rate(emp_sat),
            "home_prov_emp_rate": _norm_rate(home_prov),
            "further_study_rate": _norm_rate(fs),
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
        with (ROOT / "data/offline_ingest/av_p1_added_audit.txt").open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 DONE] +0 new P1 rows.", flush=True)

    # Lossless Drive archive
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_av_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR, j3mod.MANIFEST_JSON = z_dir, m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    if buckets["2024"]:
        _pack_upload_group(sorted(buckets["2024"]), "campaign_av_autosync_w3e_voc_2024_files", "files", DRIVE_VOC_2024, manifest, zip_index)
    if buckets["2025"]:
        _pack_upload_group(sorted(buckets["2025"]), "campaign_av_autosync_w3e_voc_2025_files", "files", DRIVE_VOC_2025, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] v24={len(buckets['2024'])} v25={len(buckets['2025'])}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
