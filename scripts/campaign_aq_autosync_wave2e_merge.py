#!/usr/bin/env python3
"""
campaign_aq_autosync_wave2e_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Cycle 5 / Local Agent Reach Autosync Wave-2E
(2 new autosync ZIPs at 14:48 & 14:50 BJT, 11 unique official files / 13.1 MB):
  - Applies 10 100%-verbatim-audited Tier-1 official undergrad records:
    * Fixes 西安航空学院 2018 total_graduates=2338 (vs 200 survey respondents)
    * Fixes 黑龙江工商学院 2025 fs=1.30% (vs 3.68% turnover survey) + grads=3075
    * Uses year-end 83.57% for 哈尔滨商业大学 2020 (Dec 16 official report)
    * Adds 黑龙江财经学院 2026 (2026届 early official report: 3310 grads, 90.15%)
    * Rejects 西安航空学院 2022 (official teaching report omits whole-school dest_rate)
  - Extracts P1 major rows -> `data/offline_ingest/aq_p1_added_audit.txt`
  - Losslessly archives all 10 official files to Google Drive (`DRIVE_UG_ROOT`).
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
    _parse_single_pdf,
)

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REG_JSON = ROOT / "data" / "cn_master_university_registry.json"
CANDS_JSON = ROOT / "data" / "offline_ingest" / "aq_wave2e_candidates.json"
UG_ARCHIVE_DIR = ROOT / "data" / "undergrad_quality_2018_2025" / "raw_pdfs" / "campaign_aq_autosync_w2e"

OVERRIDES: dict[tuple[str, int], dict[str, Any]] = {
    ("哈尔滨商业大学", 2020): {
        "dest": 0.8357, "grads": 5810, "fs": 0.1240,
        "quote": "2020年本科毕业生5810人，初次就业率73.04%，截至12月16日就业率83.57%，升学720人(12.40%)",
    },
    ("哈尔滨师范大学", 2024): {
        "dest": 0.8217, "grads": 8022, "fs": 0.1602, "flex": 0.4953,
        "quote": "2024年本科毕业生8022人，截至8月31日总体就业率82.17%，灵活就业49.53%，升学1220人(16.02%)",
    },
    ("西安航空学院", 2018): {
        "dest": 0.9316, "grads": 2338, "fs": 0.0739,
        "quote": "2018届本科毕业生2338人，截至8月31日总体就业率93.16%，升学161人(7.39%)",
    },
    ("西安航空学院", 2019): {
        "dest": 0.9322, "grads": 1893, "fs": 0.0662,
        "quote": "2019届本科毕业生1893人，截至8月31日总体就业率93.22%，升学120人(6.62%)",
    },
    ("西安航空学院", 2020): {
        "dest": 0.8123, "grads": 2068, "soe": 0.2626, "home_prov": 0.5936,
        "quote": "2020届本科毕业生2068人(附表7)，初次就业率81.23%，留陕59.36%，国企26.26%",
    },
    ("西安航空学院", 2021): {
        "dest": 0.8637, "grads": 2290, "home_prov": 0.5748,
        "quote": "2021年本科毕业生2290人，初次就业率86.37%(附表9)，留陕57.48%",
    },
    ("黑龙江外国语学院", 2023): {
        "dest": 0.8313, "grads": 2830, "fs": 0.0605,
        "quote": "2023年本科毕业生2830人，截至8月31日总体就业率83.13%，升学170人(6.05%)",
    },
    ("黑龙江外国语学院", 2024): {
        "dest": 0.8893, "grads": 2954,
        "quote": "2023-2024学年报告附表: 本科毕业生2954人(毕业2946人)，初次就业率88.93%(2620/2946)",
    },
    ("黑龙江工商学院", 2025): {
        "dest": 0.9262, "grads": 3075, "fs": 0.0130, "direct": 0.9005, "it_tech": 0.1346,
        "quote": "2025届毕业生3075人，截至8月31日初次去向落实率92.62%，协议就业90.05%，升学1.30%",
    },
    ("黑龙江财经学院", 2026): {
        "dest": 0.9015, "grads": 3310, "fs": 0.0112, "direct": 0.8819,
        "soe": 0.0396, "pub": 0.0286, "home_prov": 0.5189, "it_tech": 0.1185,
        "quote": "2026届毕业生3310人，截至2026年8月31日去向落实率90.15%，升学37人(1.12%)，国企3.96%，留省51.89%",
    },
}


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
    reg = {r["uni_name_cn"]: r for r in json.loads(REG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in panel}
    cands = json.loads(CANDS_JSON.read_text(encoding="utf-8"))

    final_records: dict[tuple[str, int], dict[str, Any]] = {}
    for x in cands["parsed_hits"]:
        u, y = x["uni_name_cn"], int(x["cohort_year"])
        ov = OVERRIDES[(u, y)]
        lvl = reg.get(u, {}).get("level", "本科")
        ext_sfx = pathlib.Path(x["filename"]).suffix.lower().lstrip(".")
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl,
            "dest": _norm_rate(ov["dest"]), "grads": ov.get("grads"),
            "fs": _norm_rate(ov.get("fs")), "flex": _norm_rate(ov.get("flex")),
            "direct": _norm_rate(ov.get("direct")), "soe": _norm_rate(ov.get("soe")),
            "pub": _norm_rate(ov.get("pub")), "home_prov": _norm_rate(ov.get("home_prov")),
            "it_tech": _norm_rate(ov.get("it_tech")),
            "filename": x["filename"], "path": x["path"], "source_url": x.get("source_url", ""),
            "method": f"campaign_aq_autosync_w2e_ug_{ext_sfx}", "evidence": str(ov["quote"])[:200],
        }

    staged_ug: list[pathlib.Path] = []
    added_t1 = upgraded_t2 = 0
    pdf_jobs = []
    for (u, y), rec_in in sorted(final_records.items()):
        dst = UG_ARCHIVE_DIR / rec_in["filename"]
        if not dst.exists():
            shutil.copy2(rec_in["path"], dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        staged_ug.append(dst)
        if dst.suffix.lower() == ".pdf":
            pdf_jobs.append((u, y, rec_in["level"], dst))
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        extra_fields = {
            "flexible_emp_rate": rec_in["flex"],
            "direct_emp_rate": rec_in["direct"],
            "soe_emp_rate": rec_in["soe"],
            "public_sector_rate": rec_in["pub"],
            "home_prov_emp_rate": rec_in["home_prov"],
            "it_tech_ind_rate": rec_in["it_tech"],
        }
        if ex is None:
            rec = {
                "uni_name_cn": u, "uni_tier": rinfo.get("uni_tier", "Other_Undergrad_Public"),
                "province": rinfo.get("province", ""), "cohort_year": y,
                "dest_rate": rec_in["dest"], "total_graduates": rec_in["grads"],
                "further_study_rate": rec_in["fs"], "monthly_income_rmb": None,
                "extraction_method": rec_in["method"], "source_url": rec_in["source_url"],
                "local_archive": rel, "sha256": sha, "audit_evidence": rec_in["evidence"],
            }
            for fk, fv in extra_fields.items():
                if fv is not None:
                    rec[fk] = fv
            panel.append(rec)
            by_key[(u, y)] = rec
            added_t1 += 1
        else:
            was_t1 = is_t1(ex.get("extraction_method", ""))
            if not (was_t1 and ex.get("dest_rate") is not None):
                ex["dest_rate"] = rec_in["dest"]
                if rec_in["grads"] is not None:
                    ex["total_graduates"] = rec_in["grads"]
                if rec_in["fs"] is not None:
                    ex["further_study_rate"] = rec_in["fs"]
                for fk, fv in extra_fields.items():
                    if fv is not None:
                        ex[fk] = fv
                ex["extraction_method"] = rec_in["method"]
                if rec_in["source_url"]:
                    ex["source_url"] = rec_in["source_url"]
                ex["local_archive"] = rel
                ex["sha256"] = sha
                ex["audit_evidence"] = rec_in["evidence"]
                if not was_t1:
                    upgraded_t2 += 1

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[STEP 1 MASTER PANEL DONE] verified_input={len(final_records)} | added_t1={added_t1} | upgraded_t2_to_t1={upgraded_t2} | total_rows={len(panel)}", flush=True)

    # P1 extraction
    p1_df = pd.read_parquet(OUT_PQ)
    existing_sy = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int)))
    existing_keys = set(zip(p1_df["uni_name_cn"], p1_df["cohort_year"].astype(int), p1_df["degree_level"], p1_df["major_name_cn"]))
    NOISE_RE = re.compile(
        r"(?:学院|系$|系汇总$|学部$|书院$|分院$|校区$|教学资源库|资源库$|汇总$|合计$|总计$|小计$|"
        r"满意度|保险$|公积金|长三角|长江经济带|一带一路|珠三角|京津冀|招聘|职业道德|位数$|"
        r"^[省市县区]|市$|省$|区$|族$|兴趣|收入|行业$|职位$|单独$|用不上|不完善|相结合|"
        r"支出$|资产$|资金$|额度$|款$|课程$|平台$|帮助度$|掌握度$|满足度$|完成率$|平均水平$|"
        r"困难生|贫困|城镇|农村|建档立卡|理工类|文史类|外语类|艺体类|业率$|"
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
        r["uni_tier"], r["province"], r["discipline_cn"], r["nyfed_major_en"] = rm.get("uni_tier", "Other_Undergrad_Public"), rm.get("province", ""), disc_cn, ny_m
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
        with (ROOT / "data/offline_ingest/aq_p1_added_audit.txt").open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 DONE] +0 new P1 rows.", flush=True)

    # Lossless Drive archive
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_aq_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR, j3mod.MANIFEST_JSON = z_dir, m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    _pack_upload_group(sorted(staged_ug), "campaign_aq_autosync_w2e_ug_files", "files", DRIVE_UG_ROOT, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] ug={len(staged_ug)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
