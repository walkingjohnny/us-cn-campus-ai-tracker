#!/usr/bin/env python3
"""
campaign_ap_autosync_wave2d_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Cycle 4 / Local Agent Reach Autosync Wave-2D
(3 new autosync ZIPs at 14:31 & 14:49 BJT, 12 unique official files / 37.3 MB):
  - Applies 11 100%-verbatim-audited Tier-1 official undergrad records:
    * 10 visually audited text-parsed reports (fixing 安康学院 2020 74.51% vs "90%以上",
      辽宁传媒学院 2025 98.25% vs 2023届 96.61%, 西安航空学院 2023 fs=7.43%, etc.)
    * 1 MinerU VLM 1/1 full-OCR rescue (重庆工商大学派斯学院 2024: 83.98%, 3788 grads, fs=2.26%)
    * Rejects 1 manual_text file lacking whole-school dest_rate (西安培华学院 2023)
  - Extracts P1 major rows -> `data/offline_ingest/ap_p1_added_audit.txt`
  - Losslessly archives all 11 official files to Google Drive (`DRIVE_UG_ROOT`).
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "ap_wave2d_candidates.json"
UG_ARCHIVE_DIR = ROOT / "data" / "undergrad_quality_2018_2025" / "raw_pdfs" / "campaign_ap_autosync_w2d"

OVERRIDES: dict[tuple[str, int], dict[str, Any]] = {
    ("西安航空学院", 2023): {
        "dest": 0.8139, "grads": 2897, "fs": 0.0743,
        "quote": "2023年本科毕业生2897人，截至8月31日毕业去向落实率81.39%，升学208人(国内6.75%+出国0.68%=7.43%)",
    },
    ("四川美术学院", 2024): {
        "dest": 0.8433, "grads": 1588, "fs": 0.1574,
        "quote": "2024届本科毕业生1588人，总体就业率达84.33%，升学229人(15.74%)",
    },
    ("沈阳理工大学", 2024): {
        "dest": 0.9256, "grads": 3694, "fs": 0.3166,
        "quote": "2024年本科毕业生3694人，毕业去向落实率92.56%，升学率31.66%",
    },
    ("辽宁传媒学院", 2025): {
        "dest": 0.9825, "grads": 1830,
        "quote": "2024-2025学年报告p28: 2025届本科毕业生1830人，年终去向落实率达98.25%（非2023届96.61%）",
    },
    ("安康学院", 2018): {
        "dest": 0.9170, "grads": 3110,
        "quote": "2.1.1: 2018年本科生毕业人数3110人，就业2852人，平均总就业率91.70%",
    },
    ("安康学院", 2019): {
        "dest": 0.9117, "grads": 2809,
        "quote": "2.1.1: 截至2019年8月，2019年毕业人数2809人，就业2561人，就业率91.17%",
    },
    ("安康学院", 2020): {
        "dest": 0.7451, "grads": 3119,
        "quote": "2.1.1: 截至2020年11月，2020年毕业生3119人中2324人落实，就业率74.51%（非90%以上）",
    },
    ("西北政法大学", 2023): {
        "dest": 0.8076, "fs": 0.2843,
        "quote": "截至2023年11月，2023届本科毕业生总体就业率80.76%(落实2505人/80.75%)，升学882人(28.43%)",
    },
    ("西安培华学院", 2024): {
        "dest": 0.9120, "grads": 6181, "fs": 0.0190,
        "quote": "2024年本科毕业生6181人，毕业去向落实率91.2%，毕业生深造率1.9%",
    },
    ("重庆医科大学", 2025): {
        "dest": 0.8222, "grads": 4163, "fs": 0.4239,
        "quote": "2025年本科毕业生4163人，应届本科生初次就业率82.22%，升学率42.39%",
    },
}

MINERU_ROWS = [
    (
        "重庆工商大学派斯学院", 2024, 0.8398, 3788, 0.0226, None,
        "重庆工商大学派斯学院_2024_584960c0.pdf",
        "campaign_ap_autosync_w2d_ug_pdf_mineru_vlm",
        "MinerU VLM: 2024年本科毕业生3788人，截至8月31日总体就业率83.98%，考研2.07%+留学0.19%=2.26%",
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
    reg = {r["uni_name_cn"]: r for r in json.loads(REG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in panel}
    cands = json.loads(CANDS_JSON.read_text(encoding="utf-8"))
    file_index = {it["filename"]: it for b in ("already_t1", "parsed_hits", "manual_text", "scanned") for it in cands.get(b, [])}

    final_records: dict[tuple[str, int], dict[str, Any]] = {}
    for x in cands["parsed_hits"]:
        u, y = x["uni_name_cn"], int(x["cohort_year"])
        p = x["parsed"]
        ov = OVERRIDES.get((u, y), {})
        dest = _norm_rate(ov["dest"] if "dest" in ov else p.get("dest_rate"))
        grads = ov["grads"] if "grads" in ov else p.get("total_graduates")
        raw_fs = ov["fs"] if "fs" in ov else (p.get("further_study_rate") if p.get("further_study_rate") is not None else p.get("ba_further_study_rate"))
        fs = _norm_rate(raw_fs)
        lvl = reg.get(u, {}).get("level", "本科")
        ext_sfx = pathlib.Path(x["filename"]).suffix.lower().lstrip(".")
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl, "dest": dest, "grads": grads, "fs": fs, "inc": None,
            "filename": x["filename"], "path": x["path"], "source_url": x.get("source_url", ""),
            "method": f"campaign_ap_autosync_w2d_ug_{ext_sfx}", "evidence": str(ov.get("quote", ""))[:200],
        }
    for u, y, dest, grads, fs, inc, fname, method, ev in MINERU_ROWS:
        it = file_index[fname]
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": reg.get(u, {}).get("level", "本科"),
            "dest": _norm_rate(dest), "grads": grads, "fs": _norm_rate(fs), "inc": inc,
            "filename": fname, "path": it["path"], "source_url": it.get("source_url", ""),
            "method": method, "evidence": ev[:200],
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
        if dst.suffix.lower() == ".pdf" and "mineru" not in rec_in["method"]:
            pdf_jobs.append((u, y, rec_in["level"], dst))
        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        if ex is None:
            rec = {
                "uni_name_cn": u, "uni_tier": rinfo.get("uni_tier", "Other_Undergrad_Public"),
                "province": rinfo.get("province", ""), "cohort_year": y,
                "dest_rate": rec_in["dest"], "total_graduates": rec_in["grads"],
                "further_study_rate": rec_in["fs"], "monthly_income_rmb": rec_in["inc"],
                "extraction_method": rec_in["method"], "source_url": rec_in["source_url"],
                "local_archive": rel, "sha256": sha, "audit_evidence": rec_in["evidence"],
            }
            panel.append(rec)
            by_key[(u, y)] = rec
            added_t1 += 1
        else:
            was_t1 = is_t1(ex.get("extraction_method", ""))
            if not (was_t1 and ex.get("dest_rate") is not None):
                ex["dest_rate"] = rec_in["dest"]
                if rec_in["grads"] is not None: ex["total_graduates"] = rec_in["grads"]
                if rec_in["fs"] is not None: ex["further_study_rate"] = rec_in["fs"]
                ex["extraction_method"] = rec_in["method"]
                if rec_in["source_url"]: ex["source_url"] = rec_in["source_url"]
                ex["local_archive"] = rel
                ex["sha256"] = sha
                ex["audit_evidence"] = rec_in["evidence"]
                if not was_t1: upgraded_t2 += 1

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
        r"技$|工$|学$|应$|设$|管$|服$|药$|旅$|网$|试$|会$|贸$|数$|开$|质$|信$|机器$)"
    )
    raw_new_p1 = []
    for u, y, lvl, fp in pdf_jobs:
        if (u, y) in existing_sy: continue
        try: extracted = _parse_single_pdf((str(fp), u, y))
        except Exception: continue
        vb = [dict(rec, source_pdf=str(fp.relative_to(ROOT))) for rec in extracted
              if _is_valid_major(str(rec.get("major_name_cn","")).strip()) and not NOISE_RE.search(str(rec.get("major_name_cn","")).strip()) and 2 <= len(str(rec.get("major_name_cn","")).strip()) <= 22]
        if len(vb) >= 3: raw_new_p1.extend(vb)

    ny_df = pd.read_csv(NYFED_CW).set_index("major_en")
    d12_df = pd.read_csv(DISC12_CW).drop_duplicates("discipline_cn").set_index("discipline_cn")
    clean_add, seen_new, p1_sy_added = [], set(), {}
    for r in raw_new_p1:
        key = (r["uni_name_cn"], int(r["cohort_year"]), r["degree_level"], r["major_name_cn"])
        if key in existing_keys or key in seen_new or not (0.0 <= float(r["major_dest_rate"]) <= 1.0): continue
        seen_new.add(key)
        rm = reg.get(r["uni_name_cn"], {})
        ny_m, disc_cn = _classify_major(r["major_name_cn"])
        r["uni_tier"], r["province"], r["discipline_cn"], r["nyfed_major_en"] = rm.get("uni_tier", "Other_Undergrad_Public"), rm.get("province", ""), disc_cn, ny_m
        if ny_m in ny_df.index:
            nyr = ny_df.loc[ny_m]
            r["eloundou_alpha"], r["eloundou_beta"], r["eloundou_tool_wedge"], r["felten_lm_aioe"], r["dingel_teleworkable"] = round(float(nyr["major_eloundou_alpha"]),4), round(float(nyr["major_eloundou_beta"]),4), round(float(nyr["major_eloundou_tool_wedge"]),4), round(float(nyr["major_felten_lm_aioe"]),4), round(float(nyr["major_dingel_teleworkable"]),4)
        elif disc_cn in d12_df.index:
            dr = d12_df.loc[disc_cn]
            r["eloundou_alpha"], r["eloundou_beta"], r["eloundou_tool_wedge"], r["felten_lm_aioe"], r["dingel_teleworkable"] = round(float(dr["disc_eloundou_alpha"]),4), round(float(dr["disc_eloundou_beta"]),4), round(float(dr["disc_tool_wedge"]),4), None, round(float(dr["disc_teleworkable"]),4)
        else:
            r["eloundou_alpha"] = r["eloundou_beta"] = r["eloundou_tool_wedge"] = r["felten_lm_aioe"] = r["dingel_teleworkable"] = None
        clean_add.append(r)
        p1_sy_added.setdefault((r["uni_name_cn"], int(r["cohort_year"])), []).append(r["major_name_cn"])

    if clean_add:
        add_df = pd.DataFrame(clean_add)
        for col in p1_df.columns:
            if col not in add_df.columns: add_df[col] = None
        merged_p1 = pd.concat([p1_df, add_df[p1_df.columns]], ignore_index=True).sort_values(["uni_name_cn","cohort_year","degree_level","major_name_cn"]).reset_index(drop=True)
        merged_p1.to_parquet(OUT_PQ, index=False)
        merged_p1.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")
        print(f"[STEP 2 P1 DONE] +{len(clean_add)} rows across +{len(p1_sy_added)} school-years -> total={len(merged_p1)}", flush=True)
        with (ROOT / "data/offline_ingest/ap_p1_added_audit.txt").open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()): pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 DONE] +0 new P1 rows.", flush=True)

    # Lossless Drive archive
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_ap_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR, j3mod.MANIFEST_JSON = z_dir, m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    _pack_upload_group(sorted(staged_ug), "campaign_ap_autosync_w2d_ug_files", "files", DRIVE_UG_ROOT, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] ug={len(staged_ug)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
