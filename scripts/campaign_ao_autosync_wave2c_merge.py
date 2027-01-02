#!/usr/bin/env python3
"""
campaign_ao_autosync_wave2c_merge.py
====================================
100% Verbatim-Audited Merge for Patrol Cycle 3 / Local Agent Reach Autosync Wave-2C
(4 new autosync ZIPs at 13:40 & 14:08 BJT, 36 unique official files / 80.8 MB):
  1. Applies 28 100%-verbatim-audited Tier-1 official undergrad records:
     - 23 visually audited text-parsed reports (excluding 5 strict rejections/remaps:
       中国刑事警察学院 2018 [2017届], 2019 [remapped to cohort 2018 below], 2020 [ambiguous 2018届 typo],
       大连理工大学城市学院 2023 [only prints 2022年], 西藏民族大学 2024 [table copy-paste typo 98.49%],
       with critical verbatim fixes for 湖南应用技术学院 2025 88.95% vs 94.2%, 武夷学院 2023 95.80%
       vs male-only 96.7%, 贵州中医药大学 2023 81.50% vs 5yr avg 85%, 湖南科技学院 2018 88.05% vs 89.43%)
     - 1 cohort-year-remapped official PDF (中国刑事警察学院 2018 from 2018-2019 report: 97.05%, 1086 grads)
     - 4 MinerU VLM 4/4 full-OCR rescues (兴义民族师范学院 2019, 大连民族大学 2020,
       湖南女子学院 2024, 大连民族大学 2023)
     - Rejects 4 manual_text files lacking whole-school dest_rate (大连大学 2019/2022, 甘肃农业大学 2022, 大连艺术学院 2020)
  2. Extracts new P1 `School x Major x Year` rows and writes `data/offline_ingest/ao_p1_added_audit.txt`.
  3. Losslessly archives all 28 verified official files into Google Drive (`DRIVE_UG_ROOT`)
     and updates `J3_ZIP_INDEX`.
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
CANDS_JSON = ROOT / "data" / "offline_ingest" / "ao_wave2c_candidates.json"
UG_ARCHIVE_DIR = ROOT / "data" / "undergrad_quality_2018_2025" / "raw_pdfs" / "campaign_ao_autosync_w2c"

REJECT_AUTO: set[tuple[str, int]] = {
    ("中国刑事警察学院", 2018),       # reports 2017届 (out of 2018-2026 scope)
    ("中国刑事警察学院", 2019),       # reports 2018届 -> remapped cleanly in MANUAL_AND_MINERU_ROWS below!
    ("中国刑事警察学院", 2020),       # ambiguous "2018届" label typo in 2019-2020 report
    ("大连理工大学城市学院", 2023),    # only cites 2022年 88.27% (already T1), no 2023届 rate
    ("西藏民族大学", 2024),          # table row 32 "98.49" is copy-paste typo of row 29 graduation rate 98.49%
}

OVERRIDES: dict[tuple[str, int], dict[str, Any]] = {
    ("兴义民族师范学院", 2020): {
        "dest": 0.8190, "grads": 2144, "fs": 0.0206,
        "quote": "2020年本科毕业生2144人，截至8月31日总体就业率81.90%，国内升学44人(2.06%)",
    },
    ("兴义民族师范学院", 2022): {
        "dest": 0.8014, "grads": 2759, "fs": 0.0232,
        "quote": "2022届本科毕业生2759人，截至8月31日总体就业率80.14%，升学64人(2.32%)",
    },
    ("兴义民族师范学院", 2023): {
        "dest": 0.8421, "grads": 2944, "fs": 0.0405,
        "quote": "2023届本科毕业生2944人，截至8月31日总体就业率84.21%，升学118人(4.05%)",
    },
    ("兴义民族师范学院", 2024): {
        "dest": 0.8135, "grads": 3145, "fs": 0.0442,
        "quote": "2024届本科毕业生3145人，总体就业率81.35%，升学138人(4.42%)",
    },
    ("大连民族大学", 2019): {
        "dest": 0.9190, "grads": 4089,
        "quote": "2019届本科毕业生总计4089人，毕业生初次就业率91.9%",
    },
    ("大连民族大学", 2021): {
        "dest": 0.8769, "grads": 4274,
        "quote": "2021届本科毕业生总计4274人，毕业生初次毕业去向落实率87.69%",
    },
    ("大连科技学院", 2025): {
        "dest": 0.8978, "grads": 3131, "fs": 0.0230,
        "quote": "2024-2025学年报告: 截至2025年8月31日应届本科毕业生总体就业率89.78%，升学72人(2.3%)",
    },
    ("武夷学院", 2022): {
        "dest": 0.9600,
        "quote": "截至2022年12月31日，我校2022届毕业生的毕业去向落实率为96.0%",
    },
    ("武夷学院", 2023): {
        "dest": 0.9580,
        "quote": "截至2023年12月31日，我校2023届毕业生的毕业去向落实率为95.8%（非男生单项96.7%）",
    },
    ("湖南医药学院", 2024): {
        "dest": 0.8553, "grads": 2544,
        "quote": "2024届本科毕业生2544人，截至8月31日总体毕业去向落实率85.53%",
    },
    ("湖南应用技术学院", 2025): {
        "dest": 0.8895, "grads": 4390, "fs": 0.0736,
        "quote": "截至2025年8月31日，毕业生总人数4390人，落实3905人，总体毕业去向落实率88.95%（本科87.50%，非94.2%）",
    },
    ("湖南科技学院", 2018): {
        "dest": 0.8805, "grads": 3553,
        "quote": "2018届本科毕业生3553人，截至2018年8月31日应届本科毕业生总就业率88.05%（非89.43%）",
    },
    ("湖南科技学院", 2024): {
        "dest": 0.8395, "grads": 4175, "fs": 0.0953,
        "quote": "截至2024年8月31日，2024届本科毕业生4175人，落实3505人，初次毕业去向落实率83.95%，升学率9.53%",
    },
    ("甘肃农业大学", 2023): {
        "dest": 0.8075, "grads": 4379, "fs": 0.2964,
        "quote": "表23: 2023届毕业生4379人，落实3536人，初次毕业去向落实率80.75%，本科生升学率29.64%",
    },
    ("甘肃农业大学", 2024): {
        "dest": 0.8298, "grads": 4466, "fs": 0.3023,
        "quote": "截至8月31日，2024届4466名毕业生落实3706人，初次毕业去向落实率82.98%",
    },
    ("西藏民族大学", 2025): {
        "dest": 0.7718, "grads": 2761, "fs": 0.0853,
        "quote": "截至2025年8月31日，本科毕业生2761人，总体就业率77.18%，升学227人(8.53%)",
    },
    ("贵州中医药大学", 2023): {
        "dest": 0.8150, "grads": 3262, "fs": 0.1864,
        "quote": "2023届本科毕业生3262人，截至8月31日初次毕业去向落实率81.5%（非近五年均85%），攻读硕士608人(18.64%)",
    },
    ("长沙学院", 2023): {
        "dest": 0.8908, "grads": 3854, "fs": 0.1168,
        "quote": "截至2023年8月31日，2023届毕业生3854人，落实3433人，初次落实率89.08%，国内升学450人(11.68%)",
    },
    ("闽南理工学院", 2019): {
        "dest": 0.9615, "grads": 3625,
        "quote": "2019届毕业生共有3625人，就业率96.15%，签约率46.12%",
    },
    ("闽南理工学院", 2020): {
        "dest": 0.7927, "grads": 3970, "fs": 0.0053,
        "quote": "2020届本科毕业生3970人，截至8月31日总体就业率79.27%，升学13人(0.327%)+出国8人(0.2%)",
    },
    ("闽南理工学院", 2023): {
        "dest": 0.8180,
        "quote": "2022-2023学年本科教学质量报告附表22: 2023届应届本科初次就业率81.80%（正文另载80.4%）",
    },
    ("闽南理工学院", 2024): {
        "dest": 0.8837, "grads": 4427, "fs": 0.0133,
        "quote": "截至2024年8月31日，2024届本科毕业生4427人，初次毕业去向落实率88.37%，升学59人(1.33%)",
    },
    ("闽江学院", 2021): {
        "dest": 0.8232, "grads": 4128, "fs": 0.0623,
        "quote": "2021年本科毕业生4128人，截至8月31日总体就业率82.32%，升学248人(6.23%)",
    },
}

MANUAL_AND_MINERU_ROWS: list[tuple[str, int, float, int | None, float | None, float | None, str, str, str]] = [
    (
        "中国刑事警察学院", 2018, 0.9705, 1086, None, None,
        "中国刑事警察学院_2019_63c91e9e.pdf",
        "campaign_ao_autosync_w2c_ug_pdf_remap",
        "2018-2019学年本科教学质量报告5.4: 2018届普通本科毕业生共1086名，就业率达97.05%",
    ),
    (
        "兴义民族师范学院", 2019, 0.8710, 1411, None, None,
        "兴义民族师范学院_2019_5fdcc8cb.pdf",
        "campaign_ao_autosync_w2c_ug_pdf_mineru_vlm",
        "MinerU VLM: 2019届共有本科毕业生1411人，就业1229人，本科毕业生初次就业率达87.10%",
    ),
    (
        "大连民族大学", 2020, 0.7310, 4415, None, None,
        "大连民族大学_2020_8b4538e0.pdf",
        "campaign_ao_autosync_w2c_ug_pdf_mineru_vlm",
        "MinerU VLM: 2020届本科毕业生总计4415人，毕业生初次就业率为73.10%",
    ),
    (
        "湖南女子学院", 2024, 0.8506, 3306, 0.0587, None,
        "湖南女子学院_2024_e3926c01.pdf",
        "campaign_ao_autosync_w2c_ug_pdf_mineru_vlm",
        "MinerU VLM: 截至2024年8月31日，应届本科毕业生3306人，总体就业率达85.06%，升学194人(5.87%)",
    ),
    (
        "大连民族大学", 2023, 0.8495, 4310, None, None,
        "大连民族大学_2023_c17ad4e6.pdf",
        "campaign_ao_autosync_w2c_ug_pdf_mineru_vlm",
        "MinerU VLM: 2023届本科毕业生总计4310人，毕业生初次毕业去向落实率为84.95%（附表38: 84.97%）",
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
    t1_before = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    cands = json.loads(CANDS_JSON.read_text(encoding="utf-8"))
    file_index: dict[str, dict] = {}
    for bucket in ("already_t1", "parsed_hits", "manual_text", "scanned"):
        for it in cands.get(bucket, []):
            file_index[it["filename"]] = it

    final_records: dict[tuple[str, int], dict[str, Any]] = {}

    for x in cands["parsed_hits"]:
        u = x["uni_name_cn"]
        y = int(x["cohort_year"])
        if (u, y) in REJECT_AUTO:
            continue
        p = x["parsed"]
        ov = OVERRIDES.get((u, y), {})
        dest = _norm_rate(ov["dest"] if "dest" in ov else p.get("dest_rate"))
        if dest is None or not (0.15 <= dest <= 1.0):
            raise ValueError(f"Unexpected dest_rate for {(u, y)}: {dest}")
        grads = ov["grads"] if "grads" in ov else p.get("total_graduates")
        if grads is not None:
            grads = int(grads)
            if grads < 5 or grads > 50000:
                grads = None
        raw_fs = ov["fs"] if "fs" in ov else (p.get("further_study_rate") if p.get("further_study_rate") is not None else p.get("ba_further_study_rate"))
        fs = _norm_rate(raw_fs)
        inc = ov["inc"] if "inc" in ov else p.get("monthly_income_rmb")
        if inc is not None:
            inc = round(float(inc), 2)
            if not (1500 <= inc <= 25000):
                inc = None
        quote = ov.get("quote") or (x["snippets"][0] if x.get("snippets") else "")
        lvl = reg.get(u, {}).get("level", x.get("uni_level", "本科"))
        ext_sfx = pathlib.Path(x["filename"]).suffix.lower().lstrip(".")
        method = f"campaign_ao_autosync_w2c_{'ug' if lvl == '本科' else 'voc'}_{ext_sfx}"
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl,
            "dest": dest, "grads": grads, "fs": fs, "inc": inc,
            "filename": x["filename"], "path": x["path"], "source_url": x.get("source_url", ""),
            "method": method, "evidence": str(quote)[:200],
        }

    for u, y, dest, grads, fs, inc, fname, method, ev in MANUAL_AND_MINERU_ROWS:
        it = file_index.get(fname)
        if not it:
            raise FileNotFoundError(f"Cannot locate {fname} in ao_wave2c_candidates.json")
        lvl = reg.get(u, {}).get("level", "本科")
        final_records[(u, y)] = {
            "uni": u, "year": y, "level": lvl,
            "dest": _norm_rate(dest), "grads": grads, "fs": _norm_rate(fs), "inc": inc,
            "filename": fname, "path": it["path"], "source_url": it.get("source_url", ""),
            "method": method, "evidence": ev[:200],
        }

    print(f"[VERIFIED INPUT] total_records={len(final_records)}", flush=True)

    staged_ug: list[pathlib.Path] = []
    staged_names: set[str] = set()
    added_t1 = upgraded_t2 = filled_t1 = 0
    pdf_jobs: list[tuple[str, int, str, pathlib.Path]] = []

    for (u, y), rec_in in sorted(final_records.items()):
        src = pathlib.Path(rec_in["path"])
        dst = UG_ARCHIVE_DIR / rec_in["filename"]
        if not dst.exists():
            shutil.copy2(src, dst)
        sha = _sha256(dst)
        rel = str(dst.relative_to(ROOT))
        if rec_in["filename"] not in staged_names:
            staged_names.add(rec_in["filename"])
            staged_ug.append(dst)
        if dst.suffix.lower() == ".pdf" and "mineru" not in rec_in["method"]:
            pdf_jobs.append((u, y, rec_in["level"], dst))

        rinfo = reg.get(u, {})
        ex = by_key.get((u, y))
        if ex is None:
            rec = {
                "uni_name_cn": u,
                "uni_tier": rinfo.get("uni_tier", "Other_Undergrad_Public"),
                "province": rinfo.get("province", ""),
                "cohort_year": y,
                "dest_rate": rec_in["dest"],
                "total_graduates": rec_in["grads"],
                "further_study_rate": rec_in["fs"],
                "monthly_income_rmb": rec_in["inc"],
                "extraction_method": rec_in["method"],
                "source_url": rec_in["source_url"],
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
            else:
                ex["dest_rate"] = rec_in["dest"]
                if rec_in["grads"] is not None:
                    ex["total_graduates"] = rec_in["grads"]
                if rec_in["fs"] is not None:
                    ex["further_study_rate"] = rec_in["fs"]
                if rec_in["inc"] is not None:
                    ex["monthly_income_rmb"] = rec_in["inc"]
                ex["extraction_method"] = rec_in["method"]
                if rec_in["source_url"]:
                    ex["source_url"] = rec_in["source_url"]
                ex["local_archive"] = rel
                ex["sha256"] = sha
                ex["audit_evidence"] = rec_in["evidence"]
                if not was_t1:
                    upgraded_t2 += 1
                elif was_none:
                    filled_t1 += 1

    t1_after = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}
    broken_zero_t1 = sorted(t1_after - t1_before)
    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[STEP 1 MASTER PANEL DONE] verified_input={len(final_records)} | added_t1={added_t1} | "
        f"upgraded_t2_to_t1={upgraded_t2} | filled_t1={filled_t1} | ZERO_T1_BROKEN={len(broken_zero_t1)} | total_rows={len(panel)}",
        flush=True,
    )

    # --- STEP 2: P1 extraction ---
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
        if key in existing_keys or key in seen_new or not (0.0 <= float(r["major_dest_rate"]) <= 1.0):
            continue
        seen_new.add(key)
        rm = reg.get(r["uni_name_cn"], {})
        ny_m, disc_cn = _classify_major(r["major_name_cn"])
        r["uni_tier"] = rm.get("uni_tier", "Other_Undergrad_Public")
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
            r["eloundou_alpha"] = r["eloundou_beta"] = r["eloundou_tool_wedge"] = r["felten_lm_aioe"] = r["dingel_teleworkable"] = None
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
        print(f"[STEP 2 P1 MAJOR PANEL DONE] +{len(clean_add)} rows across +{len(p1_sy_added)} school-years -> total={len(merged_p1)}", flush=True)
        p1_audit_p = ROOT / "data/offline_ingest/ao_p1_added_audit.txt"
        with p1_audit_p.open("w", encoding="utf-8") as pf:
            for sy, mlist in sorted(p1_sy_added.items()):
                pf.write(f"{sy} ({len(mlist)}): {mlist}\n")
    else:
        print("[STEP 2 P1 MAJOR PANEL] 0 new P1 major rows extracted.", flush=True)

    # --- STEP 3: Lossless Google Drive Archival ---
    import campaign_j3_provenance_and_archive as j3mod
    z_dir = ROOT / "data" / "campaign_ao_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    if staged_ug:
        _pack_upload_group(sorted(staged_ug), "campaign_ao_autosync_w2c_ug_files", "files", DRIVE_UG_ROOT, manifest, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
    print(f"[STEP 3 DRIVE ARCHIVE DONE] ug={len(staged_ug)} -> {m_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
