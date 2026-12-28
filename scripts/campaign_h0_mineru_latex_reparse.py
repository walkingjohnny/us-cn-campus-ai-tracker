#!/usr/bin/env python3
"""
Campaign H-0: Re-parse ALL completed MinerU v4 Cloud VLM batches across Campaign G & Campaign F
with LaTeX math unwrapping (`$97.05\%$` -> `97.05%`), HTML <table>/<td> stripping,
CJK line-wrap despacing, comma-integer normalization, and upgraded extract_precision_dest_rate
+ extract_voc_scorecard_ratio — zero additional MinerU API credits!
"""
from __future__ import annotations

import io
import json
import os
import pathlib
import re
import sys
import zipfile
from collections import Counter
from typing import Any

import pandas as pd
import requests

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import extract_voc_scorecard_ratio
from harvest_undergrad_quality_reports import extract_undergrad_metrics
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields
from rescue_campaign_f_pending_local import RATE_COLS, extract_precision_dest_rate, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

BATCH_FILES = [
    ("G", ROOT / "data" / "campaign_g" / "mineru_batches_g.json"),
    ("F_UG", ROOT / "data" / "undergrad_quality" / "campaign_f" / "mineru_batches_f.json"),
    ("F_VOC", ROOT / "data" / "vocational_2024_2025" / "campaign_f_deep" / "mineru_batches_voc_f.json"),
]
OUT_JSONL = ROOT / "data" / "campaign_h" / "h0_mineru_latex_reparsed.jsonl"
MINERU_API_BASE = "https://mineru.net/api/v4"


def clean_mineru_markdown(md: str) -> str:
    # 1. Unwrap HTML tables cleanly
    t = re.sub(r"</tr\s*>", "\n", md, flags=re.I)
    t = re.sub(r"</t[dh]\s*>", " ", t, flags=re.I)
    t = re.sub(r"<[^>]+>", " ", t)
    # 2. Unwrap LaTeX math tokens: `$97.05\%$` / `\(97.05\%\)` -> `97.05%`
    t = re.sub(r"\$\s*([^$\n]{1,40}?)\s*\$", r"\1", t)
    t = t.replace(r"\%", "%").replace("℅", "%").replace("％", "%")
    t = re.sub(r"\\mathrm\{([^}]+)\}", r"\1", t)
    t = re.sub(r"\\text\{([^}]+)\}", r"\1", t)
    t = re.sub(r"\\,", "", t)
    # 3. Remove thousands commas inside 4-6 digit ints
    t = re.sub(r"(\d),(\d{3})(?!\d)", r"\1\2", t)
    # 4. Collapse spaces between CJK chars
    t = re.sub(r"(?<=[\u4e00-\u9fff])[ \t]+(?=[\u4e00-\u9fff])", "", t)
    return t


def parse_clean_md(md: str, yr: int, is_ug: bool) -> tuple[dict[str, Any], str]:
    txt = clean_mineru_markdown(md)
    m1 = extract_undergrad_metrics(txt, cohort_year=yr) if is_ug else extract_vocational_metrics_v2(txt, index_year=yr)
    m2 = extract_structural_fields(txt, is_undergrad=is_ug)
    merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
    if not is_ug:
        m_sc = extract_voc_scorecard_ratio(txt, cohort_year=yr)
        for k, v in m_sc.items():
            if v is not None and (merged.get(k) is None or k == "dest_rate"):
                merged[k] = v
    snip = ""
    if merged.get("dest_rate") is None:
        dr, snip = extract_precision_dest_rate(txt, is_undergrad=is_ug)
        if dr is not None:
            merged["dest_rate"] = dr
    # Guard extreme dest_rate values (<50% or >=99.8%) by re-running precision extractor
    dr_cur = merged.get("dest_rate")
    if dr_cur is not None:
        fv = float(dr_cur)
        if fv > 1.0:
            fv /= 100.0
        if fv < 0.55 or fv >= 0.998:
            dr2, snip2 = extract_precision_dest_rate(txt, is_undergrad=is_ug)
            if dr2 is not None:
                fv2 = float(dr2) / 100.0 if float(dr2) > 1.0 else float(dr2)
                if 0.55 <= fv2 < 0.998:
                    merged["dest_rate"] = round(fv2, 4)
                    snip = snip2
                else:
                    merged.pop("dest_rate", None)
            else:
                merged.pop("dest_rate", None)
    return merged, snip


def main() -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        print("ERROR: MINERU_API_KEY not set", file=sys.stderr)
        return 1
    hdrs = {"Authorization": f"Bearer {api_key}"}

    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    # Only fetch & reparse MinerU items whose (uni, year) still lacks Tier-1 dest_rate!
    have_t1_dest = {
        k for k, r in by_key.items()
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    OUT_JSONL.parent.mkdir(parents=True, exist_ok=True)
    reparsed = []
    for src_tag, bf in BATCH_FILES:
        if not bf.exists():
            continue
        batches = json.loads(bf.read_text(encoding="utf-8"))
        for b in batches:
            bid = b["batch_id"]
            item_map = {it["data_id"]: it for it in b.get("items", [])}
            # Check if any item in this batch still needs T1 dest_rate
            need_ids = set()
            for did, it in item_map.items():
                uni = (it.get("uni_name_cn") or "").strip()
                yr = int(it.get("cohort_year") or 0)
                if uni and yr and (uni, yr) not in have_t1_dest:
                    need_ids.add(did)
            if not need_ids:
                continue
            r = requests.get(f"{MINERU_API_BASE}/extract-results/batch/{bid}", headers=hdrs, timeout=30)
            ex_list = ((r.json()).get("data") or {}).get("extract_result") or []
            ready = [x for x in ex_list if x.get("state") == "done" and x.get("data_id") in need_ids and x.get("full_zip_url")]
            print(f"[H-0 {src_tag}] batch {bid}: need={len(need_ids)} | ready_to_reparse={len(ready)}", flush=True)
            for x in ready:
                did = x["data_id"]
                meta = item_map[did]
                uni = meta["uni_name_cn"].strip()
                yr = int(meta["cohort_year"])
                lvl = reg_map.get(uni, {}).get("level", "")
                grp = meta.get("group") or ("VOC" if (src_tag == "F_VOC" or lvl == "专科") else "UG")
                is_ug = grp == "UG"
                try:
                    zr = requests.get(x["full_zip_url"], timeout=45)
                    if zr.status_code != 200:
                        continue
                    md_text = ""
                    with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                        for name in zf.namelist():
                            if name.endswith(".md"):
                                md_text += zf.read(name).decode("utf-8", "ignore") + "\n"
                except Exception:
                    continue
                if len(md_text) < 200:
                    continue
                m, snip = parse_clean_md(md_text, yr, is_ug)
                rec = {
                    "src_tag": src_tag,
                    "data_id": did,
                    "group": grp,
                    "uni_name_cn": uni,
                    "uni_tier": reg_map.get(uni, {}).get("uni_tier", meta.get("uni_tier", "")),
                    "province": reg_map.get(uni, {}).get("province", meta.get("province", "")),
                    "cohort_year": yr,
                    "pdf_url": meta.get("url", ""),
                    "sha256": meta.get("sha256", ""),
                    "local_pdf": meta.get("local_pdf", ""),
                    "text_len": len(md_text),
                    "metrics": m,
                    "audit_snippet": snip,
                }
                reparsed.append(rec)
                if m.get("dest_rate") is not None or m.get("total_graduates") is not None or m.get("further_study_rate") is not None:
                    print(f"  [H-0] {uni} {yr} ({grp}): dest={m.get('dest_rate')} grads={m.get('total_graduates')} fs={m.get('further_study_rate')}", flush=True)

    with open(OUT_JSONL, "w", encoding="utf-8") as fout:
        for rec in reparsed:
            fout.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # Merge cleanly into panel + VOC 24-25 table
    added = upgraded = filled_dest = enriched = 0
    by_gy = Counter()
    voc_add_rows = []
    for rec in reparsed:
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
        m = rec["metrics"]
        clean_m: dict[str, Any] = {}
        for mk, mv in m.items():
            if mv is None:
                continue
            if mk in RATE_COLS:
                fv = float(mv)
                if 1.0 < fv <= 100.0:
                    fv /= 100.0
                if 0.0 <= fv <= 1.0:
                    clean_m[mk] = round(fv, 4)
            elif mk == "monthly_income_rmb":
                fv = float(mv)
                if 1200.0 <= fv <= 35000.0:
                    clean_m[mk] = round(fv, 2)
            else:
                clean_m[mk] = mv
        if clean_m.get("further_study_rate") is None and clean_m.get("ba_further_study_rate") is not None:
            clean_m["further_study_rate"] = clean_m["ba_further_study_rate"]
        if clean_m.get("ba_further_study_rate") is None and clean_m.get("further_study_rate") is not None:
            clean_m["ba_further_study_rate"] = clean_m["further_study_rate"]
        if not any(clean_m.get(c) is not None for c in ("dest_rate", "total_graduates", "further_study_rate", "grad_rate", "monthly_income_rmb")):
            continue

        tag = f"{'undergrad' if rec['group']=='UG' else 'vocational'}_campaign_h0_mineru_latex"
        cur = by_key.get(k)
        if cur is None:
            by_key[k] = {
                "uni_name_cn": k[0],
                "uni_tier": rec["uni_tier"],
                "province": rec["province"],
                "cohort_year": k[1],
                "source_url": rec["pdf_url"],
                "sha256": rec["sha256"] or None,
                "local_archive": rec["local_pdf"] or None,
                "extraction_method": tag,
                **clean_m,
            }
            added += 1
            by_gy[(rec["group"], k[1])] += 1
        elif not is_t1(cur.get("extraction_method", "")):
            cur["source_url"] = rec["pdf_url"] or cur.get("source_url")
            if rec["sha256"]:
                cur["sha256"] = rec["sha256"]
            if rec["local_pdf"]:
                cur["local_archive"] = rec["local_pdf"]
            cur["extraction_method"] = tag
            for mk, mv in clean_m.items():
                if mv is not None:
                    cur[mk] = mv
            upgraded += 1
            by_gy[(rec["group"], k[1])] += 1
        else:
            ch = False
            if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
                cur["dest_rate"] = clean_m["dest_rate"]
                filled_dest += 1
                by_gy[(rec["group"], k[1])] += 1
                ch = True
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        if rec["group"] == "VOC" and k[1] in (2024, 2025):
            voc_add_rows.append({
                "uni_name_cn": k[0],
                "uni_tier": rec["uni_tier"],
                "province": rec["province"],
                "cohort_year": k[1],
                "pdf_url": rec["pdf_url"],
                "page_url": "",
                "pdf_sha256": rec["sha256"],
                "source_method": tag,
                **clean_m,
            })

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    for r in out_rows:
        for col in RATE_COLS:
            v = r.get(col)
            if v is not None:
                assert 0.0 <= float(v) <= 1.0, f"Bad rate {r['uni_name_cn']} {r['cohort_year']} {col}={v}"
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    if VOC_PQ.exists() and voc_add_rows:
        vdf = pd.read_parquet(VOC_PQ)
        dedup_voc = {(vr["uni_name_cn"], int(vr["cohort_year"])): vr for vr in voc_add_rows}
        existing_idx = {(str(u), int(y)): i for i, (u, y) in enumerate(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))}
        to_add = []
        enr_v = 0
        for vk, vr in dedup_voc.items():
            if vk not in existing_idx:
                to_add.append(vr)
            else:
                idx = existing_idx[vk]
                row_ch = False
                for col, val in vr.items():
                    if val is None or col in ("uni_name_cn", "cohort_year", "uni_tier", "province"):
                        continue
                    if col in vdf.columns and (pd.isna(vdf.at[idx, col]) or str(vdf.at[idx, col]).strip() == ""):
                        vdf.at[idx, col] = val
                        row_ch = True
                if row_ch:
                    enr_v += 1
        if to_add:
            vdf = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
        if to_add or enr_v:
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            print(f"  [H-0 VOC Table] added={len(to_add)} enriched={enr_v} total={len(vdf)}", flush=True)

    print(
        f"[H-0 LaTeX MinerU Reparse DONE]\n"
        f"  reparsed={len(reparsed)} | added={added} | upgraded={upgraded} | filled_dest={filled_dest} | enriched={enriched}\n"
        f"  by_(group,year)={dict(sorted(by_gy.items()))} | total_panel={len(out_rows)}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
