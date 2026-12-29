#!/usr/bin/env python3
"""
Campaign K-7: Wildcard-DNS Blindspot Recovery (156 UG + 265 VOC = 421 schools whose
xxgk.<dom>/jwc.<dom> were skipped by DNS wildcard filters!) + UG www.<dom>/ Homepage 2-Hop Blitz
for remaining Undergrads missing 2025 Tier-1!

Stages:
  --stage discover  Probe xxgk/jwc/bksy/www homepages directly (with anti-parking verification)
  --stage fetch     Download directly with upgraded J-1B fetcher (8 threads, low-RAM)
  --stage merge     Clean merge into Master Panel & Vocational 2024-2025 export table
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import sys
import time
from collections import Counter, defaultdict
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier
from campaign_k1_provincial_hubs_and_elite import fetch_upgraded_one
from campaign_k23_2024_2026_full_blitz import _clean_root_domain, _discover_one_v2
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_k" / "k7_wildcard"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
DISC_JSONL = OUT_DIR / "k7_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "k7_fetched.jsonl"


def stage_discover() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    wilds = set(json.loads((ROOT / "data/campaign_i/i1/i1_wildcard_domains.json").read_text(encoding="utf-8")))
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    t1_yrs: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None:
            t1_yrs[r["uni_name_cn"].strip()].add(int(r["cohort_year"]))

    done_unis = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_unis.add(json.loads(ln)["uni_name_cn"])

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or uni in done_unis:
            continue
        dom = _clean_root_domain(r.get("root_domain", ""))
        if not dom:
            continue
        tier = r.get("uni_tier", "Regional_Applied_Public")
        is_ug = is_ug_tier(tier)
        have = t1_yrs.get(uni, set())
        is_wild = dom in wilds

        seeds: list[tuple[str, str]] = []
        want: list[int] = []

        if is_wild:
            want = [y for y in (2025, 2024, 2026) if y not in have] if is_ug else [y for y in (2025, 2024) if y not in have]
            if not want:
                continue
            for sub in ("xxgk", "jwc", "xwgk", "bksy", "zlb", "jy", "jiuye"):
                seeds.append((f"https://{sub}.{dom}/", f"wild_{sub}"))
            seeds.append((f"https://www.{dom}/", "wild_home"))
        elif is_ug and (2025 not in have or 2024 not in have):
            # www.<dom>/ homepage 2-hop (missed in K-3 where UG_SUBDIRS omitted "/"!)
            want = [y for y in (2025, 2024, 2026) if y not in have]
            seeds.append((f"https://www.{dom}/", "ug_home"))
            seeds.append((f"https://{dom}/", "ug_apex"))
        else:
            continue

        jobs.append({
            "group": "UG" if is_ug else "VOC",
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "root_domain": dom,
            "target_years": want,
            "seed_urls": seeds,
        })

    print(f"[K-7 DISCOVER] Total jobs={len(jobs)} (wildcard+ug_home)", flush=True)
    t0 = time.time()
    done = 0
    unis_hit = 0
    total_hits = 0
    with DISC_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=40) as ex:
            futs = {ex.submit(_discover_one_v2, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    res = fut.result()
                except Exception:
                    j = futs[fut]
                    res = {"group": j["group"], "uni_name_cn": j["uni_name_cn"], "uni_tier": j["uni_tier"], "province": j["province"], "hits": []}
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                fh.write(json.dumps(res, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 150 == 0 or done == len(jobs):
                    print(f"  [K-7 DISC {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | unis_hit={unis_hit} | report_links={total_hits}", flush=True)
    print(f"[K-7 DISCOVER DONE in {time.time()-t0:.1f}s] unis_hit={unis_hit} | report_links={total_hits}", flush=True)
    return 0


def stage_fetch() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    VOC_HTML_DIR.mkdir(parents=True, exist_ok=True)

    import campaign_k1_provincial_hubs_and_elite as k1mod
    k1mod.UG_PDF_DIR = UG_PDF_DIR
    k1mod.VOC_PDF_DIR = VOC_PDF_DIR
    k1mod.UG_HTML_DIR = UG_HTML_DIR
    k1mod.VOC_HTML_DIR = VOC_HTML_DIR

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_t1_dest = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))

    jobs = []
    seen = set()
    for ln in DISC_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        for h in o.get("hits", []):
            key = (o["uni_name_cn"], int(h["cohort_year"]))
            if key in have_t1_dest or key in done_keys or key in seen:
                continue
            seen.add(key)
            jobs.append({
                "group": o["group"],
                "uni_name_cn": o["uni_name_cn"],
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": int(h["cohort_year"]),
                "url": h["url"],
                "via": h.get("via", "k7"),
            })

    print(f"[K-7 FETCH] Jobs={len(jobs)}", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    stats = Counter()
    done = 0
    with FETCHED_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            futs = {ex.submit(fetch_upgraded_one, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    j = futs[fut]
                    rec = {"group": j["group"], "uni_name_cn": j["uni_name_cn"], "cohort_year": j["cohort_year"], "status": f"exc:{type(e).__name__}", "metrics": {}}
                stats[rec["status"]] += 1
                fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 40 == 0 or done == len(jobs):
                    print(f"  [K-7 FETCH {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | pdf_ok={stats['pdf_ok']} html_ok={stats['html_ok']} imggallery={stats['pdf_imggallery']} scanned={stats['pdf_scanned']} no_dest={stats['pdf_no_dest']}", flush=True)
    print(f"[K-7 FETCH DONE in {time.time()-t0:.1f}s] {dict(stats.most_common(12))}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCHED_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    added = upgraded = enriched = 0
    by_grp_yr = Counter()

    for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "html_ok"):
            continue
        m = o.get("metrics") or {}
        dr = m.get("dest_rate")
        if dr is None:
            continue
        fv = float(dr) / 100.0 if float(dr) > 1.0 else float(dr)
        if not (0.55 <= fv < 0.998):
            continue
        uni = o["uni_name_cn"].strip()
        yr = int(o["cohort_year"])
        mth = f"{'undergrad' if o['group']=='UG' else 'vocational'}_campaign_k7_{o.get('raw_format') or 'pdf'}"
        clean_m = {}
        for k, v in m.items():
            if v is None:
                continue
            if k in RATE_COLS:
                rv = float(v) / 100.0 if float(v) > 1.0 else float(v)
                if 0.0 <= rv <= 1.0:
                    clean_m[k] = round(rv, 4)
            else:
                clean_m[k] = v
        clean_m["dest_rate"] = round(fv, 4)

        ex_row = by_key.get((uni, yr))
        if ex_row is not None:
            if is_t1(ex_row.get("extraction_method", "")) and ex_row.get("dest_rate") is not None:
                continue
            was_t2 = not is_t1(ex_row.get("extraction_method", ""))
            for k, v in clean_m.items():
                if k == "dest_rate" or ex_row.get(k) is None or was_t2:
                    ex_row[k] = v
            ex_row["source_url"] = o.get("source_url", "")
            ex_row["sha256"] = o.get("sha256", "")
            ex_row["local_archive"] = o.get("local_archive", "")
            ex_row["raw_format"] = o.get("raw_format", "pdf")
            ex_row["raw_bytes"] = o.get("raw_bytes")
            ex_row["extraction_method"] = mth
            ex_row["audit_note"] = f"campaign_k7 | {o.get('via','')}"
            if was_t2:
                upgraded += 1
            else:
                enriched += 1
        else:
            by_key[(uni, yr)] = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": o.get("local_archive", ""),
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes"),
                "extraction_method": mth,
                "audit_note": f"campaign_k7_new | {o.get('via','')}",
                **clean_m,
            }
            added += 1
        by_grp_yr[(o["group"], yr)] += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[K-7 MERGE DONE] added={added} | upgraded_T2={upgraded} | enriched_T1={enriched} | by_grp_yr={dict(by_grp_yr)} | Master={len(df)} | VOC_2425={len(voc_df)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["discover", "fetch", "merge"])
    args = ap.parse_args()
    if args.stage == "discover":
        return stage_discover()
    if args.stage == "fetch":
        return stage_fetch()
    return stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
