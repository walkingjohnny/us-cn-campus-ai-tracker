#!/usr/bin/env python3
"""
crawl_google_direct_bank.py
===========================
Targeted harvester for Google-verified direct `.edu.cn` 《毕业生就业质量年度报告》
entry URLs (both listing pages and direct PDFs), delegating 100% of fetching,
parsing, archiving, and MinerU scanned-PDF queuing to `crawl_cn_universities_national_v2`.
"""

from __future__ import annotations

import concurrent.futures
import json
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import crawl_cn_universities_national_v2 as v2  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
SCANNED_QUEUE_JSON = ROOT / "data" / "cn_uni_scanned_queue.json"
BANK_JSON = ROOT / "data" / "google_direct_url_bank.json"


def run_one(item: dict[str, Any], reg_by_name: dict[str, dict[str, Any]]) -> dict[str, Any]:
    name = item["uni_name_cn"]
    urls = item["urls"]
    meta = reg_by_name.get(name, {})
    netloc = urllib.parse.urlparse(urls[0]).netloc
    parts = netloc.split(".")
    root_dom = meta.get("root_domain") or (".".join(parts[-3:]) if len(parts) >= 3 and parts[-2] == "edu" else netloc)
    entry = {
        "uni_name_cn": name,
        "uni_tier": item.get("uni_tier") or meta.get("uni_tier", "Regional_Applied_Public"),
        "province": item.get("province") or meta.get("province", "未知"),
        "official_url": meta.get("official_url") or f"https://www.{root_dom}/",
        "root_domain": root_dom,
        "direct_seeds": urls,
    }
    return v2.crawl_university_v2(entry)


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--bank", type=str, default=str(BANK_JSON))
    args = ap.parse_args()
    t0 = time.time()
    bank: list[dict[str, Any]] = json.loads(Path(args.bank).read_text(encoding="utf-8"))
    reg: list[dict[str, Any]] = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_by_name = {r["uni_name_cn"]: r for r in reg}

    print(f"[Google Direct Bank] Harvesting {len(bank)} curated direct-URL universities from {Path(args.bank).name} (20 workers)...", flush=True)
    all_recs: list[dict[str, Any]] = []
    all_scanned: list[dict[str, Any]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        futs = {ex.submit(run_one, b, reg_by_name): b for b in bank}
        done = 0
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            r = fut.result()
            all_recs.extend(r["records"])
            all_scanned.extend(r["scanned_pdfs"])
            if r["records"] or r["scanned_pdfs"]:
                yrs = [x["cohort_year"] for x in r["records"]]
                print(f"  [{done}/{len(bank)}] {r['status']} {r['uni_name_cn']} ({r['province']}) yrs={yrs} sc={len(r['scanned_pdfs'])}", flush=True)

    existing: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in existing}
    have_unis = {r["uni_name_cn"] for r in existing}
    added = 0
    new_unis: set[str] = set()
    for rec in all_recs:
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
        if k not in have_keys:
            have_keys.add(k)
            existing.append(rec)
            added += 1
            if rec["uni_name_cn"] not in have_unis:
                new_unis.add(rec["uni_name_cn"])
                have_unis.add(rec["uni_name_cn"])

    existing.sort(key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(existing, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(existing)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    sq: list[dict[str, Any]] = json.loads(SCANNED_QUEUE_JSON.read_text(encoding="utf-8")) if SCANNED_QUEUE_JSON.exists() else []
    sq_shas = {x.get("sha256") for x in sq}
    sq_added = 0
    for sc in all_scanned:
        if sc["sha256"] not in sq_shas:
            sq_shas.add(sc["sha256"])
            sq.append(sc)
            sq_added += 1
    SCANNED_QUEUE_JSON.write_text(json.dumps(sq, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\n[Google Direct Bank DONE in {time.time()-t0:.1f}s]")
    print(f"  Added {added} reports ({len(new_unis)} new unis) | +{sq_added} scanned PDFs queued (queue={len(sq)})")
    print(f"  Grand Total: {df['uni_name_cn'].nunique()} unis | {len(df)} reports | {df['province'].nunique()} provinces")
    print(f"  New unis: {sorted(new_unis)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
