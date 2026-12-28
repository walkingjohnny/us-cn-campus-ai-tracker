#!/usr/bin/env python3
"""
mineru_eol_emp_reports.py
=========================
Submits the high-value China-CDN `free.eol.cn` & `.edu.cn` dedicated 2018-2025 university
Graduate Employment Quality Annual Report PDFs (from `eol_direct_pdf_queue.json`) directly
to MinerU Official v4 Cloud VLM Batch API (`model_version="vlm"`, `page_ranges="1-16"`),
incrementally harvests completed Markdown, extracts all 10 structural employment metrics,
and merges cleanly into `config/cn_uni_employment_panel.json` with strict [0.0, 1.0] invariants.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
import json
import os
import sys
import time
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from normalize_and_clean_panel import norm_prov  # noqa: E402
from harvest_undergrad_quality_reports import extract_undergrad_metrics, mineru_md_to_clean_lines  # noqa: E402
from remine_structural_fields_all_corpus import extract_structural_fields  # noqa: E402

OUT_DIR = ROOT / "data" / "eol_emp_reports"
QUEUE_JSON = OUT_DIR / "eol_direct_pdf_queue.json"
PENDING_JSON = OUT_DIR / "mineru_pending_batches.json"
RESULTS_JSONL = OUT_DIR / "mineru_results.jsonl"

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

MINERU_POST = "https://mineru.net/api/v4/extract/task/batch"
MINERU_GET = "https://mineru.net/api/v4/extract-results/batch/{batch_id}"

RATE_COLS = (
    "dest_rate",
    "further_study_rate",
    "ba_further_study_rate",
    "direct_emp_rate",
    "flexible_emp_rate",
    "soe_emp_rate",
    "public_sector_rate",
    "home_prov_emp_rate",
    "it_tech_ind_rate",
)
ELITE_TIERS = {
    "985_DoubleFirstClass_A",
    "985_DoubleFirstClass_B",
    "211_DoubleFirstClass",
    "211_DoubleFirstClass_Eng",
    "DoubleFirstClass",
}


def _norm_prop(v: Any, lo: float = 0.002, hi: float = 1.0) -> float | None:
    if v is None or pd.isna(v):
        return None
    f = float(v)
    if f > 1.0:
        if f <= 100.0:
            f = f / 100.0
        else:
            return None
    return round(f, 4) if lo <= f <= hi else None


def stage_submit(batch_size: int = 40, max_batches: int = 6) -> None:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("MINERU_API_KEY not set!")

    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    done_urls: set[str] = set()
    if RESULTS_JSONL.exists():
        for ln in RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_urls.add(json.loads(ln)["pdf_url"])
    pending: dict[str, Any] = json.loads(PENDING_JSON.read_text(encoding="utf-8")) if PENDING_JSON.exists() else {}
    for b in pending.values():
        for it in b.get("items", []):
            done_urls.add(it["pdf_url"])

    raw_q = json.loads(QUEUE_JSON.read_text(encoding="utf-8"))
    queue = []
    seen = set()
    for item in raw_q:
        pu = item["pdf_url"]
        if pu in done_urls or pu in seen:
            continue
        p_low = urlparse(pu).path.lower()
        if not p_low.endswith(".pdf") or "viewer.html" in p_low:
            continue
        key = (item["uni_name_cn"], int(item["cohort_year"]))
        cur = by_key.get(key)
        is_new = cur is None
        needs_fields = is_new or any(cur.get(c) is None for c in ("dest_rate", "it_tech_ind_rate", "soe_emp_rate", "flexible_emp_rate", "further_study_rate"))
        if not needs_fields:
            continue
        seen.add(pu)
        is_elite = reg_map.get(item["uni_name_cn"], {}).get("uni_tier") in ELITE_TIERS
        item["_prio"] = (0 if is_new else 1, 0 if is_elite else 1, -int(item["cohort_year"]))
        queue.append(item)

    queue.sort(key=lambda x: x["_prio"])
    print(f"[EOL MinerU Submit] High-value PDF queue={len(queue)} (new_cells={sum(1 for x in queue if x['_prio'][0]==0)})", flush=True)

    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {api_key}"}
    submitted = 0
    for start in range(0, len(queue), batch_size):
        if submitted >= max_batches:
            break
        chunk = queue[start : start + batch_size]
        files_p, items_m = [], []
        for rec in chunk:
            did = f"eol_{hashlib.md5(rec['pdf_url'].encode()).hexdigest()[:12]}"
            files_p.append({"url": rec["pdf_url"], "data_id": did, "page_ranges": "1-16"})
            items_m.append({
                "data_id": did,
                "uni_name_cn": rec["uni_name_cn"],
                "cohort_year": int(rec["cohort_year"]),
                "pdf_url": rec["pdf_url"],
                "url": rec["url"],
            })
        body = {"files": files_p, "model_version": "vlm", "enable_table": True, "enable_formula": False}
        for att in range(3):
            r = requests.post(MINERU_POST, headers=headers, json=body, timeout=30)
            if r.status_code == 429:
                print("  [MinerU] HTTP 429, backing off 30s...", flush=True)
                time.sleep(30)
                continue
            js = r.json()
            if r.status_code == 200 and js.get("code") == 0:
                bid = js["data"]["batch_id"]
                pending[bid] = {"batch_id": bid, "submitted_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "items": items_m}
                PENDING_JSON.write_text(json.dumps(pending, ensure_ascii=False, indent=2), encoding="utf-8")
                submitted += 1
                print(f"  [MinerU] Submitted batch {submitted}: {bid} ({len(chunk)} PDFs)", flush=True)
                break
            else:
                print(f"  [MinerU ERR] {r.status_code} {js}", flush=True)
                time.sleep(10)
        if start + batch_size < len(queue) and submitted < max_batches:
            time.sleep(65)


def stage_harvest_and_merge(wait_seconds: int = 90) -> None:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}

    pending: dict[str, Any] = json.loads(PENDING_JSON.read_text(encoding="utf-8")) if PENDING_JSON.exists() else {}
    harvested_ids: set[str] = set()
    if RESULTS_JSONL.exists():
        for ln in RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                r = json.loads(ln)
                if r.get("data_id"):
                    harvested_ids.add(r["data_id"])

    headers = {"Authorization": f"Bearer {api_key}"}
    deadline = time.time() + wait_seconds
    while pending:
        still_open = False
        new_any = False
        for bid in list(pending.keys()):
            binfo = pending[bid]
            meta_by_id = {it["data_id"]: it for it in binfo["items"]}
            r = requests.get(MINERU_GET.format(batch_id=bid), headers=headers, timeout=30)
            js = r.json()
            if r.status_code != 200 or js.get("code") != 0:
                still_open = True
                continue
            elist = js.get("data", {}).get("extract_result", [])
            states = defaultdict(int)
            for er in elist:
                states[er.get("state", "unknown")] += 1
            in_prog = sum(v for k, v in states.items() if k not in ("done", "failed"))
            ready = [er for er in elist if er.get("state") in ("done", "failed") and er.get("data_id") not in harvested_ids]
            print(f"  [EOL MinerU] batch {bid}: {dict(states)} | new_ready={len(ready)}", flush=True)

            if ready:
                def _dl(er: dict[str, Any]) -> dict[str, Any]:
                    meta = meta_by_id.get(er.get("data_id", ""), {})
                    out = dict(meta)
                    out["mineru_state"] = er.get("state")
                    zurl = er.get("full_zip_url")
                    if er.get("state") == "done" and zurl:
                        try:
                            zr = requests.get(zurl, timeout=45)
                            zf = zipfile.ZipFile(io.BytesIO(zr.content))
                            mdn = next((n for n in zf.namelist() if n.endswith("full.md")), None)
                            clean = mineru_md_to_clean_lines(zf.read(mdn).decode("utf-8", "ignore") if mdn else "")
                            nm = meta.get("uni_name_cn", "")
                            yr = int(meta.get("cohort_year") or 2021)
                            is_ug = reg_map.get(nm, {}).get("level") == "本科"
                            m1 = extract_undergrad_metrics(clean, cohort_year=yr)
                            m2 = extract_structural_fields(clean, is_undergrad=is_ug)
                            out["metrics"] = {
                                "total_graduates": m1.get("total_graduates"),
                                "dest_rate": _norm_prop(m1.get("dest_rate"), 0.15, 1.0),
                                "further_study_rate": _norm_prop(m1.get("ba_further_study_rate") or m2.get("further_study_rate"), 0.005, 0.95),
                                "ba_further_study_rate": _norm_prop(m1.get("ba_further_study_rate") or (m2.get("ba_further_study_rate") if is_ug else None), 0.005, 0.95),
                                "direct_emp_rate": _norm_prop(m2.get("direct_emp_rate"), 0.05, 0.985),
                                "flexible_emp_rate": _norm_prop(m2.get("flexible_emp_rate"), 0.002, 0.70),
                                "soe_emp_rate": _norm_prop(m2.get("soe_emp_rate"), 0.005, 0.85),
                                "public_sector_rate": _norm_prop(m2.get("public_sector_rate"), 0.005, 0.80),
                                "home_prov_emp_rate": _norm_prop(m1.get("home_prov_emp_rate") or m2.get("home_prov_emp_rate"), 0.05, 0.99),
                                "it_tech_ind_rate": _norm_prop(m2.get("it_tech_ind_rate"), 0.005, 0.75),
                            }
                        except Exception:
                            out["metrics"] = {}
                    else:
                        out["metrics"] = {}
                    return out

                with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
                    res = list(ex.map(_dl, ready))
                with RESULTS_JSONL.open("a", encoding="utf-8") as fh:
                    for h in res:
                        fh.write(json.dumps(h, ensure_ascii=False) + "\n")
                        if h.get("data_id"):
                            harvested_ids.add(h["data_id"])
                new_any = True
                ok_c = sum(1 for x in res if x.get("mineru_state") == "done")
                dr_c = sum(1 for x in res if (x.get("metrics") or {}).get("dest_rate") is not None)
                it_c = sum(1 for x in res if (x.get("metrics") or {}).get("it_tech_ind_rate") is not None)
                print(f"    -> Harvested {len(res)} (done={ok_c}, dest_rate={dr_c}, it_tech={it_c})", flush=True)

            if in_prog == 0:
                del pending[bid]
                PENDING_JSON.write_text(json.dumps(pending, ensure_ascii=False, indent=2), encoding="utf-8")
                print(f"  [EOL MinerU] CLOSED {bid}", flush=True)
            else:
                still_open = True
        if not pending or not still_open or time.time() >= deadline:
            break
        time.sleep(15 if new_any else 20)

    # Merge all done MinerU EOL PDF results into master panel
    if not RESULTS_JSONL.exists():
        return
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    added = upgraded = enriched = 0
    fills = Counter()

    def _is_t1(m: str) -> bool:
        ml = (m or "").lower()
        return ("gaokao_cn" not in ml) and ("eol_official" not in ml) and ("dxsbb" not in ml)

    for ln in RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        rec = json.loads(ln)
        if rec.get("mineru_state") != "done":
            continue
        nm = (rec.get("uni_name_cn") or "").strip()
        yr = int(rec.get("cohort_year") or 0)
        if not nm or not (2018 <= yr <= 2025) or nm not in reg_map:
            continue
        m = rec.get("metrics") or {}
        if not any(v is not None for v in m.values()):
            continue
        rm = reg_map[nm]
        key = (nm, yr)
        new_row = {
            "uni_name_cn": nm,
            "uni_tier": rm.get("uni_tier", ""),
            "province": norm_prov(rm.get("province", "")),
            "cohort_year": yr,
            "total_graduates": m.get("total_graduates"),
            "dest_rate": m.get("dest_rate"),
            "further_study_rate": m.get("further_study_rate"),
            "ba_further_study_rate": m.get("ba_further_study_rate"),
            "direct_emp_rate": m.get("direct_emp_rate"),
            "flexible_emp_rate": m.get("flexible_emp_rate"),
            "soe_emp_rate": m.get("soe_emp_rate"),
            "public_sector_rate": m.get("public_sector_rate"),
            "home_prov_emp_rate": m.get("home_prov_emp_rate"),
            "it_tech_ind_rate": m.get("it_tech_ind_rate"),
            "source_url": rec["pdf_url"],
            "sha256": None,
            "local_archive": None,
            "extraction_method": "eol_emp_pdf_mineru_vlm",
        }
        if key not in by_key:
            if m.get("dest_rate") is None and m.get("total_graduates") is None and m.get("further_study_rate") is None:
                continue
            by_key[key] = new_row
            added += 1
        else:
            cur = by_key[key]
            if not _is_t1(cur.get("extraction_method", "")):
                merged = dict(cur)
                merged["source_url"] = rec["pdf_url"]
                merged["extraction_method"] = "eol_emp_pdf_mineru_vlm"
                for col in ("total_graduates",) + RATE_COLS:
                    if new_row[col] is not None:
                        merged[col] = new_row[col]
                by_key[key] = merged
                upgraded += 1
            else:
                ch = False
                for col in ("total_graduates",) + RATE_COLS:
                    if cur.get(col) is None and new_row[col] is not None:
                        cur[col] = new_row[col]
                        fills[col] += 1
                        ch = True
                if ch:
                    enriched += 1

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    bad = sum(1 for r in out_rows for c in RATE_COLS if r.get(c) is not None and not (0.0 <= float(r[c]) <= 1.0))
    assert bad == 0, f"INVARIANT VIOLATION: {bad}"
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    out_df = pd.DataFrame(out_rows)
    out_df.to_parquet(PANEL_PQ, index=False)
    out_df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")
    print(f"\n[EOL MinerU Merge] +{added} new rows | {upgraded} Tier2->Tier1 upgrades | {enriched} enriched | fills={dict(fills)} | Panel total={len(out_rows)} | bad={bad}", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["submit", "harvest-merge", "all"], default="all")
    ap.add_argument("--batch-size", type=int, default=40)
    ap.add_argument("--max-batches", type=int, default=6)
    ap.add_argument("--wait-seconds", type=int, default=90)
    args = ap.parse_args()
    if args.stage in ("submit", "all"):
        stage_submit(batch_size=args.batch_size, max_batches=args.max_batches)
    if args.stage in ("harvest-merge", "all"):
        stage_harvest_and_merge(wait_seconds=args.wait_seconds)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
