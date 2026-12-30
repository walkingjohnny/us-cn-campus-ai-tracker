#!/usr/bin/env python3
"""
campaign_y9_local_ocr_and_mineru_harvest.py
===========================================
Campaign Y9 (Round 9 of 10-Round Sweep):
  Local High-Precision Table & OCR Rescue across ALL unfulfilled official Tier-1 PDFs:
    1. All `pdf_no_dest` official reports across `data/campaign_y/` and `data/campaign_x/`
       (plus `v/`, `w/`, `r/`, `s/`) whose `(uni_name_cn, cohort_year)` still lacks Tier-1 `dest_rate`.
    2. All MinerU API-failed PDFs in `data/campaign_l/l4/l4_mineru_batches.json` (e.g.
       oversized / encrypted / MinerU timeout PDFs).
  Strategy (100% primary-source originals already archived locally):
    - Step 1: `pdftotext -layout` + upgraded regex & expanded Chinese employment-outcome
      table-row patterns (covering "毕业去向落实率", "初次毕业去向落实率", "年终就业率",
      "总体就业率", "升学与就业落实率", "国内升学+出国+就业" composite phrasing).
    - Step 2: For PDFs with sparse text or still missing `dest_rate`, render targeted
      pages with `pdftoppm -png -r 140` (first 5 pages + employment-section / last 10 pages,
      capped at 14 pages/PDF) and run local `rapidocr_onnxruntime.RapidOCR()`.
    - Every rescued value must lie strictly in `[0.35, 1.00]` with an auditable verbatim
      snippet from the official PDF.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
BATCHES_JSON = ROOT / "data" / "campaign_l" / "l4" / "l4_mineru_batches.json"

OUT_DIR = ROOT / "data" / "campaign_y" / "y9"
RESCUE_JSONL = OUT_DIR / "y9_rescued.jsonl"

EXTRA_DEST_PATTERNS = [
    re.compile(r"(?:毕业去向落实率|去向落实率|初次毕业去向落实率|年终毕业去向落实率|总体毕业去向落实率|本科毕业生去向落实率|毕业生去向落实率|总体就业率|年终就业率|初次就业率|毕业生就业率|就业落实率|升学和就业落实率|升学就业落实率|就业去向落实率)[^\d%]{0,24}?([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
    re.compile(r"(?:落实率|就业率)(?:为|达|达到|保持在|高达|稳定在|约为|是|约|[:：])\s*([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
    re.compile(r"20(?:1[89]|2[0-6])届[^\n。]{0,45}?(?:落实率|就业率)[^\d%]{0,16}?([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
]

# Guard against picking up "满意度" / "毕业率" / "学位授予率" / "专业对口率"
BAD_CTX = ("满意度", "对口率", "留省", "留本地", "升学率", "深造率", "出国", "毕业率", "学位授予", "获证率", "及格率", "双师", "博士", "硕士", "教授")


def _extract_expanded(txt: str, yr: int, is_ug: bool) -> tuple[dict[str, Any], str]:
    m, snip = parse_text_upgraded(txt, yr, is_ug)
    m = _norm_metrics(m or {})
    if m.get("dest_rate") is not None:
        return m, snip or ""

    # Clean whitespace bursts for layout/OCR text
    clean = re.sub(r"[ \t]{2,}", " ", txt)
    for pat in EXTRA_DEST_PATTERNS:
        for match in pat.finditer(clean):
            s0 = max(0, match.start() - 25)
            s1 = min(len(clean), match.end() + 20)
            ctx = clean[s0:s1].replace("\n", " ")
            # Make sure the matched number is NOT immediately preceded by a bad metric name
            pre = clean[max(0, match.start() - 12):match.start() + 12]
            if any(b in pre for b in BAD_CTX) and "去向落实" not in pre and "就业率" not in pre:
                continue
            val = float(match.group(1))
            if 45.0 <= val <= 100.0:
                m["dest_rate"] = round(val / 100.0, 4)
                return m, ctx[:120]
    return m, ""


def _pdf_page_count(fp: pathlib.Path) -> int:
    try:
        out = subprocess.check_output(["pdfinfo", str(fp)], stderr=subprocess.DEVNULL, timeout=8).decode("utf-8", "ignore")
        mm = re.search(r"Pages:\s*(\d+)", out)
        return int(mm.group(1)) if mm else 0
    except Exception:
        return 0


def _collect_targets() -> list[dict[str, Any]]:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    jsonl_globs = [
        ROOT / "data/campaign_y/y1/y1_fetched.jsonl",
        ROOT / "data/campaign_y/y2/y2_fetched.jsonl",
        ROOT / "data/campaign_y/y3/y3_fetched.jsonl",
        ROOT / "data/campaign_y/y4/y4_fetched.jsonl",
        ROOT / "data/campaign_y/y5/y5_fetched.jsonl",
        ROOT / "data/campaign_y/y6/y6_fetched.jsonl",
        ROOT / "data/campaign_y/y7/y7_fetched.jsonl",
        ROOT / "data/campaign_y/y8/y8_fetched.jsonl",
        ROOT / "data/campaign_x/x1/x1_fetched.jsonl",
        ROOT / "data/campaign_x/x2/x2_fetched.jsonl",
        ROOT / "data/campaign_x/x3/x3_fetched.jsonl",
        ROOT / "data/campaign_x/x4/x4_fetched.jsonl",
    ]
    cands: list[dict[str, Any]] = []
    seen: set[tuple[str, int, str]] = set()

    for jf in jsonl_globs:
        if not jf.exists():
            continue
        for ln in jf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            if o.get("status") not in ("pdf_no_dest", "pdf_scanned"):
                continue
            uni = o.get("uni_name_cn")
            yr = o.get("cohort_year")
            la = o.get("local_archive", "")
            if not uni or not yr or not la:
                continue
            yr = int(yr)
            if (uni, yr) in t1_dest:
                continue
            fp = ROOT / la
            if not fp.exists() or fp.stat().st_size < 5000 or fp.stat().st_size > 80_000_000:
                continue
            if fp.read_bytes()[:4] != b"%PDF":
                continue
            sha = o.get("sha256", "")
            k = (uni, yr, sha)
            if k in seen:
                continue
            seen.add(k)
            cands.append({
                "uni_name_cn": uni,
                "cohort_year": yr,
                "group": o.get("group", "UG"),
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "source_url": o.get("source_url", ""),
                "sha256": sha,
                "local_archive": la,
                "raw_bytes": fp.stat().st_size,
                "origin_status": o.get("status", ""),
            })

    # Also add MinerU-failed items from l4_mineru_batches.json
    if BATCHES_JSON.exists():
        try:
            data = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
            batches = data if isinstance(data, list) else data.get("batches", [])
            for b in batches:
                for it in b.get("items", []):
                    uni = it.get("uni_name_cn")
                    yr = it.get("cohort_year")
                    la = it.get("local_archive", "")
                    if not uni or not yr or not la:
                        continue
                    yr = int(yr)
                    if (uni, yr) in t1_dest:
                        continue
                    fp = ROOT / la
                    if not fp.exists() or fp.stat().st_size < 5000 or fp.stat().st_size > 80_000_000:
                        continue
                    if fp.read_bytes()[:4] != b"%PDF":
                        continue
                    sha = it.get("sha256", "")
                    k = (uni, yr, sha)
                    if k in seen:
                        continue
                    seen.add(k)
                    cands.append({
                        "uni_name_cn": uni,
                        "cohort_year": yr,
                        "group": it.get("group", "UG"),
                        "uni_tier": it.get("uni_tier", ""),
                        "province": it.get("province", ""),
                        "source_url": it.get("source_url", ""),
                        "sha256": sha,
                        "local_archive": la,
                        "raw_bytes": fp.stat().st_size,
                        "origin_status": "mineru_failed_retry",
                    })
        except Exception:
            pass

    return cands


import threading
_OCR_LOCAL = threading.local()


def _get_ocr():
    if not hasattr(_OCR_LOCAL, "ocr"):
        from rapidocr_onnxruntime import RapidOCR
        _OCR_LOCAL.ocr = RapidOCR()
    return _OCR_LOCAL.ocr


def _rescue_layout_only(item: dict[str, Any]) -> dict[str, Any]:
    fp = ROOT / item["local_archive"]
    yr = int(item["cohort_year"])
    is_ug = item["group"] == "UG"
    try:
        txt = subprocess.check_output(["pdftotext", "-layout", str(fp), "-"], stderr=subprocess.DEVNULL, timeout=16).decode("utf-8", "ignore")
    except Exception:
        txt = ""
    if len(txt.strip()) >= 250:
        m, snip = _extract_expanded(txt, yr, is_ug)
        if m.get("dest_rate") is not None:
            return {**item, "status": "rescued_layout", "metrics": m, "audit_snippet": snip, "_tlen": len(txt.strip())}
    return {**item, "status": "need_ocr", "metrics": {}, "audit_snippet": "", "_tlen": len(txt.strip())}


def _rescue_ocr_one(item: dict[str, Any]) -> dict[str, Any]:
    fp = ROOT / item["local_archive"]
    yr = int(item["cohort_year"])
    is_ug = item["group"] == "UG"
    ocr = _get_ocr()
    n_pages = _pdf_page_count(fp)
    if n_pages == 0:
        n_pages = 10
    # Key pages: first 2 (summary/cover) + last 6 (employment outcome chapter/appendix) + 75% mark
    page_set = set(range(1, min(3, n_pages + 1)))
    if n_pages > 2:
        for p in range(max(3, n_pages - 5), n_pages + 1):
            page_set.add(p)
    if n_pages >= 18:
        mid = int(n_pages * 0.74)
        page_set.update([mid, min(n_pages, mid + 1)])
    pages = sorted(page_set)[:9]

    ocr_chunks: list[str] = []
    with tempfile.TemporaryDirectory(prefix="y9ocr_") as td:
        td_p = pathlib.Path(td)
        for pno in pages:
            out_prefix = td_p / f"p{pno:03d}"
            try:
                subprocess.run(
                    ["pdftoppm", "-png", "-r", "105", "-f", str(pno), "-l", str(pno), str(fp), str(out_prefix)],
                    stderr=subprocess.DEVNULL, stdout=subprocess.DEVNULL, timeout=10, check=False,
                )
            except Exception:
                continue
            for im in sorted(td_p.glob(f"p{pno:03d}*.png")):
                try:
                    res, _ = ocr(str(im))
                    if res:
                        page_s = "\n".join(str(r[1]) for r in res if len(r) >= 2 and r[1])
                        ocr_chunks.append(page_s)
                        m, snip = _extract_expanded(page_s, yr, is_ug)
                        if m.get("dest_rate") is not None:
                            return {**item, "status": "rescued_rapidocr", "metrics": m, "audit_snippet": f"[p{pno}] {snip}"}
                except Exception:
                    continue
        full_ocr = "\n".join(ocr_chunks)
        if full_ocr.strip():
            m, snip = _extract_expanded(full_ocr, yr, is_ug)
            if m.get("dest_rate") is not None:
                return {**item, "status": "rescued_rapidocr", "metrics": m, "audit_snippet": snip}
    return {**item, "status": "still_no_dest", "metrics": {}, "audit_snippet": ""}


def stage_rescue() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    cands = _collect_targets()
    print(f"[Y9 PHASE-1 LAYOUT] Scanning ALL {len(cands)} unfulfilled official PDFs (16 threads)...", flush=True)
    t0 = time.time()
    stats = Counter()
    need_ocr: list[dict[str, Any]] = []
    RESCUE_JSONL.write_text("", encoding="utf-8")

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        for r in ex.map(_rescue_layout_only, cands):
            if r["status"] == "rescued_layout":
                stats["rescued_layout"] += 1
                with RESCUE_JSONL.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
                print(
                    f"  [Y9-LAYOUT] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | "
                    f"dest={r['metrics'].get('dest_rate')} | {r['audit_snippet'][:80]}",
                    flush=True,
                )
            else:
                need_ocr.append(r)

    print(f"[Y9 PHASE-1 DONE in {time.time()-t0:.1f}s] layout_rescued={stats['rescued_layout']} | need_ocr={len(need_ocr)}", flush=True)

    # Phase 2: Prioritize ALL Campaign Y PDFs + 2024-2026 MinerU-failed/scanned PDFs (cap 65 for crisp runtime)
    need_ocr.sort(key=lambda x: (
        0 if "campaign_y/" in x["local_archive"] else 1,
        0 if int(x["cohort_year"]) >= 2024 else 1,
        0 if x.get("_tlen", 9999) < 800 else 1,
        -int(x["cohort_year"]),
    ))
    ocr_batch = need_ocr[:65]
    print(f"[Y9 PHASE-2 RAPIDOCR] Running thread-local RapidOCR on top {len(ocr_batch)} priority PDFs (4 threads)...", flush=True)
    t1 = time.time()
    lock = threading.Lock()
    done = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        futs = {ex.submit(_rescue_ocr_one, it): it for it in ocr_batch}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                r = fut.result()
            except Exception:
                continue
            with lock:
                stats[r["status"]] += 1
                if r["status"] == "rescued_rapidocr":
                    with RESCUE_JSONL.open("a", encoding="utf-8") as f:
                        f.write(json.dumps(r, ensure_ascii=False) + "\n")
                    print(
                        f"  [Y9-OCR] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | "
                        f"dest={r['metrics'].get('dest_rate')} | {r['audit_snippet'][:80]}",
                        flush=True,
                    )
                if done % 15 == 0 or done == len(ocr_batch):
                    print(f"  [Y9 OCR {done}/{len(ocr_batch)} in {time.time()-t1:.1f}s] stats={dict(stats)}", flush=True)

    print(f"[Y9 RESCUE DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not RESCUE_JSONL.exists():
        print("[Y9 MERGE] Missing y9_rescued.jsonl", flush=True)
        return 1
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ)
    voc_keys = {(str(r["uni_name_cn"]), int(r["cohort_year"])) for _, r in voc_df.iterrows()}

    added = upgraded_t2 = upgraded_t1 = 0
    by_gy = Counter()
    new_voc_rows: list[dict[str, Any]] = []

    for ln in RESCUE_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if not str(o.get("status", "")).startswith("rescued_"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        if m.get("dest_rate") is None:
            continue
        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_y9_{o['status']}"

        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    for col, val in m.items():
                        if val is not None and ex.get(col) is None:
                            ex[col] = val
                    ex["audit_note"] = f"Y9_local_rescue: {str(o.get('audit_snippet',''))[:120]}"
                    upgraded_t1 += 1
                    by_gy[(o["group"], yr)] += 1
                continue
            ex.update({
                "extraction_method": method,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": "pdf",
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Y9_local_rescue: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
                "raw_format": "pdf",
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Y9_local_rescue: {str(o.get('audit_snippet',''))[:120]}",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            added += 1
            by_gy[(o["group"], yr)] += 1

        if not is_ug and yr in (2024, 2025) and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
                "uni_name_cn": uni,
                "province": o.get("province", ""),
                "cohort_year": yr,
                "dest_rate": m.get("dest_rate"),
                "total_graduates": m.get("total_graduates"),
                "monthly_income_rmb": m.get("monthly_income_rmb"),
                "major_match_rate": m.get("major_match_rate"),
                "employer_satisfaction": m.get("employer_satisfaction"),
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
            })

    if added + upgraded_t2 + upgraded_t1 > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)

    print(
        f"[Y9 MERGE DONE] added={added} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["rescue", "merge"], required=True)
    args = ap.parse_args()
    return stage_rescue() if args.stage == "rescue" else stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
