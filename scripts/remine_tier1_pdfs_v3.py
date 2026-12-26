#!/usr/bin/env python3
"""
remine_tier1_pdfs_v3.py
=======================
Re-extracts previously missed table/prose metrics (`it_tech_ind_rate`, `soe_emp_rate`,
`ba_further_study_rate`, `further_study_rate`, `direct_emp_rate`, `flexible_emp_rate`,
`home_prov_emp_rate`) across:
  1. All local archived primary documents in `data/cn_uni_archive/` & `data/mineru_out/*.md`.
  2. Existing `s27.jiuye.net` Tier-1 PDFs in `config/cn_uni_employment_panel.json` that had
     null `it_tech_ind_rate` or `soe_emp_rate` due to the v2 `pdftotext` non-layout / space bug.

Safety & Audit Rules:
  - ONLY fills `None` fields on existing Tier-1 rows (never overwrites non-null audited values,
    and respects explicit `audit_note` null-locks from `merge_and_audit_national_panel.py`).
  - Verifies exact SHA-256 match on re-fetched `s27.jiuye.net` PDFs.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import crawl_cn_universities_national_v2 as v2  # noqa: E402
from parse_metrics_v3 import extract_pdf_both_texts, parse_metrics_v3  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
ARCHIVE_DIR = ROOT / "data" / "cn_uni_archive"
FILLABLE_COLS = (
    "dest_rate",
    "ba_further_study_rate",
    "further_study_rate",
    "direct_emp_rate",
    "flexible_emp_rate",
    "soe_emp_rate",
    "it_tech_ind_rate",
    "home_prov_emp_rate",
)
# Note: we intentionally do NOT backfill `total_graduates` on rows that already went through
# subset-graduate nulling during Pass-5 anomaly audit.


def remine_one_local(rec: dict[str, Any]) -> dict[str, Any] | None:
    la = str(rec.get("local_archive") or "").strip()
    if not la:
        return None
    fp = ARCHIVE_DIR / la
    if not fp.exists():
        return None
    u = rec["uni_name_cn"]
    yr = int(rec["cohort_year"])
    prov = rec.get("province")
    suf = fp.suffix.lower()
    if suf == ".pdf":
        raw_t, lay_t, is_enc = extract_pdf_both_texts(fp)
        if is_enc or not raw_t:
            return None
        parsed = parse_metrics_v3(raw_t, u, yr, layout_text=lay_t, province=prov)
    elif suf == ".docx":
        txt = v2.extract_docx_text(fp.read_bytes())
        parsed = parse_metrics_v3(txt, u, yr, layout_text=txt, province=prov)
    elif suf in (".html", ".htm"):
        soup = BeautifulSoup(fp.read_text(encoding="utf-8", errors="ignore"), "lxml")
        txt = soup.get_text("\n", strip=True)
        parsed = parse_metrics_v3(txt, u, yr, layout_text=txt, province=prov)
    else:
        return None
    return parsed


def remine_one_jiuye(rec: dict[str, Any]) -> tuple[tuple[str, int], dict[str, Any] | None]:
    u = rec["uni_name_cn"]
    yr = int(rec["cohort_year"])
    prov = rec.get("province")
    url = str(rec.get("source_url") or "")
    raw, _, st = v2.safe_fetch(url, timeout=12, read_budget=35.0, max_bytes=60_000_000)
    if st != "OK" or not raw or b"%PDF-" not in raw[:64]:
        return (u, yr), None
    sha = hashlib.sha256(raw).hexdigest()
    if rec.get("sha256") and sha != rec["sha256"]:
        return (u, yr), None
    try:
        with tempfile.NamedTemporaryFile(suffix=".pdf", delete=True) as tf:
            tf.write(raw)
            tf.flush()
            r1 = subprocess.run(["pdftotext", "-l", "40", tf.name, "-"], capture_output=True, text=True, timeout=22)
            r2 = subprocess.run(["pdftotext", "-layout", "-l", "40", tf.name, "-"], capture_output=True, text=True, timeout=22)
            raw_t = r1.stdout or ""
            lay_t = r2.stdout or ""
    except Exception:
        return (u, yr), None
    parsed = parse_metrics_v3(raw_t, u, yr, layout_text=lay_t, province=prov)
    return (u, yr), parsed


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-local", action="store_true")
    ap.add_argument("--skip-jiuye-remote", action="store_true")
    ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--max-runtime", type=int, default=450)
    args = ap.parse_args()

    t0 = time.time()
    rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in rows}
    done_cache_p = ROOT / "data" / "jiuye_remine_v3_done.json"
    done_shas: set[str] = set(json.loads(done_cache_p.read_text(encoding="utf-8"))) if done_cache_p.exists() else set()

    filled_counts = {c: 0 for c in FILLABLE_COLS}

    def save_checkpoint():
        rows.sort(key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
        tmp_p = PANEL_JSON.with_suffix(".json.tmp")
        tmp_p.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp_p.replace(PANEL_JSON)
        tmp_c = done_cache_p.with_suffix(".json.tmp")
        tmp_c.write_text(json.dumps(sorted(done_shas)), encoding="utf-8")
        tmp_c.replace(done_cache_p)

    # Phase 1: Local archived documents
    if not args.skip_local:
        local_targets = [r for r in rows if r.get("local_archive") and (ARCHIVE_DIR / str(r["local_archive"])).exists()]
        print(f"[Phase 1] Re-mining {len(local_targets)} local archived documents with parse_metrics_v3 (-layout)...", flush=True)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            for rec, parsed in zip(local_targets, ex.map(remine_one_local, local_targets)):
                if not parsed:
                    continue
                note = str(rec.get("audit_note") or "")
                for col in FILLABLE_COLS:
                    if col == "it_tech_ind_rate" and "nulled_dept_it" in note:
                        continue
                    if rec.get(col) is None and parsed.get(col) is not None:
                        rec[col] = parsed[col]
                        filled_counts[col] += 1
        save_checkpoint()
        print("[Phase 1 Done & Checkpointed] Newly backfilled fields from local archive:", filled_counts, flush=True)

    # Phase 2: Remote s27.jiuye.net PDFs missing IT or SOE (skipping already-remine-cached SHAs)
    if not args.skip_jiuye_remote:
        jiuye_targets = [
            r for r in rows
            if "s27.jiuye.net" in str(r.get("source_url") or "")
            and (r.get("it_tech_ind_rate") is None or r.get("soe_emp_rate") is None)
            and str(r.get("sha256") or "") not in done_shas
        ]
        jiuye_targets.sort(key=lambda r: (int(r.get("cohort_year") or 0) >= 2022, str(r.get("uni_name_cn") or "")), reverse=True)
        print(f"[Phase 2] Re-mining {len(jiuye_targets)} remaining s27.jiuye.net PDFs ({args.workers} workers, max_runtime={args.max_runtime}s)...", flush=True)
        # Process in chunks of 160 so we can stop cleanly before max_runtime
        done = 0
        for start in range(0, len(jiuye_targets), 160):
            if time.time() - t0 > args.max_runtime:
                print(f"  [Graceful time budget reached at {done}/{len(jiuye_targets)}; checkpointed cleanly!]", flush=True)
                break
            batch = jiuye_targets[start : start + 160]
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
                for rec_in, (k, parsed) in zip(batch, ex.map(remine_one_jiuye, batch)):
                    done += 1
                    if rec_in.get("sha256"):
                        done_shas.add(str(rec_in["sha256"]))
                    if parsed and k in by_key:
                        rec = by_key[k]
                        note = str(rec.get("audit_note") or "")
                        for col in FILLABLE_COLS:
                            if col == "it_tech_ind_rate" and "nulled_dept_it" in note:
                                continue
                            if rec.get(col) is None and parsed.get(col) is not None:
                                rec[col] = parsed[col]
                                filled_counts[col] += 1
            save_checkpoint()
            print(f"  checkpoint {done}/{len(jiuye_targets)} ({time.time()-t0:.1f}s) | newly backfilled this run: {filled_counts}", flush=True)

    save_checkpoint()
    df = pd.DataFrame(rows)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)
    rem = sum(
        1 for r in rows
        if "s27.jiuye.net" in str(r.get("source_url") or "")
        and (r.get("it_tech_ind_rate") is None or r.get("soe_emp_rate") is None)
        and str(r.get("sha256") or "") not in done_shas
    )
    print(f"\n[BATCH COMPLETE in {time.time()-t0:.1f}s] Newly backfilled this run: {filled_counts} | Remaining uncached jiuye PDFs: {rem}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
