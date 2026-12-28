#!/usr/bin/env python3
"""
Campaign H-1: Zero-Network Local PDF Re-Mine on ALL Tier-1 rows in Master Panel
that currently have dest_rate=None.
Indexes all locally archived official PDFs (by sha256 or uni+year filename match)
across data/cn_uni_archive, data/undergrad_quality, data/vocational_2024_2025,
data/campaign_e_pdfs, data/campaign_g, data/eol_emp_reports, and applies
CJK-despace + comma-integer + extract_voc_scorecard_ratio + extract_precision_dest_rate
with strict 0.55<=dest_rate<0.998 guard.
"""
from __future__ import annotations

import concurrent.futures
import hashlib
import json
import pathlib
import sys
from collections import Counter
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_pdf_upgraded
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
OUT_JSONL = ROOT / "data" / "campaign_h" / "h1_local_remine.jsonl"

PDF_DIRS = (
    ROOT / "data" / "cn_uni_archive",
    ROOT / "data" / "undergrad_quality",
    ROOT / "data" / "vocational_2024_2025",
    ROOT / "data" / "campaign_e_pdfs",
    ROOT / "data" / "campaign_g",
    ROOT / "data" / "eol_emp_reports",
)


def main() -> int:
    OUT_JSONL.parent.mkdir(parents=True, exist_ok=True)
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    targets = [
        r for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is None
    ]
    print(f"[H-1 Local Re-Mine] Tier-1 rows missing dest_rate: {len(targets)}", flush=True)

    # Index all local PDFs by name & sha256 (only hash PDFs if needed)
    all_pdfs: list[pathlib.Path] = []
    for d in PDF_DIRS:
        if d.exists():
            all_pdfs.extend(d.rglob("*.pdf"))
    print(f"  Indexed {len(all_pdfs)} local PDFs across {len(PDF_DIRS)} archive dirs.", flush=True)

    # Map by filename substring + local_archive direct path + sha256 prefix
    by_sha8: dict[str, pathlib.Path] = {}
    for p in all_pdfs:
        # Many filenames end in _<sha8>.pdf
        parts = p.stem.split("_")
        if parts and len(parts[-1]) == 8:
            by_sha8[parts[-1].lower()] = p

    jobs = []
    for r in targets:
        u = r["uni_name_cn"]
        y = int(r["cohort_year"])
        pdf_p: pathlib.Path | None = None
        la = r.get("local_archive") or ""
        if la and (ROOT / la).exists():
            pdf_p = ROOT / la
        if pdf_p is None and r.get("sha256"):
            pdf_p = by_sha8.get(str(r["sha256"])[:8].lower())
        if pdf_p is None:
            # Fallback filename match: uni_name + cohort_year
            ys = str(y)
            for p in all_pdfs:
                if u in p.name and ys in p.name:
                    pdf_p = p
                    break
        if pdf_p is not None and pdf_p.exists():
            lvl = reg_map.get(u, {}).get("level", "")
            is_ug = lvl != "专科"
            jobs.append((u, y, is_ug, pdf_p))

    print(f"  Matched {len(jobs)}/{len(targets)} missing-dest Tier-1 rows to local PDFs on disk.", flush=True)

    def _one(j):
        u, y, is_ug, p = j
        m, tlen, snip = parse_pdf_upgraded(p, y, is_ug)
        return {"uni_name_cn": u, "cohort_year": y, "is_ug": is_ug, "local_pdf": str(p.relative_to(ROOT)), "tlen": tlen, "metrics": m, "snip": snip}

    rescued = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(_one, jobs):
            m = res["metrics"]
            if m.get("dest_rate") is not None:
                rescued[(res["uni_name_cn"], int(res["cohort_year"]))] = res
                print(f"  [H-1 HIT] {res['uni_name_cn']} {res['cohort_year']}: dest={m['dest_rate']} snip={res['snip'][:60]!r}", flush=True)

    with open(OUT_JSONL, "w", encoding="utf-8") as fout:
        for res in rescued.values():
            fout.write(json.dumps(res, ensure_ascii=False) + "\n")

    if not rescued:
        print("[H-1 Local Re-Mine DONE] rescued=0", flush=True)
        return 0

    # Re-read panel fresh before writing to avoid race with concurrent merges
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    filled = 0
    by_yr = Counter()
    for r in panel:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        if k in rescued and r.get("dest_rate") is None:
            m = rescued[k]["metrics"]
            dr = float(m["dest_rate"])
            if dr > 1.0:
                dr /= 100.0
            if 0.55 <= dr < 0.998:
                r["dest_rate"] = round(dr, 4)
                filled += 1
                by_yr[k[1]] += 1
            for mk, mv in m.items():
                if mv is None or mk == "dest_rate":
                    continue
                if r.get(mk) is None:
                    if mk in RATE_COLS:
                        fv = float(mv)
                        if 1.0 < fv <= 100.0:
                            fv /= 100.0
                        if 0.0 <= fv <= 1.0:
                            r[mk] = round(fv, 4)
                    elif mk == "monthly_income_rmb":
                        fv = float(mv)
                        if 1200.0 <= fv <= 35000.0:
                            r[mk] = round(fv, 2)
                    else:
                        r[mk] = mv

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(panel)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")
    print(f"[H-1 Local Re-Mine DONE] filled_dest_rate={filled} | by_year={dict(sorted(by_yr.items()))}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
