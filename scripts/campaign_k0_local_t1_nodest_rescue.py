#!/usr/bin/env python3
"""
Campaign K-0: Zero-Network Local Rescue of ALL Tier-1 Rows Missing `dest_rate` (361 rows,
including 156 `pdftotext_jiuye_archive` PDFs newly backfilled to local disk in Campaign J!).
Applies:
  - CJK-despace + comma-int cleaning + precision `dest_rate` extractor
  - Vocational 2-col scorecard / Table-2 ratio extractor
  - Records any genuinely scanned/no-dest local PDFs into `k0_mineru_queue.json` for Track K-4 MinerU VLM!
"""
from __future__ import annotations

import concurrent.futures
import hashlib
import json
import pathlib
import sys
import time
from collections import Counter

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_pdf_upgraded
from campaign_i2_scorecard_2col_rescue import parse_scorecard_2col
from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_k" / "k0"
RES_JSONL = OUT_DIR / "k0_results.jsonl"
MINERU_QUEUE_JSON = OUT_DIR / "k0_mineru_queue.json"


def _index_local_pdfs() -> dict[str, pathlib.Path]:
    sha_map: dict[str, pathlib.Path] = {}
    for base in [
        "data/provenance_backfill/jiuye_net_pdfs",
        "data/provenance_backfill/edu_cn_pdfs",
        "data/provenance_backfill/missing_sha_pdfs",
        "data/cn_uni_archive",
        "data/cn_uni_scanned",
        "data/eol_emp_reports",
        "data/campaign_e_pdfs",
        "data/undergrad_quality/raw_pdfs",
        "data/undergrad_quality/campaign_a_pdfs",
        "data/undergrad_quality/campaign_f",
        "data/vocational_2024_2025/raw_pdfs",
        "data/vocational_2024_2025/campaign_f_deep",
        "data/campaign_g",
        "data/campaign_h",
        "data/campaign_i",
        "data/campaign_j",
    ]:
        p = ROOT / base
        if not p.exists():
            continue
        for f in p.rglob("*.pdf"):
            try:
                if f.stat().st_size < 4000:
                    continue
                h = hashlib.sha256(f.read_bytes()).hexdigest()
                if h not in sha_map:
                    sha_map[h] = f
            except Exception:
                continue
    return sha_map


def _parse_one(job: tuple[dict, pathlib.Path]) -> dict:
    row, pdf_p = job
    uni = row["uni_name_cn"]
    yr = int(row["cohort_year"])
    is_ug = is_ug_tier(row.get("uni_tier", ""))
    m, tlen, snip = parse_pdf_upgraded(pdf_p, yr, is_ug)
    if m.get("dest_rate") is None and tlen >= 300 and not is_ug:
        try:
            sc = parse_scorecard_2col(pdf_p, yr)
            if sc and sc.get("dest_rate") is not None:
                m["dest_rate"] = sc["dest_rate"]
                snip = sc.get("snip", snip)
        except Exception:
            pass
    st = "ok_local" if m.get("dest_rate") is not None else ("scanned" if tlen < 300 else "no_dest")
    return {
        "uni_name_cn": uni,
        "uni_tier": row.get("uni_tier", ""),
        "province": row.get("province", ""),
        "group": "UG" if is_ug else "VOC",
        "cohort_year": yr,
        "source_url": row.get("source_url", ""),
        "sha256": row.get("sha256", ""),
        "local_pdf": str(pdf_p.relative_to(ROOT)),
        "text_len": tlen,
        "status": st,
        "metrics": m,
        "audit_snippet": snip,
    }


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_nodest = [r for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is None]
    print(f"[K-0] Tier-1 rows missing dest_rate: {len(t1_nodest)}", flush=True)

    sha_map = _index_local_pdfs()
    print(f"[K-0] Local PDF SHA-256 index size: {len(sha_map)}", flush=True)

    jobs = []
    for r in t1_nodest:
        sha = str(r.get("sha256") or "").strip()
        # Skip tech_net_cn already verified zero_graduates
        if "zero_graduates" in str(r.get("audit_note") or ""):
            continue
        p = sha_map.get(sha)
        if p is None:
            larc = str(r.get("local_archive") or "")
            if larc and not larc.startswith("gdrive:"):
                cand = ROOT / larc
                if cand.exists() and cand.suffix.lower() == ".pdf":
                    p = cand
                elif (ROOT / "data/cn_uni_archive" / larc).exists() and larc.lower().endswith(".pdf"):
                    p = ROOT / "data/cn_uni_archive" / larc
        if p is not None and p.exists():
            jobs.append((r, p))

    print(f"[K-0] Matched local PDFs to re-parse: {len(jobs)}", flush=True)
    t0 = time.time()
    results = []
    stats = Counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(_parse_one, jobs):
            results.append(res)
            stats[res["status"]] += 1

    RES_JSONL.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in results) + "\n", encoding="utf-8")
    mineru_q = [x for x in results if x["status"] in ("scanned", "no_dest")]
    MINERU_QUEUE_JSON.write_text(json.dumps(mineru_q, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[K-0 PARSE DONE in {time.time()-t0:.1f}s] {dict(stats)} | queued_for_mineru={len(mineru_q)}", flush=True)

    # Merge local rescues cleanly
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    filled = 0
    for x in results:
        if x["status"] != "ok_local":
            continue
        m = x["metrics"]
        dr = m.get("dest_rate")
        if dr is None:
            continue
        fv = float(dr) / 100.0 if float(dr) > 1.0 else float(dr)
        if not (0.55 <= fv < 0.998):
            continue
        row = by_key.get((x["uni_name_cn"].strip(), int(x["cohort_year"])))
        if row is None or row.get("dest_rate") is not None:
            continue
        for k, v in m.items():
            if v is None:
                continue
            if k in RATE_COLS:
                rv = float(v) / 100.0 if float(v) > 1.0 else float(v)
                if 0.0 <= rv <= 1.0 and (k == "dest_rate" or row.get(k) is None):
                    row[k] = round(rv, 4)
            elif row.get(k) is None:
                row[k] = v
        row["dest_rate"] = round(fv, 4)
        row["audit_note"] = f"campaign_k0_local_remine | {x.get('audit_snippet','')[:80]}"
        filled += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[K-0 MERGE DONE] filled_dest_rate=+{filled} | Master_dest={df['dest_rate'].notna().sum()}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
