#!/usr/bin/env python3
"""
Campaign T (Round 3 of 3):
  1. `--stage pw_run` & `--stage pw_merge`: 5-shard atomic Playwright Chromium + antiword
     rescue across 100% of ALL `html_no_dest`/`html_http_0` pages from Campaigns R-1, S-1, S-2.
  2. `--stage backfill_34`: Recover local original files + SHA-256 for the remaining ~34
     legacy Tier-1 records missing Google Drive archives (pushing Drive archival to ~99.9%+).
  3. `--stage archive_finalize`: Lossless ZIP_STORED Google Drive archival for Campaigns R, S, T
     (including backfilled originals), Unified Provenance Ledger rebuild, incremental P1
     School × Major × Year expansion across R/S/T PDFs, Drive table sync, and full invariant audit.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import fcntl
import hashlib
import json
import pathlib
import subprocess
import sys
import time
from collections import Counter
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_i_archive_and_finalize import (
    DRIVE_UG_ROOT,
    DRIVE_VOC_2024,
    DRIVE_VOC_2025,
    DRIVE_VOC_CSV_ID,
    DRIVE_VOC_PQ_ID,
    run_gdrive_with_retry,
)
from campaign_j1_dxsbb_edu_primary_upgrade import safe_name
from campaign_j3_provenance_and_archive import (
    ZIP_INDEX_JSON as J3_ZIP_INDEX,
    _pack_upload_group,
)
from campaign_l1_dns_and_home_audit import make_legacy_session
from campaign_l2_deep_homepage_click_crawl import extract_pdfjs_and_zip_urls
from campaign_q3_playwright_exhaustive_546 import _worker_shard, stage_merge as _q3_merge_base
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
P1_PQ = ROOT / "data" / "cn_uni_major_year_panel.parquet"
P1_CSV = ROOT / "data" / "cn_uni_major_year_panel.csv"
DRIVE_P1_PQ_ID = "1jwyNJMEDC_eX14GHxv9CgS0FHZvMI1UJ"
DRIVE_P1_CSV_ID = "1OX8_kTisJlBXlkJj3aJXvN1eRfCCXIxP"

OUT_DIR = ROOT / "data" / "campaign_t" / "t1"
PW_JSONL = OUT_DIR / "t1_pw_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
BACKFILL_DIR = ROOT / "data" / "campaign_t" / "backfill"


def _t1_worker_shard(args: tuple[int, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    import campaign_q3_playwright_exhaustive_546 as q3mod
    q3mod.PW_JSONL = PW_JSONL
    q3mod.UG_PDF_DIR = UG_PDF_DIR
    q3mod.VOC_PDF_DIR = VOC_PDF_DIR
    q3mod.UG_HTML_DIR = UG_HTML_DIR
    q3mod.VOC_HTML_DIR = VOC_HTML_DIR
    return _worker_shard(args)


def stage_pw_run(limit: int = 250) -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    done = set()
    if PW_JSONL.exists():
        for ln in PW_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done.add((o["uni_name_cn"], int(o["cohort_year"])))
                except Exception:
                    pass

    jobs = []
    seen = set(done)
    sources = [
        ROOT / "data/campaign_r/r1/r1_fetched.jsonl",
        ROOT / "data/campaign_s/s1/s1_fetched.jsonl",
        ROOT / "data/campaign_s/s2/s2_fetched.jsonl",
    ]
    for lf in sources:
        if not lf.exists():
            continue
        for ln in lf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") not in ("html_no_dest", "html_http_0"):
                continue
            u = o.get("source_url", "")
            if not u.startswith(("http://", "https://")) or "jump_warning.html" in u:
                continue
            key = (o["uni_name_cn"], int(o["cohort_year"]))
            if key in t1_dest or key in seen:
                continue
            seen.add(key)
            jobs.append(o)

    tot = len(jobs)
    if limit > 0:
        jobs = jobs[:limit]
    n_shards = min(5, max(1, len(jobs)))
    print(f"[T-1 PLAYWRIGHT] Running {n_shards} parallel Chromium shards across {len(jobs)}/{tot} unrendered R+S pages...", flush=True)
    if not jobs:
        return 0
    shards = [(i, jobs[i::n_shards]) for i in range(n_shards) if jobs[i::n_shards]]
    all_res = []
    with concurrent.futures.ProcessPoolExecutor(max_workers=len(shards)) as ex:
        for res_list in ex.map(_t1_worker_shard, shards):
            all_res.extend(res_list)
    print(f"[T-1 PLAYWRIGHT DONE] wrote={len(all_res)} | remaining={max(0, tot - len(all_res))} | summary={dict(Counter(r['status'] for r in all_res))}", flush=True)
    return 0


def stage_pw_merge() -> int:
    import campaign_q3_playwright_exhaustive_546 as q3mod
    q3mod.PW_JSONL = PW_JSONL
    q3mod.UG_PDF_DIR = UG_PDF_DIR
    q3mod.VOC_PDF_DIR = VOC_PDF_DIR
    q3mod.UG_HTML_DIR = UG_HTML_DIR
    q3mod.VOC_HTML_DIR = VOC_HTML_DIR
    return _q3_merge_base()


def stage_backfill_34() -> int:
    """Recover local PDF/HTML originals + SHA-256 for legacy Tier-1 rows missing Drive archive."""
    BACKFILL_DIR.mkdir(parents=True, exist_ok=True)
    (BACKFILL_DIR / "ug_pdfs").mkdir(exist_ok=True)
    (BACKFILL_DIR / "voc_pdfs").mkdir(exist_ok=True)
    (BACKFILL_DIR / "html").mkdir(exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    sess = make_legacy_session()
    recovered = 0
    already_local = 0

    for r in panel:
        if not is_t1(r.get("extraction_method", "")):
            continue
        la = str(r.get("local_archive") or "")
        if la.startswith("gdrive:"):
            continue
        # If local file already exists (e.g. campaign_r/s/t or campaign_a), keep it!
        if la and (ROOT / la).exists():
            # Copy legacy campaign_a file into backfill so it gets packed into campaign_t Drive ZIP!
            if "campaign_r" not in la and "campaign_s" not in la and "campaign_t" not in la:
                src = ROOT / la
                dst = BACKFILL_DIR / ("ug_pdfs" if src.suffix.lower() == ".pdf" else "html") / src.name
                if not dst.exists():
                    dst.write_bytes(src.read_bytes())
                if not r.get("sha256"):
                    r["sha256"] = hashlib.sha256(dst.read_bytes()).hexdigest()
                r["local_archive"] = str(dst.relative_to(ROOT))
                already_local += 1
            continue

        url = str(r.get("source_url") or "").strip()
        if not url.startswith(("http://", "https://")):
            continue
        uni = r["uni_name_cn"]
        yr = int(r["cohort_year"])
        is_voc = "vocational" in str(r.get("uni_tier", "")).lower() or "voc" in str(r.get("extraction_method", "")).lower()
        try:
            t_req = time.time()
            resp = sess.get(url, timeout=(5, 10), verify=False, allow_redirects=True, stream=True)
            if resp.status_code != 200:
                resp.close()
                continue
            chunks = []
            tot_b = 0
            for ch in resp.iter_content(chunk_size=65536):
                if ch:
                    chunks.append(ch)
                    tot_b += len(ch)
                if tot_b > 40_000_000 or (time.time() - t_req) > 18.0:
                    break
            resp.close()
            raw = b"".join(chunks)
            if len(raw) < 500 or (time.time() - t_req) > 18.0:
                continue
            # If HTML contains embedded direct PDF link and original method was pdf, try grabbing the PDF too
            if raw[:4] != b"%PDF" and "pdf" in str(r.get("extraction_method", "")).lower():
                pdfs, _ = extract_pdfjs_and_zip_urls(raw.decode("utf-8", "ignore"), resp.url)
                if pdfs:
                    t_p = time.time()
                    pr = sess.get(pdfs[0], headers={"Referer": resp.url}, timeout=(5, 10), verify=False, stream=True)
                    if pr.status_code == 200:
                        pchunks = []
                        pb = 0
                        for ch in pr.iter_content(chunk_size=65536):
                            if ch:
                                pchunks.append(ch)
                                pb += len(ch)
                            if pb > 40_000_000 or (time.time() - t_p) > 18.0:
                                break
                        pr.close()
                        praw = b"".join(pchunks)
                        if praw[:4] == b"%PDF" and (time.time() - t_p) <= 18.0:
                            raw = praw
            sha = hashlib.sha256(raw).hexdigest()
            if raw[:4] == b"%PDF":
                sub = "voc_pdfs" if is_voc else "ug_pdfs"
                out_p = BACKFILL_DIR / sub / f"{safe_name(uni)}_{yr}_{sha[:10]}.pdf"
                out_p.write_bytes(raw)
                r["raw_format"] = "pdf"
            else:
                out_p = BACKFILL_DIR / "html" / f"{safe_name(uni)}_{yr}_{sha[:10]}.html"
                out_p.write_bytes(raw)
                if not r.get("raw_format"):
                    r["raw_format"] = "html"
            r["sha256"] = sha
            r["local_archive"] = str(out_p.relative_to(ROOT))
            r["raw_bytes"] = len(raw)
            recovered += 1
            print(f"  [BACKFILL OK] {uni} {yr} -> {out_p.name} ({len(raw)} bytes)", flush=True)
        except Exception:
            pass

    if recovered + already_local > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    print(f"[T-3 BACKFILL DONE] recovered_live={recovered} | copied_local={already_local}", flush=True)
    return 0


def _archive_one(tag: str, zip_index: dict) -> None:
    c_dir = ROOT / "data" / f"campaign_{tag}"
    if not c_dir.exists():
        return
    z_dir = ROOT / "data" / f"campaign_{tag}_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"

    import campaign_j3_provenance_and_archive as j3mod
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}

    ug_pdfs = [p for p in c_dir.rglob("*.pdf") if any("ug_pdfs" in pt for pt in p.parts)]
    voc_pdfs = [p for p in c_dir.rglob("*.pdf") if any("voc_pdfs" in pt for pt in p.parts)]
    voc_2024 = [p for p in voc_pdfs if "_2024_" in p.name]
    voc_2025 = [p for p in voc_pdfs if "_2024_" not in p.name]
    html_doc_docx = list(c_dir.rglob("*.html")) + list(c_dir.rglob("*.docx")) + list(c_dir.rglob("*.doc"))

    print(
        f"[ARCHIVE campaign_{tag}] UG_PDFs={len(ug_pdfs)} | VOC_2024={len(voc_2024)} | "
        f"VOC_2025={len(voc_2025)} | HTML_DOC_DOCX={len(html_doc_docx)}",
        flush=True,
    )
    if ug_pdfs:
        _pack_upload_group(ug_pdfs, f"campaign_{tag}_undergrad_official_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    if voc_2024:
        _pack_upload_group(voc_2024, f"campaign_{tag}_vocational_2024_official_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if voc_2025:
        _pack_upload_group(voc_2025, f"campaign_{tag}_vocational_2025_official_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    if html_doc_docx:
        _pack_upload_group(html_doc_docx, f"campaign_{tag}_official_html_doc_docx_snapshots", "files", DRIVE_UG_ROOT, manifest, zip_index)


def stage_archive_finalize() -> int:
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    for tag in ("r", "s", "t"):
        _archive_one(tag, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")

    # Rebuild Unified Provenance Ledger & upload to Drive
    subprocess.run(["python3", str(ROOT / "scripts/campaign_j3_provenance_and_archive.py"), "--stage", "build_ledger"], check=True)

    # Incremental P1 micro-panel expansion across R, S, T PDFs
    for tag in ("r", "s", "t"):
        c_dir = ROOT / "data" / f"campaign_{tag}"
        if c_dir.exists() and list(c_dir.rglob("*.pdf")):
            subprocess.run(
                ["python3", str(ROOT / "scripts/p1_extract_cn_major_year_panel.py"), "--incremental", "--only-dir", f"data/campaign_{tag}"],
                check=True,
            )
    subprocess.run(["python3", str(ROOT / "scripts/p1_clean_and_verify_major_panel.py")], check=True)

    # Polite Drive table sync (5s spacing to avoid shared quota bursts)
    for fid, fpath in [
        (DRIVE_P1_PQ_ID, P1_PQ),
        (DRIVE_P1_CSV_ID, P1_CSV),
        (DRIVE_VOC_PQ_ID, VOC_PQ),
        (DRIVE_VOC_CSV_ID, VOC_CSV),
    ]:
        out = run_gdrive_with_retry(["gdrive", "mutate", "update", fid, str(fpath)], max_attempts=6)
        print(f"  [Drive Sync] {fpath.name} -> {out}", flush=True)
        time.sleep(5)

    subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["pw_run", "pw_merge", "backfill_34", "archive_finalize"], required=True)
    ap.add_argument("--limit", type=int, default=250)
    args = ap.parse_args()
    if args.stage == "pw_run":
        return stage_pw_run(limit=args.limit)
    if args.stage == "pw_merge":
        return stage_pw_merge()
    if args.stage == "backfill_34":
        return stage_backfill_34()
    if args.stage == "archive_finalize":
        return stage_archive_finalize()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
