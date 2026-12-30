#!/usr/bin/env python3
"""
campaign_x2_hidden_vsb_pdf_harvester.py
=======================================
Campaign X2 (Round 2 of 5-Round Sweep):
  Systematically mines ALL ~3,090 `html_no_dest` official `.edu.cn` pages logged
  across prior campaigns (L-2 through V-2) whose report PDFs were hidden behind:
    1. `virtual_attach_file.vsb?afc=...`
    2. `system/resource/storage/download.jsp?mark=...`
    3. `system/_content/download.jsp?urltype=news.DownloadAttachUrl...`
    4. `showVsbpdfIframe(...)` / `PDFObject.embed(...)` / `pdfjs?file=...`
    5. `infoFile_download` / `downloadFile` / `down.jsp` / `getFile` / `.docx`
  Filters to `(uni_name_cn, cohort_year)` keys still lacking a verified Tier-1
  `dest_rate`, fetches HTML + hidden binary attachments across 24 threads,
  verifies `%PDF` / `PK\x03\x04` magic bytes, extracts full metrics via
  `parse_text_upgraded`, logs every result, and merges verified Tier-1 records.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
import json
import pathlib
import re
import subprocess
import sys
import time
import urllib.parse
import zipfile
from collections import Counter
from typing import Any

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_x" / "x2"
FETCH_JSONL = OUT_DIR / "x2_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


def _extract_hidden_binary_urls(html: str, base_url: str) -> list[tuple[int, str, str]]:
    """Return prioritized list of (prio, abs_url, label) for hidden PDF/DOCX/VSB attachment endpoints."""
    found: list[tuple[int, str, str]] = []
    seen: set[str] = set()

    def _add(prio: int, raw_u: str, lbl: str):
        u = raw_u.strip().replace("&amp;", "&").replace("\\/", "/")
        if not u or u.startswith(("javascript:", "mailto:", "#", "data:")):
            return
        full = urllib.parse.urljoin(base_url, u)
        if full not in seen:
            seen.add(full)
            found.append((prio, full, lbl))

    # 1. JS-embedded VSB / PDFObject / pdf.js / virtual_attach_file / download.jsp
    js_pats = [
        (0, r'showVsbpdfIframe\s*\(\s*["\']([^"\']+)["\']'),
        (0, r'PDFObject\.embed\s*\(\s*["\']([^"\']+)["\']'),
        (0, r'["\']([^"\']*?virtual_attach_file\.vsb\?[^"\']+)["\']'),
        (0, r'["\']([^"\']*?system/resource/storage/download\.jsp\?[^"\']+)["\']'),
        (0, r'["\']([^"\']*?system/_content/download\.jsp\?[^"\']+)["\']'),
        (1, r'["\']([^"\']*?infoFile_download\?[^"\']+)["\']'),
        (1, r'file=([^"\'&\s]+\.(?:pdf|PDF))'),
        (1, r'["\']([^"\']*?(?:__local|_upload|upload|files|DFS)[^"\']*?\.(?:pdf|PDF)(?:\?[^"\']*)?)["\']'),
    ]
    for pr, pat in js_pats:
        for m in re.finditer(pat, html, re.I):
            _add(pr, urllib.parse.unquote(m.group(1)), "js_embed")

    # 2. HTML tags: <a>, <iframe>, <embed>, <object>, <script src>
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup.find_all(["a", "iframe", "embed", "object"]):
        href = tag.get("href") or tag.get("src") or tag.get("data") or ""
        lbl = tag.get_text(" ", strip=True)
        low = href.lower()
        if "企业" in lbl and "参与" in lbl:
            continue
        if any(k in low for k in (
            "virtual_attach_file.vsb", "storage/download.jsp", "downloadattachurl",
            "infofile_download", "downloadfile", "down.jsp", "getfile", "/down/",
        )):
            _add(0, href, lbl or "attach_endpoint")
        elif any(k in low for k in (".pdf", ".docx")):
            _add(1, href, lbl or "direct_bin")
        elif tag.name == "iframe" and ("pdf" in low or "viewer" in low or "__local" in low):
            _add(1, href, "iframe_viewer")

    found.sort(key=lambda x: x[0])
    return found[:12]


def _get_bytes(sess: requests.Session, url: str, referer: str = "", timeout=(6, 14), max_bytes=45 * 1024 * 1024) -> tuple[int, bytes, str]:
    headers = {"Referer": referer} if referer else {}
    urls = [url]
    if url.startswith("https://"):
        urls.append("http://" + url[len("https://") :])
    for u in urls:
        t0 = time.time()
        try:
            r = sess.get(u, headers=headers, timeout=timeout, verify=False, stream=True, allow_redirects=True)
            if r.status_code != 200:
                r.close()
                continue
            chunks = []
            tot = 0
            for ch in r.iter_content(65536):
                if ch:
                    chunks.append(ch)
                    tot += len(ch)
                if tot > max_bytes or time.time() - t0 > 22:
                    break
            r.close()
            return 200, b"".join(chunks), r.url
        except Exception:
            continue
    return 0, b"", url


def _process_one(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    grp = job["group"]
    is_ug = grp == "UG"
    page_url = job["source_url"]
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    # 1. Obtain HTML from local snapshot if available, else fetch live
    html = ""
    la = job.get("local_archive", "")
    if la and (ROOT / la).exists():
        raw_h = (ROOT / la).read_bytes()
        try:
            html = raw_h.decode("utf-8")
        except Exception:
            html = raw_h.decode("gb18030", "ignore")
    if len(html) < 300:
        code, raw_h, page_url = _get_bytes(sess, page_url, timeout=(6, 12), max_bytes=3 * 1024 * 1024)
        if code != 200 or len(raw_h) < 300:
            return {**job, "status": "x2_page_unreachable"}
        if raw_h.startswith(b"%PDF"):
            cands = [(0, page_url, "direct_pdf")]
        else:
            try:
                html = raw_h.decode("utf-8")
            except Exception:
                html = raw_h.decode("gb18030", "ignore")
            cands = _extract_hidden_binary_urls(html, page_url)
    else:
        cands = _extract_hidden_binary_urls(html, page_url)

    if not cands:
        return {**job, "status": "x2_no_hidden_attach"}

    best_nodest: dict[str, Any] | None = None
    best_scanned: dict[str, Any] | None = None

    for _, att_url, lbl in cands[:6]:
        code, raw, final_u = _get_bytes(sess, att_url, referer=page_url)
        if code != 200 or len(raw) < 4000:
            continue
        sha = hashlib.sha256(raw).hexdigest()

        if raw.startswith(b"%PDF"):
            out_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
            fp = out_dir / f"{uni}_{yr}_{sha[:8]}.pdf"
            fp.write_bytes(raw)
            try:
                txt = subprocess.check_output(["pdftotext", str(fp), "-"], stderr=subprocess.DEVNULL, timeout=18).decode("utf-8", "ignore")
            except Exception:
                txt = ""
            # Reject enterprise annual reports
            head = txt[:600].replace("\n", " ")
            if "参与" in head and "有限公司" in head and "学校" not in head[:40]:
                fp.unlink(missing_ok=True)
                continue
            if len(txt.strip()) < 800:
                if best_scanned is None:
                    best_scanned = {
                        **job, "source_url": final_u, "sha256": sha,
                        "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
                        "raw_bytes": len(raw), "status": "pdf_scanned", "metrics": {},
                        "audit_snippet": f"x2_from:{page_url[:70]}",
                    }
                continue
            metrics, snip = parse_text_upgraded(txt, yr, is_ug)
            if metrics.get("dest_rate") is not None:
                return {
                    **job, "source_url": final_u, "sha256": sha,
                    "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
                    "raw_bytes": len(raw), "status": "pdf_ok", "metrics": metrics,
                    "audit_snippet": (snip or lbl)[:120],
                }
            if best_nodest is None:
                best_nodest = {
                    **job, "source_url": final_u, "sha256": sha,
                    "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
                    "raw_bytes": len(raw), "status": "pdf_no_dest", "metrics": metrics,
                    "audit_snippet": f"x2_from:{page_url[:70]}",
                }
        elif raw.startswith(b"PK\x03\x04"):
            try:
                with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                    if "word/document.xml" not in zf.namelist():
                        continue
                    txt = re.sub(r"<[^>]+>", " ", zf.read("word/document.xml").decode("utf-8", "ignore"))
            except Exception:
                continue
            if len(txt.strip()) < 500:
                continue
            metrics, snip = parse_text_upgraded(txt, yr, is_ug)
            if metrics.get("dest_rate") is not None:
                out_dir = UG_DOC_DIR if is_ug else VOC_DOC_DIR
                fp = out_dir / f"{uni}_{yr}_{sha[:8]}.docx"
                fp.write_bytes(raw)
                return {
                    **job, "source_url": final_u, "sha256": sha,
                    "local_archive": str(fp.relative_to(ROOT)), "raw_format": "docx",
                    "raw_bytes": len(raw), "status": "docx_ok", "metrics": metrics,
                    "audit_snippet": (snip or lbl)[:120],
                }

    if best_nodest is not None:
        return best_nodest
    if best_scanned is not None:
        return best_scanned
    return {**job, "status": "x2_attach_not_pdf"}


def stage_run() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    done_urls: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done_urls.add(o.get("orig_html_url") or o.get("source_url", ""))
                except Exception:
                    pass

    jobs: list[dict[str, Any]] = []
    seen_u: set[str] = set(done_urls)
    for lf in sorted((ROOT / "data").rglob("*_fetched.jsonl")):
        if "campaign_x" in str(lf):
            continue
        for ln in lf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if '"html_no_dest"' not in ln:
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            if o.get("status") != "html_no_dest":
                continue
            uni = o.get("uni_name_cn")
            yr = int(o.get("cohort_year", 0) or 0)
            url = (o.get("source_url") or "").strip()
            if not uni or not yr or not url or url in seen_u:
                continue
            if (uni, yr) in t1_dest:
                continue
            seen_u.add(url)
            jobs.append(
                {
                    "group": o.get("group", "UG"),
                    "uni_name_cn": uni,
                    "uni_tier": o.get("uni_tier", ""),
                    "province": o.get("province", ""),
                    "cohort_year": yr,
                    "source_url": url,
                    "orig_html_url": url,
                    "local_archive": o.get("local_archive", ""),
                }
            )

    # Prioritize recent years (2024-2026) and UG first
    jobs.sort(key=lambda j: (0 if j["cohort_year"] >= 2024 else 1, 0 if j["group"] == "UG" else 1, -j["cohort_year"]))
    print(f"[X2 HIDDEN VSB HARVESTER] Processing {len(jobs)} unique unfulfilled html_no_dest URLs (24 threads)...", flush=True)
    if not jobs:
        return 0

    t0 = time.time()
    counts = Counter()
    done = 0
    with FETCH_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            for res in ex.map(_process_one, jobs):
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                counts[res["status"]] += 1
                if done % 100 == 0 or done == len(jobs):
                    print(
                        f"  [X2 {done}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}",
                        flush=True,
                    )
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        if st == "pdf_no_dest":
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or not is_genuine_report_text(fp, is_ug):
                continue
            if sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None) < 2:
                continue
        elif not has_dest:
            continue

        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_x2_vsb_{o.get('raw_format','pdf')}"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                continue
            if not has_dest:
                continue
            ex.update(
                {
                    "extraction_method": method,
                    "source_url": o["source_url"],
                    "sha256": o["sha256"],
                    "local_archive": o["local_archive"],
                    "raw_format": o.get("raw_format", "pdf"),
                    "raw_bytes": o.get("raw_bytes", 0),
                    "audit_note": f"X2_hidden_vsb: {str(o.get('audit_snippet',''))[:120]}",
                }
            )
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
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"X2_hidden_vsb: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "X2_official_report_meta_no_headline_dest",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            if has_dest:
                added_dest += 1
            else:
                added_meta += 1
            by_gy[(o["group"], yr)] += 1

        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append(
                {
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
                }
            )

    if added_dest + upgraded_t2 + upgraded_t1_dest + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[X2 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["run", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "run":
        return stage_run()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
