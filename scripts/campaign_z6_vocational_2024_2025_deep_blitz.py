#!/usr/bin/env python3
"""
campaign_z6_vocational_2024_2025_deep_blitz.py
==============================================
Campaign Z6 (Round 6 of Z-series 10-Round Sweep):
  Dedicated Vocational 2024 & 2025 Deep Quality-Report Harvester across ALL ~950
  vocational colleges in the MOE registry (N=1,401) that have a live `.edu.cn`/`.cn`
  root_domain yet are STILL missing 2024 OR 2025 Tier-1 `dest_rate`!

  Directly probes the exact URL path patterns observed on vocational college quality
  report hubs (`/zlnb/`, `/zlnb.htm`, `/zlbg/`, `/zlbg.htm`, `/xxgk/`, `/xxgk.htm`,
  `/jyjx/zlnb.htm`, `/rcpy/zlndbg.htm`, `/xygl/zlnb.htm`, `/zlglc/`, `/dds/`, `/ddb/`,
  `/jwc/`, `/index/tzgg.htm`, `/xxgg/`) plus homepage quality-report link following,
  `.doc`/`.docx`/`.zip`/PDF parsing, and VSB image-gallery PDF assembly!
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import sys
import threading
import time
import urllib.parse
from collections import Counter
from typing import Any

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from campaign_z2_ug_xxgk_deep_pagination import (
    save_and_parse_extended,
    try_assemble_vsb_imggallery,
)
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_z" / "z6"
FETCH_JSONL = OUT_DIR / "z6_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "z6_done_unis.txt"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

VOC_DIRECT_PATHS = [
    "",
    "zlnb.htm",
    "zlnb/",
    "zlbg.htm",
    "zlbg/",
    "xxgk.htm",
    "xxgk/",
    "xxgg/",
    "xygl/zlnb.htm",
    "jyjx/zlnb.htm",
    "rcpy/zlndbg.htm",
]

REPORT_KW = (
    "质量报告", "质量年报", "质量年度报告", "职业教育质量", "年度报告",
    "就业质量", "就业报告", "人才培养质量",
)
NAV_KW = (
    "质量年报", "质量报告", "信息公开", "教学质量", "质量保障",
    "质量管理", "督导", "通知公告", "教育教学", "人才培养", "发展规划",
)


def _crawl_voc_one(
    uni: str,
    tier: str,
    prov: str,
    rd: str,
    t1_dest_keys: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    t_start = time.time()

    # Check if www.<rd> or <rd> is reachable first
    base_origin = ""
    home_html = ""
    home_final = ""
    for prefix in ("https://www.", "http://www.", "https://", "http://"):
        code, raw, _, fu = _http_get(sess, f"{prefix}{rd}/", timeout=(5, 9))
        if code == 200 and raw and len(raw) > 500:
            p = urllib.parse.urlparse(fu)
            base_origin = f"{p.scheme}://{p.netloc}"
            home_final = fu
            try:
                home_html = raw.decode("utf-8")
            except UnicodeDecodeError:
                home_html = raw.decode("gb18030", errors="ignore")
            break
    if not base_origin:
        return []

    parts = urllib.parse.urlparse(base_origin).netloc.lower().split(".")
    base_root = ".".join(parts[-3:]) if base_origin.endswith(".edu.cn") else ".".join(parts[-2:])

    def _try_file(furl: str, hint: str, pre_raw: bytes | None = None) -> None:
        if furl in seen_files or time.time() - t_start > 36:
            return
        seen_files.add(furl)
        # Only care about 2024/2025/2026 (or any missing year)
        yr_g = _infer_year(hint, furl)
        if yr_g and yr_g < 2024 and (uni, yr_g) in t1_dest_keys:
            return
        raw = pre_raw
        final_url = furl
        if raw is None:
            code, raw, _, final_url = _http_get(sess, furl, timeout=(6, 15))
            if code != 200 or not raw:
                return
        res = save_and_parse_extended(
            uni, "VOC", tier, prov, final_url, raw, hint,
            t1_dest_keys, VOC_PDF_DIR, VOC_DOC_DIR,
        )
        if res:
            hits.append(res)
            if res.get("status") in ("pdf_ok", "docx_ok", "doc_ok") and (res.get("metrics") or {}).get("dest_rate") is not None:
                t1_dest_keys.add((uni, int(res["cohort_year"])))

    def _parse_page(html: str, final_url: str, depth: int) -> None:
        soup = BeautifulSoup(html, "html.parser")
        title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:160]

        found_bin = False
        for _item in _extract_hidden_binary_urls(html, final_url):
            hurl = _item[1] if isinstance(_item, tuple) else _item
            hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
            if not y1mod._is_bad_link(hurl, f"{title} {hhint}"):
                _try_file(hurl, f"{title} {hhint} {hurl}")
                found_bin = True

        next_links: list[tuple[int, str]] = []
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
                continue
            txt = a.get_text(" ", strip=True)
            full = urllib.parse.urljoin(final_url, href)
            if y1mod._is_bad_link(full, txt):
                continue
            low_f = full.lower()
            is_bin = any(k in low_f for k in (".pdf", ".docx", ".doc", ".zip", "downloadattach", "virtual_attach", "downfile", "download.jsp", "infofile_download"))
            if is_bin:
                if y1mod._is_good_report_hint(txt, full) or any(k in title for k in REPORT_KW) or depth >= 1:
                    _try_file(full, f"{title} {txt}")
                    found_bin = True
            elif depth < 2:
                fhost = urllib.parse.urlparse(full).netloc.lower()
                if base_root and not fhost.endswith(base_root):
                    continue
                if any(k in txt for k in REPORT_KW) or any(k in low_f for k in ("zlnb", "zlbg", "zlndbg", "jyzl")):
                    yr_g = _infer_year(txt, full)
                    if yr_g and yr_g < 2024 and (uni, yr_g) in t1_dest_keys:
                        continue
                    next_links.append((0, full))
                elif depth == 0 and any(k in txt for k in NAV_KW):
                    next_links.append((1, full))

        if not found_bin and depth >= 1:
            ig = try_assemble_vsb_imggallery(sess, html, final_url, title, uni, "VOC", tier, prov, t1_dest_keys, VOC_PDF_DIR)
            if ig:
                hits.append(ig)

        next_links.sort(key=lambda x: x[0])
        for _, nu in next_links[:10]:
            _visit(nu, depth + 1)

    def _visit(url: str, depth: int) -> None:
        if url in seen_pages or depth > 2 or time.time() - t_start > 36:
            return
        seen_pages.add(url)
        code, raw, ct, final_url = _http_get(sess, url, timeout=(5, 10))
        if code != 200 or not raw:
            return
        ct = (ct or "").lower()
        if raw[:5] == b"%PDF-" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0") or "pdf" in ct or "word" in ct:
            _try_file(final_url, final_url, pre_raw=raw)
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        _parse_page(html, final_url, depth)

    seen_pages.add(home_final)
    _parse_page(home_html, home_final, 0)

    # Probe direct vocational quality-report paths if still missing 2024 or 2025
    for p in VOC_DIRECT_PATHS[1:]:
        if time.time() - t_start > 36:
            break
        if (uni, 2024) in t1_dest_keys and (uni, 2025) in t1_dest_keys:
            break
        _visit(f"{base_origin}/{p}", 1)
    return hits


def stage_crawl() -> int:
    for d in (OUT_DIR, VOC_PDF_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    t1_dest_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}
    seen_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    seen_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    targets = []
    for r in reg:
        if r.get("level") == "本科":
            continue
        u = r["uni_name_cn"]
        rd = (r.get("root_domain") or "").strip().lower()
        if not rd or u in done_unis:
            continue
        if (u, 2024) in t1_dest_keys and (u, 2025) in t1_dest_keys:
            continue
        targets.append((u, r.get("uni_tier", "高职专科"), r.get("province", ""), rd))

    # Prioritize `.edu.cn` first since hit rate is highest
    targets.sort(key=lambda x: (0 if ".edu.cn" in x[3] else 1, x[0]))
    print(f"[Z6 VOC 2024-2025 BLITZ] Deep-crawling {len(targets)} vocational colleges missing 2024/2025 (36 threads)...", flush=True)

    t0 = time.time()
    stats = Counter()
    lock = threading.Lock()
    done = 0

    def _run_one(it):
        u, tier, prov, rd = it
        return u, _crawl_voc_one(u, tier, prov, rd, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
        futs = {ex.submit(_run_one, it): it for it in targets}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                u, rows = fut.result()
            except Exception:
                continue
            with lock:
                with DONE_UNIS_TXT.open("a", encoding="utf-8") as df:
                    df.write(u + "\n")
                for row in rows:
                    sha = row.get("sha256", "")
                    if sha and sha in seen_shas:
                        continue
                    seen_shas.add(sha)
                    with FETCH_JSONL.open("a", encoding="utf-8") as jf:
                        jf.write(json.dumps(row, ensure_ascii=False) + "\n")
                    stats[row.get("status", "other")] += 1
                    print(
                        f"  [Z6-HIT] {row['uni_name_cn']} {row['cohort_year']} | "
                        f"{row['status']} | dest={(row.get('metrics') or {}).get('dest_rate')} | {row['source_url'][:85]}",
                        flush=True,
                    )
                if done % 80 == 0 or done == len(targets):
                    print(f"  [Z6 {done}/{len(targets)} in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)

    print(f"[Z6 CRAWL DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Z6 MERGE] Missing z6_fetched.jsonl", flush=True)
        return 1
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ)
    voc_keys = {(str(r["uni_name_cn"]), int(r["cohort_year"])) for _, r in voc_df.iterrows()}

    added_dest = upgraded_t2 = upgraded_t1 = added_meta = 0
    by_yr = Counter()
    new_voc_rows: list[dict[str, Any]] = []

    for ln in FETCH_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "doc_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        key = (uni, yr)
        method = f"vocational_campaign_z6_{o.get('raw_format','pdf')}"

        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1 += 1
                    by_yr[yr] += 1
                continue
            if not has_dest:
                continue
            ex.update({
                "extraction_method": method,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Z6_voc_2425_blitz: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_yr[yr] += 1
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
                "audit_note": f"Z6_voc_2425_blitz: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Z6_official_report_meta_no_headline_dest",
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
            by_yr[yr] += 1

        if yr in (2024, 2025) and has_dest and key not in voc_keys:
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

    if added_dest + upgraded_t2 + upgraded_t1 + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)

    print(
        f"[Z6 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1} | added_meta_T1={added_meta} | "
        f"new_voc_2425={len(new_voc_rows)} | by_yr={dict(sorted(by_yr.items()))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    return stage_crawl() if args.stage == "crawl" else stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
