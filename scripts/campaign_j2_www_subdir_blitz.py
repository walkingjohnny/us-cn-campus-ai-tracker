#!/usr/bin/env python3
"""
Campaign J-2: Orthogonal Discovery Blitz via:
  (A) `www.<root_domain>` & `official_url` department subdirectories
      (/xxgk/, /jwc/, /zlb/, /jy/, /jiuye/, /zsjy/, /zlnb/, /zlbg/, /bkjxzlbg/, /xwgk/)
      for Zero-Tier-1 universities & missing 2024-2025 reports;
  (B) Verified-live parent report directories collected in Campaign J-1
      (data/campaign_j/j1/j1_parent_dirs.json) to harvest sibling 2024-2025 & historical reports!

All downloaded PDFs AND official HTML snapshots are saved with exact SHA-256 digests.
Stages:
  --stage discover  Scan subdirectories & J-1 parent directories for missing Tier-1 (uni, yr)
  --stage fetch     Download PDFs / snapshot official HTMLs with SHA-256 + CJK-despace parse
  --stage merge     Merge verified Tier-1 rows into Master Panel & VOC 2024-2025 table
"""
from __future__ import annotations

import argparse
import concurrent.futures
import html as html_lib
import json
import pathlib
import sys
import time
from collections import Counter
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf, extract_8pattern_pdfs
from campaign_h2_historical_url_rescue import fast_get_html, parse_pdf_upgraded, parse_text_upgraded
from campaign_h3_dns_subdomain_blitz import BAD_TITLE_KWS, NAV_KWS, _fast_html, detect_report_year
from campaign_i2_scorecard_2col_rescue import parse_scorecard_2col
from campaign_j1_dxsbb_edu_primary_upgrade import infer_year_from_text_or_url, is_ug_tier, save_html_snapshot
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
J1_PARENT_DIRS = ROOT / "data" / "campaign_j" / "j1" / "j1_parent_dirs.json"

OUT_DIR = ROOT / "data" / "campaign_j" / "j2"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
DISC_JSONL = OUT_DIR / "j2_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "j2_fetched.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"

UG_SUBDIRS = ("/xxgk/", "/jwc/", "/zlb/", "/jy/", "/jiuye/", "/zsjy/", "/bkjxzlbg/", "/jxzlbg/", "/zlbg/", "/xwgk/")
VOC_SUBDIRS = ("/xxgk/", "/zlnb/", "/zlbg/", "/jwc/", "/jy/", "/zsjy/", "/jxzl/", "/xwgk/")


def _discover_one(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    is_ug = grp == "UG"
    want = set(job["target_years"])
    seeds = job["seed_urls"]
    root_dom = job["root_domain"]

    t_start = time.time()
    DEADLINE = 18.0
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits_by_yr: dict[int, dict[str, Any]] = {}
    visited: set[str] = set()

    def scan_page(page_url: str, html_text: str, depth: int, via_tag: str) -> list[str]:
        soup = BeautifulSoup(html_text, "html.parser")
        nav_links: list[tuple[int, str]] = []
        for a in soup.find_all("a", href=True):
            href = html_lib.unescape((a.get("href") or "").strip())
            if not href or href.startswith(("javascript:", "#", "mailto:", "tel:")):
                continue
            txt = (a.get_text(" ", strip=True) or a.get("title") or "").strip()
            if not txt:
                continue
            full_u = urljoin(page_url, href)
            if full_u in visited:
                continue
            yr = detect_report_year(txt, href, is_ug)
            if yr is not None and yr in want and yr not in hits_by_yr:
                is_pdf = ".pdf" in full_u.lower() or "download.jsp" in full_u.lower() or "virtual_attach_file" in full_u.lower()
                hits_by_yr[yr] = {
                    "cohort_year": yr,
                    "title": txt[:120],
                    "page_url": page_url if is_pdf else full_u,
                    "pdf_url": full_u if is_pdf else "",
                    "via": via_tag,
                }
                continue
            if depth == 0 and any(k in txt for k in NAV_KWS) and not any(b in txt for b in BAD_TITLE_KWS):
                if root_dom and root_dom in urlparse(full_u).netloc.lower():
                    prio = 0 if any(k in txt for k in ("质量报告", "质量年报", "就业质量", "质量年度报告", "本科教学质量")) else 1
                    nav_links.append((prio, full_u))
        nav_links.sort(key=lambda x: x[0])
        return [u for _, u in nav_links[:5]]

    for seed_u, via_tag in seeds:
        if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
            break
        if seed_u in visited:
            continue
        visited.add(seed_u)
        code, fu, h = _fast_html(sess, seed_u, timeout_s=5.0)
        if code != 200 or not h or h == "__RAW_PDF__" or len(h) < 350:
            continue
        sub_pages = scan_page(fu, h, depth=0, via_tag=via_tag)
        for sp in sub_pages:
            if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
                break
            if sp in visited:
                continue
            visited.add(sp)
            c2, fu2, h2 = _fast_html(sess, sp, timeout_s=5.0)
            if c2 == 200 and h2 and h2 != "__RAW_PDF__" and len(h2) >= 350:
                scan_page(fu2, h2, depth=1, via_tag=f"{via_tag}_d1")

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "hits": list(hits_by_yr.values()),
    }


def stage_discover() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    t1_yrs_by_uni: dict[str, set[int]] = {}
    for r in panel:
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None:
            t1_yrs_by_uni.setdefault(r["uni_name_cn"].strip(), set()).add(int(r["cohort_year"]))

    j1_pdirs: dict[str, list[str]] = json.loads(J1_PARENT_DIRS.read_text(encoding="utf-8")) if J1_PARENT_DIRS.exists() else {}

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
        dom = (r.get("root_domain") or "").strip().lower()
        tier = r.get("uni_tier", "Regional_Applied_Public")
        is_ug = is_ug_tier(tier)
        have = t1_yrs_by_uni.get(uni, set())
        is_zero_t1 = len(have) == 0

        # Priority targets:
        # 1. Zero-T1 schools (target 2018-2025)
        # 2. Schools with J-1 verified parent dirs missing any year in 2018-2025
        # 3. Undergrad schools missing 2024 or 2025
        # 4. Vocational schools missing 2024 or 2025 (first 500 prioritized by having official_url)
        seeds: list[tuple[str, str]] = []
        pdirs = j1_pdirs.get(uni, [])
        for pd_u in pdirs[:3]:
            seeds.append((pd_u, "j1_pdir"))

        target_years: list[int] = []
        if is_zero_t1:
            target_years = [y for y in range(2025, 2017, -1) if y not in have]
        elif pdirs:
            target_years = [y for y in range(2025, 2017, -1) if y not in have]
        elif is_ug and (2024 not in have or 2025 not in have):
            target_years = [y for y in (2025, 2024, 2023) if y not in have]
        else:
            continue

        if not target_years:
            continue

        if dom and "." in dom:
            base = f"https://www.{dom}"
            subdirs = UG_SUBDIRS if is_ug else VOC_SUBDIRS
            for sd in subdirs:
                seeds.append((base + sd, f"www_{sd.strip('/')}"))
            if is_zero_t1:
                seeds.append((base + "/", "www_home"))

        if not seeds:
            continue

        jobs.append({
            "group": "UG" if is_ug else "VOC",
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "root_domain": dom,
            "target_years": target_years,
            "seed_urls": seeds[:12],
            "prio": 0 if pdirs else (1 if is_zero_t1 else 2),
        })

    jobs.sort(key=lambda j: (j["prio"], j["uni_name_cn"]))
    print(f"[J-2 DISCOVER] Jobs={len(jobs)} (pdir={sum(1 for j in jobs if j['prio']==0)}, zero_t1={sum(1 for j in jobs if j['prio']==1)}, ug_2425={sum(1 for j in jobs if j['prio']==2)})", flush=True)
    if not jobs:
        return 0

    t0 = time.time()
    done = 0
    total_hits = 0
    unis_with_hits = 0
    with DISC_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = {ex.submit(_discover_one, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    res = fut.result()
                except Exception:
                    j = futs[fut]
                    res = {"group": j["group"], "uni_name_cn": j["uni_name_cn"], "uni_tier": j["uni_tier"], "province": j["province"], "hits": []}
                if res["hits"]:
                    total_hits += len(res["hits"])
                    unis_with_hits += 1
                fh.write(json.dumps(res, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 100 == 0 or done == len(jobs):
                    print(f"  [J-2 DISC {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | unis_hit={unis_with_hits} | report_links={total_hits}", flush=True)
    print(f"[J-2 DISCOVER DONE in {time.time()-t0:.1f}s] unis_hit={unis_with_hits} | report_links={total_hits}", flush=True)
    return 0


def _fetch_hit(job: dict[str, Any]) -> dict[str, Any]:
    grp = job["group"]
    is_ug = grp == "UG"
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    pdf_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    html_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
    page_url = html_lib.unescape((job.get("page_url") or "").strip())
    pdf_url = html_lib.unescape((job.get("pdf_url") or "").strip())

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    rec = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "cohort_year": yr,
        "via": job.get("via", ""),
        "page_url": page_url,
        "pdf_url": pdf_url,
        "source_url": pdf_url or page_url,
        "status": "init",
        "sha256": "",
        "local_archive": "",
        "raw_format": "",
        "raw_bytes": 0,
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }

    html_text = ""
    if not pdf_url and page_url:
        code, fu, h = fast_get_html(sess, page_url)
        if code == 499:
            rec["status"] = "skipped_captcha"
            return rec
        if h == "__RAW_PDF__":
            pdf_url = fu
        elif code == 200 and h:
            page_url = fu
            html_text = h
            pdfs = extract_8pattern_pdfs(h, fu)
            if pdfs:
                first = pdfs[0]
                pdf_url = html_lib.unescape(first[0] if isinstance(first, (tuple, list)) else str(first))
        else:
            rec["status"] = f"html_http_{code}"
            return rec

    rec["page_url"] = page_url
    rec["pdf_url"] = pdf_url

    if pdf_url:
        if "download.jsp" in pdf_url.lower() and page_url and page_url != pdf_url:
            try:
                sess.get(page_url, timeout=7, verify=False)
            except Exception:
                pass
        st, out_p, sha = _stream_download_pdf(sess, pdf_url, page_url or pdf_url, pdf_dir, uni, yr, timeout_s=65)
        if st == "ok" and out_p is not None and out_p.exists():
            m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
            if m.get("dest_rate") is None and tlen >= 300 and not is_ug:
                try:
                    sc = parse_scorecard_2col(out_p, yr)
                    if sc and sc.get("dest_rate") is not None:
                        m["dest_rate"] = sc["dest_rate"]
                        snip = sc.get("snip", snip)
                except Exception:
                    pass
            rec.update({
                "source_url": pdf_url,
                "sha256": sha,
                "local_archive": str(out_p.relative_to(ROOT)),
                "raw_format": "pdf",
                "raw_bytes": out_p.stat().st_size,
                "text_len": tlen,
                "metrics": m,
                "audit_snippet": snip,
                "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
            })
            return rec
        rec["status"] = f"pdf_{st}"
        if not html_text:
            return rec

    if html_text:
        txt = BeautifulSoup(html_text, "html.parser").get_text("\n", strip=True)
        rec["text_len"] = len(txt)
        if len(txt) >= 500:
            m, snip = parse_text_upgraded(txt, yr, is_ug)
            if m.get("dest_rate") is not None:
                det_yr = infer_year_from_text_or_url(txt, page_url)
                if det_yr is not None and abs(det_yr - yr) >= 2:
                    rec["status"] = "html_year_mismatch"
                    return rec
                out_h, sha_h, nbytes = save_html_snapshot(html_text, html_dir, uni, yr, page_url)
                rec.update({
                    "source_url": page_url,
                    "sha256": sha_h,
                    "local_archive": str(out_h.relative_to(ROOT)),
                    "raw_format": "html",
                    "raw_bytes": nbytes,
                    "metrics": m,
                    "audit_snippet": snip,
                    "status": "html_ok",
                })
                return rec
            rec["status"] = "html_no_dest"
            return rec
        rec["status"] = "html_too_short"
    return rec


def stage_fetch() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    VOC_HTML_DIR.mkdir(parents=True, exist_ok=True)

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
                **h,
            })

    print(f"[J-2 FETCH] Todo hits={len(jobs)}", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    stats = Counter()
    done = 0
    with FETCHED_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
            futs = {ex.submit(_fetch_hit, j): j for j in jobs}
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
                if done % 50 == 0 or done == len(jobs):
                    print(f"  [J-2 FETCH {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | pdf_ok={stats['pdf_ok']} html_ok={stats['html_ok']} scanned={stats['pdf_scanned']} no_dest={stats['pdf_no_dest']}", flush=True)
    print(f"[J-2 FETCH DONE in {time.time()-t0:.1f}s] {dict(stats.most_common(12))}", flush=True)
    return 0


def stage_merge() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    if not FETCHED_JSONL.exists():
        return 0

    added = 0
    upgraded_t2 = 0
    enriched_t1 = 0
    for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "html_ok"):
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
        is_html = o["status"] == "html_ok"
        mth = (
            ("undergrad_campaign_j2_html" if o["group"] == "UG" else "vocational_campaign_j2_html")
            if is_html
            else ("undergrad_campaign_j2_pdf" if o["group"] == "UG" else "vocational_campaign_j2_pdf")
        )

        clean_m: dict[str, Any] = {}
        for k, v in m.items():
            if v is None:
                continue
            if k in RATE_COLS:
                rv = float(v)
                if rv > 1.0:
                    rv /= 100.0
                if 0.0 <= rv <= 1.0:
                    clean_m[k] = round(rv, 4)
            else:
                clean_m[k] = v
        clean_m["dest_rate"] = round(fv, 4)

        existing = by_key.get((uni, yr))
        if existing is not None:
            if is_t1(existing.get("extraction_method", "")) and existing.get("dest_rate") is not None:
                continue
            was_t2 = not is_t1(existing.get("extraction_method", ""))
            for k, v in clean_m.items():
                if k == "dest_rate" or existing.get(k) is None or was_t2:
                    existing[k] = v
            existing["source_url"] = o.get("source_url") or existing.get("source_url", "")
            existing["sha256"] = o.get("sha256", "")
            existing["local_archive"] = o.get("local_archive", "")
            existing["raw_format"] = o.get("raw_format") or ("html" if is_html else "pdf")
            existing["raw_bytes"] = o.get("raw_bytes") or existing.get("raw_bytes")
            existing["extraction_method"] = mth
            existing["audit_note"] = f"campaign_j2_subdir | {o.get('via','')}"
            if was_t2:
                upgraded_t2 += 1
            else:
                enriched_t1 += 1
        else:
            by_key[(uni, yr)] = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": o.get("local_archive", ""),
                "raw_format": o.get("raw_format") or ("html" if is_html else "pdf"),
                "raw_bytes": o.get("raw_bytes"),
                "extraction_method": mth,
                "audit_note": f"campaign_j2_subdir_new | {o.get('via','')}",
                **clean_m,
            }
            added += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[J-2 MERGE DONE] added={added} | upgraded_T2={upgraded_t2} | enriched_T1={enriched_t1} | Master={len(df)} | VOC_2425={len(voc_df)}", flush=True)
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
