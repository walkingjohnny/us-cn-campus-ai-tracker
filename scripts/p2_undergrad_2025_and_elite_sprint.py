#!/usr/bin/env python3
"""
p2_undergrad_2025_and_elite_sprint.py
=====================================
Campaign F — Track P2 (2025/2026 Undergrad Quality Reports) + Track P3 (Elite 141 & Zero-Tier-1 Undergrad Recovery):
Re-scans all 1,276 undergraduate universities' proven official `.edu.cn` xxgk/jwc/bkjxzlbg
list pages (derived from `data/undergrad_quality/state/discovered_edu_reports.json` plus
curated Elite 11 zero-Tier-1 seeds) using our upgraded 6-pattern Chinese CMS PDF extractor
(`showVsbpdfIframe`, `viewer.html?file=`, `virtual_attach_file.vsb`, `download.jsp`,
`infoFile_download`, `<iframe/embed>`, `<a href=".pdf">` + `a.get("title")`) and streaming
1.5 MB / 5s read cap.

Stages:
  --stage discover       : Scan list pages -> find 2025/2026 reports (all UGs) + 2018-2026 missing T1 (Elite 141 & 0-T1 UGs)
  --stage fetch          : Download & SHA-256 verify PDFs, extract metrics via pdftotext + structural regex
  --stage mineru-submit  : Submit scanned/empty/timed-out direct PDF URLs to MinerU v4 Cloud VLM (<=40/batch, 65s pacing)
  --stage mineru-harvest : Incrementally harvest done MinerU VLM Markdown results
  --stage merge          : Merge all verified Tier-1 rows into master panel & undergrad_quality_all_2018_2025.{parquet,csv}
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import urllib3
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urljoin, urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from harvest_undergrad_quality_reports import extract_undergrad_metrics, infer_cohort_year
from remine_structural_fields_all_corpus import extract_structural_fields

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"
DISC_OLD_JSON = ROOT / "data" / "undergrad_quality" / "state" / "discovered_edu_reports.json"
UG_ALL_PQ = ROOT / "data" / "undergrad_quality" / "undergrad_quality_all_2018_2025.parquet"
UG_ALL_CSV = ROOT / "data" / "undergrad_quality" / "undergrad_quality_all_2018_2025.csv"

WORK_DIR = ROOT / "data" / "undergrad_quality" / "campaign_f"
PDF_DIR = WORK_DIR / "raw_pdfs"
DISC_NEW_JSON = WORK_DIR / "discovered_f.json"
FETCHED_JSONL = WORK_DIR / "fetched_f.jsonl"
MINERU_BATCHES_JSON = WORK_DIR / "mineru_batches_f.json"
MINERU_RESULTS_JSONL = WORK_DIR / "mineru_results_f.jsonl"

MINERU_API_BASE = "https://mineru.net/api/v4"
ELITE_TIERS = {
    "985_DoubleFirstClass_A",
    "985_DoubleFirstClass_B",
    "211_DoubleFirstClass",
    "211_DoubleFirstClass_Eng",
    "DoubleFirstClass",
}

CURATED_ELITE_SEEDS: dict[str, list[str]] = {
    "四川大学": [
        "https://xxgk.scu.edu.cn/index/xsgl/jxzlxx/1.htm",
        "https://xxgk.scu.edu.cn/index/xsgl/jxzlxx.htm",
        "https://xxgk.scu.edu.cn/info/1115/6503.htm",
        "https://xxgk.scu.edu.cn/info/1115/6133.htm",
        "https://xxgk.scu.edu.cn/info/1115/5375.htm",
    ],
    "重庆大学": [
        "https://gongkai.cqu.edu.cn/xxgkqd/jxzlxx/bkjxzlbg.htm",
        "https://gongkai.cqu.edu.cn/info/1239/4784.htm",
        "https://gongkai.cqu.edu.cn/xxgkqd/jbxx/xxgkndbg.htm",
    ],
    "东北师范大学": [
        "https://publish.nenu.edu.cn/gksx/jxzlxx/bkjxzlbg.htm",
        "https://publish.nenu.edu.cn/gksx/jxzlxx.htm",
    ],
    "福州大学": [
        "https://xwgk.fzu.edu.cn/xxgk/info/1067/31364.htm",
        "https://xwgk.fzu.edu.cn/xxgk/jxzlxx/bkjxzlbg.htm",
        "https://xwgk.fzu.edu.cn/xxgk/index.htm",
    ],
    "西藏大学": [
        "https://jwc.xzu.edu.cn/info/1008/2091.htm",
        "https://jwc.xzu.edu.cn/zlbg.htm",
        "https://www.xzu.edu.cn/xxgk.htm",
    ],
    "北京协和医学院": [
        "https://pumc.edu.cn/tzgg/76307032fb0e41739ccdf9b1b8b53fc7.htm",
        "https://www.pumc.edu.cn/xxgk/jxzlxx/index.htm",
        "https://www.pumc.edu.cn/xxgk/index.htm",
    ],
    "上海体育大学": [
        "https://xwgk.sus.edu.cn/xxgkml1/xxgkml1/jxgl/bkjxzlbg.htm",
        "https://xwgk.sus.edu.cn/info/1046/15045.htm",
    ],
    "中国人民公安大学": [
        "https://www.ppsuc.edu.cn/index/xxgk/jxzlxx/bkjxzlbg1.htm",
        "https://www.ppsuc.edu.cn/xxgk/jxzlxx/bkjxzlbg.htm",
    ],
    "哈尔滨工业大学": [
        "https://xxgk.hit.edu.cn/",
        "https://jwc.hit.edu.cn/",
        "https://www.hit.edu.cn/xxgk.htm",
    ],
    "南京医科大学": [
        "https://xxgk.njmu.edu.cn/",
        "https://jwc.njmu.edu.cn/",
        "https://xiaoban.njmu.edu.cn/",
    ],
    "石河子大学": [
        "https://xxgk.shzu.edu.cn/",
        "https://jwc.shzu.edu.cn/",
    ],
}

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"


def is_t1(method: str) -> bool:
    m = (method or "").lower()
    return bool(m) and not any(t in m for t in ("gaokao_cn", "dxsbb", "secondary", "tier2", "news", "media"))


def _stream_get_html(url: str, timeout: float = 7.0, max_bytes: int = 1_500_000) -> tuple[int, str, str]:
    """Streaming HTML fetch with strict size & wall-clock caps (prevents stuck sockets)."""
    try:
        t0 = time.time()
        with requests.get(
            url,
            timeout=(4.0, timeout),
            verify=False,
            stream=True,
            headers={"User-Agent": UA, "Accept": "text/html,application/xhtml+xml,*/*;q=0.8"},
        ) as r:
            ct = (r.headers.get("Content-Type") or "").lower()
            if "pdf" in ct or "octet-stream" in ct or "zip" in ct or "msword" in ct:
                return r.status_code, r.url, ""
            chunks = []
            got = 0
            for ch in r.iter_content(chunk_size=16384):
                if ch:
                    chunks.append(ch)
                    got += len(ch)
                if got >= max_bytes or (time.time() - t0) > (timeout + 1.5):
                    break
            raw = b"".join(chunks)
            enc = r.encoding or "utf-8"
            if enc.lower() in ("iso-8859-1", "latin-1"):
                enc = "utf-8"
            try:
                txt = raw.decode(enc, errors="ignore")
            except Exception:
                txt = raw.decode("utf-8", errors="ignore")
            if "charset=gb" in txt[:1200].lower() and enc.lower() == "utf-8":
                try:
                    txt = raw.decode("gb18030", errors="ignore")
                except Exception:
                    pass
            return r.status_code, r.url, txt
    except Exception:
        return 0, url, ""


def derive_list_urls(urls: list[str]) -> list[str]:
    """Derive parent list/directory URLs from known report article URLs (Sudy/Hanweb/VSB/etc.)."""
    out: list[str] = []
    seen: set[str] = set()

    def _add(u: str) -> None:
        u = u.split("#")[0].strip()
        if u and u.startswith("http") and u not in seen:
            seen.add(u)
            out.append(u)

    for u in urls:
        u_clean = u.split("#")[0].strip()
        if not u_clean.startswith("http"):
            continue
        p = urlparse(u_clean)
        host = f"{p.scheme}://{p.netloc}"
        path = p.path or "/"

        # If it's already a list page, keep it first!
        if any(k in path.lower() for k in ("list", "index", "bkjxzlbg", "jxzl", "xxgk", "zlbg")) and not path.lower().endswith(".pdf"):
            _add(u_clean)

        # 1. Sudy Webplus: /.../2024/1224/c1234a56789/page.htm -> /1234/list.htm & /{prefix}/1234/list.htm
        m = re.search(r"^(.*?)/\d{4}/\d{4}/c(\d+)a\d+/page\.htm", path, re.I)
        if m:
            pref, cid = m.group(1), m.group(2)
            _add(f"{host}{pref}/{cid}/list.htm")
            _add(f"{host}/{cid}/list.htm")

        # 2. Hanweb: /art/2024/12/20/art_1234_56789.html -> /col/col1234/index.html
        m = re.search(r"^(.*?)/art/\d{4}/\d{1,2}/\d{1,2}/art_(\d+)_\d+\.html?", path, re.I)
        if m:
            pref, cid = m.group(1), m.group(2)
            _add(f"{host}{pref}/col/col{cid}/index.html")
            _add(f"{host}/col/col{cid}/index.html")

        # 3. Parent directory of article pages (if not raw /__local/ or /_upload/)
        if not any(b in path.lower() for b in ("/__local/", "/_upload/", "/upload/", "/attachment/", ".pdf")):
            parent = path.rsplit("/", 1)[0]
            if parent and parent not in ("", "/info"):
                _add(f"{host}{parent}/")
            # Also add root xxgk portal if subdomain is xxgk/xwgk/gongkai/publish/jwc
            if any(p.netloc.lower().startswith(sub) for sub in ("xxgk.", "xwgk.", "gongkai.", "publish.", "jwc.", "dean.")):
                _add(f"{host}/")

        # 4. Also keep direct article URL if it is an html page (useful for Elite seeds)
        if not path.lower().endswith(".pdf"):
            _add(u_clean)

    return out[:8]


def extract_6pattern_pdfs(html: str, base_url: str) -> list[tuple[str, str]]:
    """6-pattern Chinese CMS PDF extractor returning [(pdf_url, label), ...]."""
    found: list[tuple[str, str]] = []
    seen: set[str] = set()

    def _add(u: str, lbl: str) -> None:
        if not u:
            return
        u = u.strip().replace("\\/", "/")
        if u.lower().startswith(("javascript:", "mailto:", "data:")):
            return
        full = urljoin(base_url, u)
        # Never treat viewer.html itself as the PDF URL
        if "viewer.html" in full.lower() and "file=" in full.lower():
            qs = parse_qs(urlparse(full).query)
            if "file" in qs and qs["file"]:
                full = urljoin(base_url, unquote(qs["file"][0]))
        if full not in seen:
            seen.add(full)
            found.append((full, lbl))

    # Pattern 1: showVsbpdfIframe("/__local/...pdf", ...)
    for m in re.finditer(r'showVsbpdfIframe\s*\(\s*["\']([^"\']+\.pdf[^"\']*)["\']', html, re.I):
        _add(m.group(1), "vsb_pdf_iframe")

    # Pattern 2: viewer.html?file=...pdf
    for m in re.finditer(r'viewer\.html\?[^"\'<>\s]*file=([^"\'<>&\s]+)', html, re.I):
        _add(unquote(m.group(1)), "pdfjs_viewer")

    # Pattern 3: virtual_attach_file.vsb / download.jsp / infoFile_download / DownloadAttach
    for m in re.finditer(
        r'["\']([^"\']*(?:virtual_attach_file\.vsb|download\.jsp|infoFile_download|DownloadAttach|downloadFile)[^"\']*)["\']',
        html,
        re.I,
    ):
        u_cand = m.group(1)
        if any(bad in u_cand.lower() for bad in (".jpg", ".png", ".gif", ".css", ".js", ".ico")):
            continue
        _add(u_cand, "cms_download")

    # Pattern 4: <iframe/embed src="...pdf">
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup.find_all(["iframe", "embed", "object"]):
        src = tag.get("src") or tag.get("data") or ""
        if ".pdf" in src.lower() or "viewer.html" in src.lower():
            _add(src, "iframe_embed")

    # Pattern 5: <a href="...pdf"> (check both text and title attr!)
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        lbl = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
        if ".pdf" in href.lower() or "infofile_download" in href.lower() or "download.jsp" in href.lower() or "virtual_attach_file.vsb" in href.lower():
            if not any(bad in href.lower() for bad in (".jpg", ".png", ".gif", ".doc", ".xls", ".rar")):
                _add(href, lbl[:80])

    # Pattern 6: Raw regex for any /__local/...pdf or /_upload/...pdf
    for m in re.finditer(r'["\'](/[^"\'\s<>]*(?:__local|_upload|upload|attachment|files)[^"\'\s<>]*\.pdf(?:\?[^"\'\s<>]*)?)["\']', html, re.I):
        _add(m.group(1), "raw_upload_pdf")

    return found


def _is_quality_report_link(text: str, href: str) -> bool:
    t = (text or "").strip()
    h = (href or "").lower()
    if any(b in t for b in ("部门决算", "部门预算", "信息公开工作年度报告", "信息公开年度报告", "财务", "招生章程", "艺术教育", "体育工作", "继续教育", "留学生", "招标")):
        return False
    if any(k in t for k in ("本科教学质量报告", "本科教育教学质量报告", "教学质量报告", "教学质量年度报告", "就业质量报告", "毕业生就业质量", "质量年度报告")):
        return True
    if any(k in h for k in ("bkjxzl", "jxzlbg", "jyzl")):
        return True
    return False


def _discover_one_uni(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    target_years = set(job["target_years"])
    seed_urls = job["seed_urls"]

    hits: dict[int, dict[str, Any]] = {}
    article_candidates: list[tuple[int, str, str]] = []  # (year, title, url)
    visited: set[str] = set()

    # Pass A: scan list/seed pages
    for su in seed_urls:
        if su in visited:
            continue
        visited.add(su)
        code, final_u, html = _stream_get_html(su, timeout=6.5)
        if code != 200 or not html:
            continue

        soup = BeautifulSoup(html, "html.parser")
        page_title = soup.title.get_text(" ", strip=True) if soup.title else ""

        # Check if THIS seed page itself is a quality report article (e.g. Curated Elite seed)
        if _is_quality_report_link(page_title, final_u):
            yr = infer_cohort_year(page_title, final_u)
            if yr in target_years:
                pdfs = extract_6pattern_pdfs(html, final_u)
                if pdfs:
                    hits[yr] = {"cohort_year": yr, "title": page_title[:100], "page_url": final_u, "pdf_url": pdfs[0][0], "via": "direct_seed_pdf"}
                else:
                    hits.setdefault(yr, {"cohort_year": yr, "title": page_title[:100], "page_url": final_u, "pdf_url": "", "via": "direct_seed_html"})

        # Scan all links on page
        sub_list_urls: list[str] = []
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.lower().startswith(("javascript:", "mailto:", "#")):
                continue
            txt = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
            full = urljoin(final_u, href)

            # Follow sub-column link to 本科教学质量报告 if we're on a portal root
            if any(k in txt for k in ("本科教学质量报告", "本科教育教学质量报告", "教学质量信息", "教学质量报告")) and not infer_cohort_year(txt, full):
                if full not in visited and len(sub_list_urls) < 3 and not full.lower().endswith(".pdf"):
                    sub_list_urls.append(full)
                continue

            if not _is_quality_report_link(txt, full):
                continue

            yr = infer_cohort_year(txt, full)
            if yr not in target_years or yr in hits:
                continue

            if full.lower().endswith(".pdf") or "infofile_download" in full.lower() or "virtual_attach_file.vsb" in full.lower():
                hits[yr] = {"cohort_year": yr, "title": txt[:100], "page_url": final_u, "pdf_url": full, "via": "list_direct_pdf"}
            else:
                article_candidates.append((yr, txt[:100], full))

        # Follow up to 2 sub-list pages (e.g. xxgk root -> 本科教学质量报告 column)
        for sub_u in sub_list_urls[:2]:
            if sub_u in visited:
                continue
            visited.add(sub_u)
            c2, fu2, h2 = _stream_get_html(sub_u, timeout=6.0)
            if c2 != 200 or not h2:
                continue
            s2 = BeautifulSoup(h2, "html.parser")
            for a in s2.find_all("a", href=True):
                href = a["href"].strip()
                if not href or href.lower().startswith(("javascript:", "mailto:", "#")):
                    continue
                txt = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
                full = urljoin(fu2, href)
                if not _is_quality_report_link(txt, full):
                    continue
                yr = infer_cohort_year(txt, full)
                if yr not in target_years or yr in hits:
                    continue
                if full.lower().endswith(".pdf") or "infofile_download" in full.lower() or "virtual_attach_file.vsb" in full.lower():
                    hits[yr] = {"cohort_year": yr, "title": txt[:100], "page_url": fu2, "pdf_url": full, "via": "sublist_direct_pdf"}
                else:
                    article_candidates.append((yr, txt[:100], full))

    # Pass B: open article pages to extract embedded 6-pattern PDFs (prioritize 2025/2026 first!)
    article_candidates.sort(key=lambda x: (-x[0], x[2]))
    for yr, title, art_u in article_candidates:
        if yr in hits or art_u in visited:
            continue
        visited.add(art_u)
        code, final_u, html = _stream_get_html(art_u, timeout=7.0)
        if code != 200 or not html:
            continue
        pdfs = extract_6pattern_pdfs(html, final_u)
        if pdfs:
            # Prefer a pdf whose label or url mentions quality/year or isn't a tiny form
            best_pdf = pdfs[0][0]
            for pu, plbl in pdfs:
                if any(k in plbl for k in ("质量", "报告", "202", "201", "vsb_pdf", "pdfjs")):
                    best_pdf = pu
                    break
            hits[yr] = {"cohort_year": yr, "title": title, "page_url": final_u, "pdf_url": best_pdf, "via": "article_6pat_pdf"}
        else:
            # Still save article HTML if it has rich text (might contain full metrics directly on HTML!)
            hits[yr] = {"cohort_year": yr, "title": title, "page_url": final_u, "pdf_url": "", "via": "article_html_only"}

    return {"uni_name_cn": uni, "uni_tier": job["uni_tier"], "province": job["province"], "hits": list(hits.values())}


def stage_discover() -> int:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    old_disc = json.loads(DISC_OLD_JSON.read_text(encoding="utf-8")) if DISC_OLD_JSON.exists() else {}

    t1_yrs: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            t1_yrs[r["uni_name_cn"]].add(int(r["cohort_year"]))

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or r.get("level") != "本科":
            continue
        is_elite = r.get("uni_tier") in ELITE_TIERS
        has_any_t1 = bool(t1_yrs[uni])

        # Target years:
        # - For Elite 141 or 0-T1 undergrads: ALL missing Tier-1 years in 2018-2026!
        # - For all other undergrads: missing Tier-1 in {2024, 2025, 2026} (P2 focus!)
        if is_elite or not has_any_t1:
            target_years = sorted(set(range(2018, 2027)) - t1_yrs[uni])
        else:
            target_years = sorted({2024, 2025, 2026} - t1_yrs[uni])
        if not target_years:
            continue

        raw_urls = list(CURATED_ELITE_SEEDS.get(uni, []))
        od = old_disc.get(uni, {})
        for rep in od.get("reports", []):
            if rep.get("url"):
                raw_urls.append(rep["url"])
        # Add standard xxgk / jwc subdomains from root_domain if few seeds
        dom = (r.get("root_domain") or "").strip()
        if dom and "edu.cn" in dom and len(raw_urls) < 3:
            raw_urls.append(f"https://xxgk.{dom}/")
            raw_urls.append(f"https://jwc.{dom}/")
        seed_urls = derive_list_urls(raw_urls)
        if not seed_urls:
            continue

        jobs.append({
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "target_years": target_years,
            "seed_urls": seed_urls,
            "priority": 0 if is_elite else (1 if not has_any_t1 else 2),
        })

    jobs.sort(key=lambda x: (x["priority"], x["uni_name_cn"]))
    print(f"[P2/P3 Discover] Scanning {len(jobs)} undergrad universities (Elite/0-T1 prioritized)...", flush=True)

    results = []
    yr_counts = Counter()
    pdf_counts = Counter()
    elite_hits = 0
    t0 = time.time()
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        futs = [ex.submit(_discover_one_uni, j) for j in jobs]
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            res = fut.result()
            if res["hits"]:
                results.append(res)
                for h in res["hits"]:
                    yr_counts[h["cohort_year"]] += 1
                    if h.get("pdf_url"):
                        pdf_counts[h["cohort_year"]] += 1
                    if res["uni_tier"] in ELITE_TIERS:
                        elite_hits += 1
            if done % 150 == 0 or done == len(jobs):
                print(
                    f"  [{done}/{len(jobs)}] elapsed={time.time()-t0:.1f}s | unis_hit={len(results)} | "
                    f"total_hits={sum(yr_counts.values())} (PDFs={sum(pdf_counts.values())}) | "
                    f"2025={yr_counts[2025]} 2026={yr_counts[2026]} elite={elite_hits}",
                    flush=True,
                )

    DISC_NEW_JSON.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[P2/P3 Discover DONE] Saved {DISC_NEW_JSON}")
    print(f"  By year (all): {dict(sorted(yr_counts.items()))}")
    print(f"  By year (PDF): {dict(sorted(pdf_counts.items()))}")
    return 0


def _fetch_one_report(item: dict[str, Any]) -> dict[str, Any]:
    uni = item["uni_name_cn"]
    yr = int(item["cohort_year"])
    pdf_url = item.get("pdf_url", "")
    page_url = item.get("page_url", "")
    rec = {
        "uni_name_cn": uni,
        "uni_tier": item["uni_tier"],
        "province": item["province"],
        "cohort_year": yr,
        "title": item.get("title", ""),
        "page_url": page_url,
        "pdf_url": pdf_url,
        "via": item.get("via", ""),
        "status": "init",
        "sha256": "",
        "local_pdf": "",
        "text_len": 0,
        "metrics": {},
    }

    if pdf_url:
        try:
            r = requests.get(
                pdf_url,
                timeout=(6.0, 22.0),
                verify=False,
                headers={"User-Agent": UA, "Referer": page_url or pdf_url},
            )
            if r.status_code == 200 and r.content[:4] == b"%PDF" and len(r.content) > 5000:
                sha = hashlib.sha256(r.content).hexdigest()
                safe_u = re.sub(r"[^\w\u4e00-\u9fff]+", "", uni)
                fn = PDF_DIR / f"{safe_u}_{yr}_{sha[:8]}.pdf"
                fn.write_bytes(r.content)
                rec["sha256"] = sha
                rec["local_pdf"] = str(fn.relative_to(ROOT))
                try:
                    txt = subprocess.check_output(["pdftotext", str(fn), "-"], stderr=subprocess.DEVNULL, timeout=20).decode("utf-8", "ignore")
                except Exception:
                    txt = ""
                rec["text_len"] = len(txt)
                if len(txt) >= 500:
                    m1 = extract_undergrad_metrics(txt, cohort_year=yr)
                    m2 = extract_structural_fields(txt, is_undergrad=True)
                    merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
                    rec["metrics"] = merged
                    rec["status"] = "pdf_ok" if merged.get("dest_rate") is not None else "pdf_no_dest"
                else:
                    rec["status"] = "pdf_scanned"
                return rec
            else:
                rec["status"] = f"pdf_http_{r.status_code}"
                return rec
        except Exception as e:
            rec["status"] = f"pdf_err_{type(e).__name__}"
            return rec

    # HTML-only fallback
    if page_url:
        code, fu, html = _stream_get_html(page_url, timeout=8.0)
        if code == 200 and html:
            txt = BeautifulSoup(html, "html.parser").get_text("\n", strip=True)
            rec["text_len"] = len(txt)
            if len(txt) >= 500:
                m1 = extract_undergrad_metrics(txt, cohort_year=yr)
                m2 = extract_structural_fields(txt, is_undergrad=True)
                merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
                rec["metrics"] = merged
                rec["status"] = "html_ok" if merged.get("dest_rate") is not None else "html_no_dest"
                return rec
        rec["status"] = f"html_fail_{code}"
    return rec


def stage_fetch() -> int:
    PDF_DIR.mkdir(parents=True, exist_ok=True)
    disc = json.loads(DISC_NEW_JSON.read_text(encoding="utf-8"))

    # Load already fetched keys for resumability
    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))

    items = []
    for u in disc:
        for h in u["hits"]:
            k = (u["uni_name_cn"], int(h["cohort_year"]))
            if k not in done_keys:
                items.append({
                    "uni_name_cn": u["uni_name_cn"],
                    "uni_tier": u["uni_tier"],
                    "province": u["province"],
                    **h,
                })

    print(f"[P2/P3 Fetch] Fetching {len(items)} newly discovered undergrad reports...", flush=True)
    status_cnt = Counter()
    t0 = time.time()
    with open(FETCHED_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
            for i, rec in enumerate(ex.map(_fetch_one_report, items), 1):
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fout.flush()
                status_cnt[rec["status"]] += 1
                if i % 60 == 0 or i == len(items):
                    print(f"  [{i}/{len(items)}] elapsed={time.time()-t0:.1f}s | {dict(status_cnt)}", flush=True)

    print(f"[P2/P3 Fetch DONE] {dict(status_cnt)}")
    return 0


def stage_mineru_submit() -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        print("ERROR: MINERU_API_KEY not set!", file=sys.stderr)
        return 1

    rows = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]
    already_submitted = set()
    batches = json.loads(MINERU_BATCHES_JSON.read_text(encoding="utf-8")) if MINERU_BATCHES_JSON.exists() else []
    for b in batches:
        for it in b.get("items", []):
            already_submitted.add(it["data_id"])

    # Queue scanned, no-dest, or timed-out direct PDF URLs (never viewer.html / .htm)
    queue = []
    for r in rows:
        pu = (r.get("pdf_url") or "").strip()
        if not pu or not pu.startswith("http"):
            continue
        low = pu.lower()
        if "viewer.html" in low or low.endswith((".htm", ".html", ".shtml", ".jsp", ".asp")):
            continue
        if r["status"] in ("pdf_scanned", "pdf_no_dest") or r["status"].startswith("pdf_err_"):
            did = f"f_{hashlib.md5((r['uni_name_cn'] + '_' + str(r['cohort_year'])).encode()).hexdigest()[:12]}"
            if did not in already_submitted:
                queue.append({
                    "data_id": did,
                    "url": pu,
                    "uni_name_cn": r["uni_name_cn"],
                    "uni_tier": r["uni_tier"],
                    "province": r["province"],
                    "cohort_year": int(r["cohort_year"]),
                })

    print(f"[P2/P3 MinerU Submit] Queue size={len(queue)} (batch<=40, 65s pacing)...", flush=True)
    hdrs = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    for idx in range(0, len(queue), 40):
        chunk = queue[idx : idx + 40]
        payload = {
            "model_version": "vlm",
            "files": [{"url": it["url"], "data_id": it["data_id"], "is_ocr": True} for it in chunk],
        }
        r = requests.post(f"{MINERU_API_BASE}/extract/task/batch", json=payload, headers=hdrs, timeout=30)
        js = r.json()
        bid = (js.get("data") or {}).get("batch_id")
        if bid:
            batches.append({"batch_id": bid, "submitted_at": time.time(), "closed": False, "items": chunk})
            MINERU_BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
            print(f"  Submitted batch {bid} ({len(chunk)} items)", flush=True)
        else:
            print(f"  WARN submit failed: {js}", flush=True)
        if idx + 40 < len(queue):
            time.sleep(65)
    return 0


def stage_mineru_harvest(wait_seconds: int = 30) -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key or not MINERU_BATCHES_JSON.exists():
        print("[P2/P3 MinerU Harvest] No pending batches or API key.")
        return 0

    batches = json.loads(MINERU_BATCHES_JSON.read_text(encoding="utf-8"))
    done_ids = set()
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_ids.add(json.loads(ln)["data_id"])

    hdrs = {"Authorization": f"Bearer {api_key}"}
    import io, zipfile

    open_batches = [b for b in batches if not b.get("closed")]
    if not open_batches:
        print("[P2/P3 MinerU Harvest] All batches already closed.")
        return 0

    if wait_seconds > 0:
        time.sleep(wait_seconds)

    with open(MINERU_RESULTS_JSONL, "a", encoding="utf-8") as fout:
        for b in open_batches:
            bid = b["batch_id"]
            item_map = {it["data_id"]: it for it in b["items"]}
            r = requests.get(f"{MINERU_API_BASE}/extract-results/batch/{bid}", headers=hdrs, timeout=30)
            js = r.json()
            extract_list = (js.get("data") or {}).get("extract_result") or []
            st_cnt = Counter(x.get("state") for x in extract_list)
            new_done = [x for x in extract_list if x.get("state") == "done" and x.get("data_id") not in done_ids]
            print(f"  [MinerU F] batch {bid}: {dict(st_cnt)} | new_ready={len(new_done)}", flush=True)

            for x in new_done:
                did = x["data_id"]
                meta = item_map.get(did, {})
                zurl = x.get("full_zip_url", "")
                md_text = ""
                if zurl:
                    try:
                        zr = requests.get(zurl, timeout=45)
                        if zr.status_code == 200:
                            with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                                for name in zf.namelist():
                                    if name.endswith(".md"):
                                        md_text += zf.read(name).decode("utf-8", "ignore") + "\n"
                    except Exception:
                        pass
                yr = int(meta.get("cohort_year", 2025))
                m1 = extract_undergrad_metrics(md_text, cohort_year=yr) if len(md_text) > 200 else {}
                m2 = extract_structural_fields(md_text, is_undergrad=True) if len(md_text) > 200 else {}
                merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
                out = {
                    "data_id": did,
                    "uni_name_cn": meta.get("uni_name_cn", ""),
                    "uni_tier": meta.get("uni_tier", ""),
                    "province": meta.get("province", ""),
                    "cohort_year": yr,
                    "pdf_url": meta.get("url", ""),
                    "text_len": len(md_text),
                    "metrics": merged,
                }
                fout.write(json.dumps(out, ensure_ascii=False) + "\n")
                fout.flush()
                done_ids.add(did)

            # Close if zero pending/running/waiting-file/converting
            active_states = sum(st_cnt.get(s, 0) for s in ("pending", "running", "waiting-file", "converting"))
            if extract_list and active_states == 0:
                b["closed"] = True
                print(f"  [MinerU F] CLOSED {bid}", flush=True)

    MINERU_BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


def stage_merge() -> int:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    # Combine local fetched + MinerU harvested
    fetched_rows = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()] if FETCHED_JSONL.exists() else []
    mineru_by_key = {}
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                mineru_by_key[(o["uni_name_cn"], int(o["cohort_year"]))] = o

    # Merge records
    cand_map: dict[tuple[str, int], dict[str, Any]] = {}
    for r in fetched_rows:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        m = dict(r.get("metrics") or {})
        mode = "pdf_pdftotext" if r["status"].startswith("pdf") else "html_official"
        mr = mineru_by_key.get(k)
        if mr and mr.get("metrics"):
            for mk, mv in mr["metrics"].items():
                if mv is not None and m.get(mk) is None:
                    m[mk] = mv
            if mr["metrics"].get("dest_rate") is not None:
                m["dest_rate"] = mr["metrics"]["dest_rate"]
            mode = "mineru_vlm"
        # Require at least dest_rate OR total_graduates OR further_study_rate
        if m.get("dest_rate") is None and m.get("total_graduates") is None and m.get("further_study_rate") is None:
            continue
        cand_map[k] = {
            "uni_name_cn": k[0],
            "uni_tier": reg_map.get(k[0], {}).get("uni_tier", r.get("uni_tier", "")),
            "province": reg_map.get(k[0], {}).get("province", r.get("province", "")),
            "cohort_year": k[1],
            "metrics": m,
            "source_url": r.get("pdf_url") or r.get("page_url") or "",
            "sha256": r.get("sha256") or "",
            "local_archive": r.get("local_pdf") or "",
            "extraction_method": f"undergrad_quality_campaign_f_{mode}",
        }

    # Include any MinerU-only rows not in fetched_rows (if any)
    for k, mr in mineru_by_key.items():
        if k not in cand_map and mr.get("metrics"):
            m = mr["metrics"]
            if m.get("dest_rate") is not None or m.get("total_graduates") is not None:
                cand_map[k] = {
                    "uni_name_cn": k[0],
                    "uni_tier": reg_map.get(k[0], {}).get("uni_tier", mr.get("uni_tier", "")),
                    "province": reg_map.get(k[0], {}).get("province", mr.get("province", "")),
                    "cohort_year": k[1],
                    "metrics": m,
                    "source_url": mr.get("pdf_url", ""),
                    "sha256": "",
                    "local_archive": "",
                    "extraction_method": "undergrad_quality_campaign_f_mineru_vlm",
                }

    RATE_COLS = (
        "dest_rate", "further_study_rate", "ba_further_study_rate", "direct_emp_rate",
        "flexible_emp_rate", "soe_emp_rate", "public_sector_rate", "home_prov_emp_rate",
        "it_tech_ind_rate", "major_match_rate", "employer_satisfaction",
        "domestic_grad_rate", "abroad_rate", "grad_rate", "degree_rate",
    )

    added = 0
    upgraded = 0
    enriched = 0
    by_yr_new = Counter()

    for k, c in cand_map.items():
        m = c["metrics"]
        # Normalize rates strictly to [0, 1]
        clean_m = {}
        for mk, mv in m.items():
            if mv is None:
                continue
            if mk in RATE_COLS:
                fv = float(mv)
                if 1.0 < fv <= 100.0:
                    fv /= 100.0
                if 0.0 <= fv <= 1.0:
                    clean_m[mk] = round(fv, 4)
            else:
                clean_m[mk] = mv
        # Ensure further_study_rate mirrors ba_further_study_rate if missing
        if clean_m.get("further_study_rate") is None and clean_m.get("ba_further_study_rate") is not None:
            clean_m["further_study_rate"] = clean_m["ba_further_study_rate"]
        if clean_m.get("ba_further_study_rate") is None and clean_m.get("further_study_rate") is not None:
            clean_m["ba_further_study_rate"] = clean_m["further_study_rate"]

        if clean_m.get("dest_rate") is None and clean_m.get("total_graduates") is None:
            continue

        cur = by_key.get(k)
        if cur is None:
            row = {
                "uni_name_cn": c["uni_name_cn"],
                "uni_tier": c["uni_tier"],
                "province": c["province"],
                "cohort_year": c["cohort_year"],
                "source_url": c["source_url"],
                "sha256": c["sha256"] or None,
                "local_archive": c["local_archive"] or None,
                "extraction_method": c["extraction_method"],
                **clean_m,
            }
            by_key[k] = row
            added += 1
            by_yr_new[c["cohort_year"]] += 1
        elif not is_t1(cur.get("extraction_method", "")):
            # Upgrade Tier-2 -> Tier-1!
            cur["source_url"] = c["source_url"] or cur.get("source_url")
            if c["sha256"]:
                cur["sha256"] = c["sha256"]
            if c["local_archive"]:
                cur["local_archive"] = c["local_archive"]
            cur["extraction_method"] = c["extraction_method"]
            for mk, mv in clean_m.items():
                if mv is not None:
                    cur[mk] = mv
            upgraded += 1
            by_yr_new[c["cohort_year"]] += 1
        else:
            changed = False
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    changed = True
            if changed:
                enriched += 1

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    # Invariant check
    for r in out_rows:
        for col in RATE_COLS:
            v = r.get(col)
            if v is not None:
                fv = float(v)
                assert 0.0 <= fv <= 1.0, f"Rate out of bounds: {r['uni_name_cn']} {r['cohort_year']} {col}={v}"

    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    print(f"[P2/P3 Merge DONE] +{added} new Tier-1 rows | {upgraded} Tier2->Tier1 upgrades | {enriched} enriched | Panel={len(out_rows)}")
    print(f"  New/Upgraded by cohort_year: {dict(sorted(by_yr_new.items()))}")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["discover", "fetch", "mineru-submit", "mineru-harvest", "merge"])
    ap.add_argument("--wait-seconds", type=int, default=30)
    args = ap.parse_args()
    if args.stage == "discover":
        return stage_discover()
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "mineru-submit":
        return stage_mineru_submit()
    if args.stage == "mineru-harvest":
        return stage_mineru_harvest(args.wait_seconds)
    if args.stage == "merge":
        return stage_merge()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
