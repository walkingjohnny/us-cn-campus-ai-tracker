#!/usr/bin/env python3
"""
campaign_v1_elite_and_zerot1_breakthrough.py
============================================
Campaign V (Round 2 of 3-Round Sweep):
  1. `--stage elite5`:
     Directly harvests ALL 5 newly cracked Zero-T1 Elite-141 official portals
     (`上海体育大学 xwgk.sus.edu.cn`, `重庆大学 gongkai.cqu.edu.cn`,
      `四川大学 xxgk.scu.edu.cn`, `西藏大学 jwc.xzu.edu.cn`,
      `哈尔滨工业大学 http://xxgk.hit.edu.cn`) + verified Google 2024-2025 hits,
     with an upgraded parser that extracts:
       - `showVsbpdfIframe("...pdf")` / `PDFObject.embed("...pdf")` JS-embedded PDFs
       - `system/_content/download.jsp?urltype=news.DownloadAttachUrl...` binary attachments
       - `infoFile_download?id=...` non-.pdf binary downloads
       - `<iframe/embed/object>` PDF viewers & plain `http://` fallback
  2. `--stage probe_v2`:
     Probes 52 genuinely untapped subdomain prefixes across all 2,076 non-wildcard
     MOE domains (excluding all hosts already discovered in L-1, M-1, R-1).
  3. `--stage discover_v2` / `--stage fetch_v2` / `--stage merge_v2`:
     Runs 4-in-1 crawl on newly discovered live hosts PLUS upgraded JS-PDF /
     download.jsp / http:// rescue on all Zero-T1 UG & Elite-141 schools,
     merges verified Tier-1 records into Master Panel & Vocational 2024-2025 table.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import pathlib
import re
import socket
import subprocess
import sys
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

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l2_deep_homepage_click_crawl import _discover_deep_one, fetch_l2_one
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_o1_builtin_cms_search_blitz import _search_cms_one
from campaign_q2_sudyplus_json_search import _search_sudy_one
from campaign_r1_untapped_subdomains_and_91job import _load_all_domains
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
WILDCARD_JSON = ROOT / "data" / "campaign_i" / "i1" / "i1_wildcard_domains.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_v" / "v1"
LIVE_HOSTS_JSON = OUT_DIR / "v1_new_live_subdomains.json"
DISC_JSONL = OUT_DIR / "v1_discovered.jsonl"
FETCH_JSONL = OUT_DIR / "v1_fetched.jsonl"

UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# 52 genuinely untapped subdomain prefixes (batch 2 — disjoint from R-1)
NEW_SUBS_V2 = (
    "xxgk2", "xxgkw", "gk", "open", "info", "zfxxgk", "xxgkb", "gkml",
    "bks", "bkjx", "jxyj", "jxzx", "zlglzx", "zljc", "jxpg", "jwc1", "jwc2",
    "jw", "jwzx", "jyk", "ddzx", "ddw", "zlbz", "jxzljk", "jxzl",
    "xuegong", "xsgzc", "xgc", "xs", "jiuyezx", "job1", "jobs", "work",
    "jyzd", "jyzdzx", "jyfw", "jyb", "jyc", "zjc", "zjb",
    "yjs", "yjsy", "yjsc", "grs", "gs", "grad",
    "xcb", "bgs", "dzb", "yb", "xb", "bangongshi",
)

# High-value curated seeds for 5 newly cracked Zero-T1 Elite-141 + verified 2024-2025 Google hits
ELITE5_AND_CURATED_SEEDS: list[tuple[str, str, list[str]]] = [
    (
        "上海体育大学",
        "UG",
        [
            "https://xwgk.sus.edu.cn/xxgkml1/xxgkml1/xssw/xsjyfw/bysjyzlndbg.htm",
            "https://xwgk.sus.edu.cn/xxgkml1/xxgkml1/jxgl/bkjxzlbg.htm",
            "https://xwgk.sus.edu.cn/info/1250/14825.htm",
            "https://xwgk.sus.edu.cn/system/_content/download.jsp?urltype=news.DownloadAttachUrl&owner=1881326723&wbfileid=AAC04408A9494B3762DF4AE0F67C6FFF",
        ],
    ),
    (
        "重庆大学",
        "UG",
        [
            "https://gongkai.cqu.edu.cn/xxgkqd/jxzlxx/gxbysjyzlndbg.htm",
            "https://gongkai.cqu.edu.cn/xxgkqd/jxzlxx/bkjxzlbg.htm",
            "https://gongkai.cqu.edu.cn/info/1237/4430.htm",
            "https://gongkai.cqu.edu.cn/info/1239/4784.htm",
        ],
    ),
    (
        "四川大学",
        "UG",
        [
            "https://xxgk.scu.edu.cn/index/xsgl/xsjy/gxbysjyzlndbg.htm",
            "https://xxgk.scu.edu.cn/index/xsgl/xsjy.htm",
            "https://xxgk.scu.edu.cn/index/xsgl/jxzlxx.htm",
            "https://xxgk.scu.edu.cn/info/1115/6503.htm",
            "https://xxgk.scu.edu.cn/info/1115/5375.htm",
        ],
    ),
    (
        "西藏大学",
        "UG",
        [
            "https://jwc.xzu.edu.cn/info/1008/2091.htm",
            "https://jwc.xzu.edu.cn/info/1008/1427.htm",
            "https://jwc.xzu.edu.cn/info/1008/1426.htm",
            "https://jwc.xzu.edu.cn/",
            "https://www.xzu.edu.cn/",
        ],
    ),
    (
        "哈尔滨工业大学",
        "UG",
        [
            "http://xxgk.hit.edu.cn/",
            "https://xxgk.hit.edu.cn/",
            "http://jwc.hit.edu.cn/",
            "https://jwc.hit.edu.cn/",
        ],
    ),
    (
        "昆明理工大学",
        "UG",
        [
            "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf",
        ],
    ),
    (
        "安徽信息工程学院",
        "UG",
        [
            "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0",
        ],
    ),
    (
        "重庆城市管理职业学院",
        "VOC",
        [
            "https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf",
        ],
    ),
    (
        "四川建筑职业技术学院",
        "VOC",
        [
            "https://www.scac.edu.cn/zlbg-year2025.pdf",
        ],
    ),
]


def _http_get(sess: requests.Session, url: str, timeout=(8, 18), max_bytes=45 * 1024 * 1024) -> tuple[int, bytes, str, str]:
    urls = [url]
    if url.startswith("https://"):
        urls.append("http://" + url[len("https://") :])
    elif url.startswith("http://"):
        urls.append("https://" + url[len("http://") :])
    for u in urls:
        t0 = time.time()
        try:
            r = sess.get(u, timeout=timeout, verify=False, stream=True, allow_redirects=True)
            if r.status_code != 200:
                r.close()
                continue
            chunks = []
            tot = 0
            for ch in r.iter_content(65536):
                if ch:
                    chunks.append(ch)
                    tot += len(ch)
                if tot > max_bytes or time.time() - t0 > 30:
                    break
            r.close()
            return 200, b"".join(chunks), r.headers.get("Content-Type", ""), r.url
        except Exception:
            continue
    return 0, b"", "", url


def _extract_embedded_attachments(html: str, base_url: str) -> list[tuple[str, str]]:
    """Extract PDF/DOCX/download.jsp links from HTML tags AND JS `showVsbpdfIframe` / `PDFObject.embed`."""
    found: list[tuple[str, str]] = []
    seen: set[str] = set()

    def _add(raw_u: str, label: str = ""):
        u = raw_u.strip().replace("&amp;", "&")
        if not u or u.startswith(("javascript:", "mailto:", "#")):
            return
        full = urllib.parse.urljoin(base_url, u)
        if full not in seen:
            seen.add(full)
            found.append((full, label))

    # 1. JS-embedded PDFs (VSB showVsbpdfIframe, PDFObject.embed, pdf.js file=)
    for pat in (
        r'showVsbpdfIframe\s*\(\s*["\']([^"\']+)["\']',
        r'PDFObject\.embed\s*\(\s*["\']([^"\']+)["\']',
        r'["\']([^"\']*?(?:__local|_upload|upload|files|download)[^"\']*?\.pdf(?:\?[^"\']*)?)["\']',
        r'file=([^"\'&\s]+\.pdf)',
        r'["\']([^"\']*?system/_content/download\.jsp\?[^"\']+)["\']',
    ):
        for m in re.finditer(pat, html, re.I):
            _add(urllib.parse.unquote(m.group(1)), "js_pdf")

    # 2. Standard HTML <a>, <iframe>, <embed>, <object>
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup.find_all(["a", "iframe", "embed", "object"]):
        href = tag.get("href") or tag.get("src") or tag.get("data") or ""
        txt = tag.get_text(" ", strip=True)
        low = href.lower()
        if any(k in low for k in (".pdf", ".docx", ".doc", "download.jsp", "downloadattachurl", "infofile_download", "downloadfile", "getfile", "__local/", "_upload/")):
            _add(href, txt)
        elif tag.name == "a" and any(k in txt for k in ("就业质量", "本科教学质量", "质量年度报告", "质量报告", "毕业生的规模", "就业率")):
            _add(href, txt)
    return found


def _infer_year(text: str, url: str = "") -> int | None:
    # Academic year "2023-2024学年" -> cohort 2024
    m = re.search(r"(201[7-9]|202[0-5])\s*[-—–~至]\s*(201[8-9]|202[0-6])\s*学年", text)
    if m:
        return int(m.group(2))
    m2 = re.search(r"(201[8-9]|202[0-6])\s*(?:届|年度|年)(?:本科|毕业生|高等职业|职业教育|教学|就业)", text)
    if m2:
        return int(m2.group(1))
    m3 = re.search(r"(201[8-9]|202[0-6])\s*(?:届|年度|年)", text)
    if m3:
        return int(m3.group(1))
    m4 = re.search(r"(201[8-9]|202[0-6])", url)
    if m4:
        return int(m4.group(1))
    return None


def _process_binary_or_html(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    url: str,
    raw: bytes,
    hint_title: str,
    yr_hint: int | None,
) -> dict[str, Any] | None:
    is_ug = grp == "UG"
    sha = hashlib.sha256(raw).hexdigest()

    if raw.startswith(b"%PDF"):
        out_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        tmp_path = out_dir / f"{uni}_{yr_hint or 0}_{sha[:8]}.pdf"
        tmp_path.write_bytes(raw)
        try:
            txt = subprocess.check_output(["pdftotext", str(tmp_path), "-"], stderr=subprocess.DEVNULL, timeout=20).decode("utf-8", "ignore")
        except Exception:
            txt = ""
        yr = _infer_year(hint_title + "\n" + txt[:2000], url) or yr_hint
        if not yr or yr < 2018 or yr > 2026:
            tmp_path.unlink(missing_ok=True)
            return None
        final_path = out_dir / f"{uni}_{yr}_{sha[:8]}.pdf"
        if final_path != tmp_path:
            tmp_path.rename(final_path)
        if len(txt.strip()) < 800:
            return {
                "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
                "cohort_year": yr, "source_url": url, "sha256": sha,
                "local_archive": str(final_path.relative_to(ROOT)), "raw_format": "pdf",
                "raw_bytes": len(raw), "status": "pdf_scanned", "metrics": {},
            }
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        st = "pdf_ok" if metrics.get("dest_rate") is not None else "pdf_no_dest"
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(final_path.relative_to(ROOT)), "raw_format": "pdf",
            "raw_bytes": len(raw), "status": st, "metrics": metrics,
            "audit_snippet": (snip or hint_title)[:120],
        }

    if raw.startswith(b"PK\x03\x04"):
        # DOCX attachment
        import io, zipfile
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                if "word/document.xml" not in zf.namelist():
                    return None
                xml_txt = zf.read("word/document.xml").decode("utf-8", "ignore")
                txt = re.sub(r"<[^>]+>", " ", xml_txt)
        except Exception:
            return None
        yr = _infer_year(hint_title + "\n" + txt[:2000], url) or yr_hint
        if not yr or yr < 2018 or yr > 2026:
            return None
        out_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.docx"
        fp.write_bytes(raw)
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        st = "docx_ok" if metrics.get("dest_rate") is not None else "docx_no_dest"
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "docx",
            "raw_bytes": len(raw), "status": st, "metrics": metrics,
            "audit_snippet": (snip or hint_title)[:120],
        }

    return None


def stage_elite5() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    results: list[dict[str, Any]] = []
    seen_urls: set[str] = set()

    for uni, grp, seeds in ELITE5_AND_CURATED_SEEDS:
        r = reg_map.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")
        print(f"[V-1 ELITE5] Crawling {uni} ({len(seeds)} seeds)...", flush=True)
        queue: list[tuple[str, str, int]] = [(u, "", 0) for u in seeds]
        uni_hits = 0

        while queue and len(seen_urls) < 600:
            url, label, depth = queue.pop(0)
            if url in seen_urls or depth > 2:
                continue
            seen_urls.add(url)
            code, raw, ctype, final_u = _http_get(sess, url)
            if code != 200 or len(raw) < 400:
                continue

            if raw.startswith(b"%PDF") or raw.startswith(b"PK\x03\x04"):
                yr_h = _infer_year(label, final_u)
                rec = _process_binary_or_html(uni, grp, tier, prov, final_u, raw, label, yr_h)
                if rec:
                    results.append(rec)
                    uni_hits += 1
                    print(
                        f"  [HIT] {uni} {rec['cohort_year']} | {rec['status']} | dest={rec['metrics'].get('dest_rate')} | {final_u[:90]}",
                        flush=True,
                    )
                continue

            # HTML page: check direct metrics AND extract embedded attachments / sub-pages
            try:
                html = raw.decode("utf-8")
            except Exception:
                html = raw.decode("gb18030", "ignore")
            title_m = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
            page_title = re.sub(r"\s+", " ", title_m.group(1)).strip() if title_m else label

            # Extract attachments & relevant article links
            atts = _extract_embedded_attachments(html, final_u)
            for att_u, att_lbl in atts:
                if att_u in seen_urls:
                    continue
                low = att_u.lower()
                is_bin = any(k in low for k in (".pdf", ".docx", "download.jsp", "downloadattachurl", "infofile_download", "__local/", "_upload/"))
                if is_bin:
                    queue.insert(0, (att_u, (att_lbl or page_title), depth + 1))
                elif depth < 2 and any(k in (att_lbl + att_u) for k in ("就业质量", "本科教学质量", "质量年度报告", "质量报告", "毕业生的规模", "就业率", "bkjxzlbg", "jyzl")):
                    queue.append((att_u, att_lbl, depth + 1))

            # Also check if HTML page itself directly publishes employment stats (e.g. SCU 2019/2021 summary pages!)
            soup = BeautifulSoup(html, "html.parser")
            for tag in soup(["script", "style", "nav", "header", "footer"]):
                tag.decompose()
            body_txt = soup.get_text("\n", strip=True)
            yr_html = _infer_year(page_title + "\n" + body_txt[:1000], final_u)
            if yr_html and 2018 <= yr_html <= 2026 and any(k in page_title for k in ("就业质量", "就业率", "毕业生的规模", "本科教学质量")):
                metrics, snip = parse_text_upgraded(body_txt, yr_html, grp == "UG")
                if metrics.get("dest_rate") is not None:
                    sha = hashlib.sha256(raw).hexdigest()
                    fp = (UG_HTML_DIR if grp == "UG" else VOC_HTML_DIR) / f"{uni}_{yr_html}_{sha[:8]}.html"
                    fp.write_bytes(raw)
                    rec = {
                        "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
                        "cohort_year": yr_html, "source_url": final_u, "sha256": sha,
                        "local_archive": str(fp.relative_to(ROOT)), "raw_format": "html",
                        "raw_bytes": len(raw), "status": "html_ok", "metrics": metrics,
                        "audit_snippet": (snip or page_title)[:120],
                    }
                    results.append(rec)
                    uni_hits += 1
                    print(
                        f"  [HTML HIT] {uni} {yr_html} | dest={metrics.get('dest_rate')} | {final_u[:90]}",
                        flush=True,
                    )
        print(f"  -> {uni} done: {uni_hits} binary/HTML hits", flush=True)

    with FETCH_JSONL.open("a", encoding="utf-8") as fout:
        for rec in results:
            fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"[V-1 ELITE5 DONE] total_records_logged={len(results)}", flush=True)
    return 0


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, 80, type=socket.SOCK_STREAM)
        return True
    except Exception:
        return False


def stage_probe_v2() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    dom_by_uni = _load_all_domains()
    # Also inject Tibet Univ new domain `xzu.edu.cn`
    dom_by_uni["西藏大学"] = "xzu.edu.cn"

    wildcards = set(json.loads(WILDCARD_JSON.read_text(encoding="utf-8"))) if WILDCARD_JSON.exists() else set()
    known_hosts: set[str] = set()
    for jf in (
        ROOT / "data/campaign_l/l1/l1_live_subdomains.json",
        ROOT / "data/campaign_m/m1/m1_bonus_subdomains.json",
        ROOT / "data/campaign_r/r1/r1_new_live_subdomains.json",
    ):
        if jf.exists():
            try:
                d = json.loads(jf.read_text(encoding="utf-8"))
                for v in d.values():
                    if isinstance(v, list):
                        known_hosts.update(v)
            except Exception:
                pass

    unique_doms = sorted(set(dom_by_uni.values()) - wildcards)
    print(f"[V-2 PROBE] Checking wildcard DNS on {len(unique_doms)} unique domains...", flush=True)
    t0 = time.time()

    def _is_wc(d: str) -> tuple[str, bool]:
        return d, _dns_ok(f"zz-nonexist-98712.{d}")

    non_wc: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=96) as ex:
        for d, wc in ex.map(_is_wc, unique_doms):
            if not wc:
                non_wc.append(d)
    print(f"  Non-wildcard domains: {len(non_wc)}/{len(unique_doms)} in {time.time()-t0:.1f}s", flush=True)

    cand_hosts = [
        (d, f"{sub}.{d}")
        for d in non_wc
        for sub in NEW_SUBS_V2
        if f"{sub}.{d}" not in known_hosts
    ]
    print(f"[V-2 PROBE] Probing {len(cand_hosts)} brand-new candidate subdomains (128 threads)...", flush=True)
    t1 = time.time()
    live_by_dom: dict[str, list[str]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=128) as ex:
        for (d, h), ok in zip(cand_hosts, ex.map(lambda x: _dns_ok(x[1]), cand_hosts)):
            if ok:
                live_by_dom.setdefault(d, []).append(h)
    total_live = sum(len(v) for v in live_by_dom.values())
    LIVE_HOSTS_JSON.write_text(json.dumps(live_by_dom, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[V-2 PROBE DONE in {time.time()-t1:.1f}s] Discovered {total_live} brand-new live subdomains across {len(live_by_dom)} domains",
        flush=True,
    )
    return 0


def _discover_one_uni(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    missing = set(job["missing_years"])
    hosts = job["hosts"][:6]
    root_dom = job["root_domain"]

    hits_by_yr: dict[int, tuple[int, str, str]] = {}

    def _add(yr: int, url: str, score: int, via: str):
        if yr not in missing:
            return
        prev = hits_by_yr.get(yr)
        if prev is None or score > prev[0]:
            hits_by_yr[yr] = (score, url, via)

    seed_tuples = []
    for i, h in enumerate(hosts):
        seed_tuples.append((0 if i < 3 else 1, f"https://{h}/", f"v2_https:{h.split('.')[0]}"))
        seed_tuples.append((1, f"http://{h}/", f"v2_http:{h.split('.')[0]}"))

    try:
        res_l2 = _discover_deep_one(
            {
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": job["uni_tier"],
                "province": job["province"],
                "root_domain": root_dom,
                "target_years": sorted(missing),
                "seed_urls": seed_tuples,
                "reason": "v2_new_subs",
            }
        )
        for h in res_l2.get("hits", []):
            _add(int(h["cohort_year"]), h["url"], int(h.get("score", 5)), "v2_4hop")
    except Exception:
        pass

    rem = missing - set(hits_by_yr.keys())
    if rem:
        portals = [f"https://{h}/" for h in hosts[:4]]
        try:
            r_cms = _search_cms_one(
                {
                    "group": grp,
                    "uni_name_cn": uni,
                    "uni_tier": job["uni_tier"],
                    "province": job["province"],
                    "target_years": sorted(rem),
                    "portal_urls": portals,
                    "allowed_domains": [root_dom],
                }
            )
            for hit in r_cms.get("hits", []):
                _add(int(hit["cohort_year"]), hit["url"], int(hit.get("score", 6)) + 2, "v2_o1_cms")
        except Exception:
            pass
        rem = missing - set(hits_by_yr.keys())
        if rem:
            try:
                r_sudy = _search_sudy_one(
                    {
                        "group": grp,
                        "uni_name_cn": uni,
                        "uni_tier": job["uni_tier"],
                        "province": job["province"],
                        "target_years": sorted(rem),
                        "portal_urls": portals,
                        "allowed_domains": [root_dom],
                    }
                )
                for hit in r_sudy.get("hits", []):
                    _add(int(hit["cohort_year"]), hit["url"], int(hit.get("score", 6)) + 2, "v2_sudy")
            except Exception:
                pass

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "root_domain": root_dom,
        "hosts_crawled": hosts,
        "hits": [{"cohort_year": yr, "url": u, "score": sc, "via": via} for yr, (sc, u, via) in sorted(hits_by_yr.items())],
    }


def stage_discover_v2(limit: int = 0) -> int:
    if not LIVE_HOSTS_JSON.exists():
        return 1
    live_by_dom = json.loads(LIVE_HOSTS_JSON.read_text(encoding="utf-8"))
    dom_by_uni = _load_all_domains()
    dom_by_uni["西藏大学"] = "xzu.edu.cn"
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    t1_unis = {u for u, _ in t1_dest}

    done_unis: set[str] = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_unis.add(json.loads(ln)["uni_name_cn"])
                except Exception:
                    pass

    prio = {
        "xxgkw": 0, "xxgk2": 1, "zfxxgk": 2, "gkml": 3, "gk": 4,
        "bks": 5, "bkjx": 6, "zljc": 7, "jxpg": 8, "zlbz": 9, "jxzljk": 10, "jxzl": 11,
        "jyzd": 12, "jyzdzx": 13, "jiuyezx": 14, "jyfw": 15, "jobs": 16,
        "xuegong": 17, "xsgzc": 18, "xgc": 19, "jw": 20, "jwc1": 21,
    }
    jobs = []
    for uni, dom in dom_by_uni.items():
        if uni in done_unis:
            continue
        hosts = live_by_dom.get(dom) or []
        if not hosts:
            continue
        r = reg_map.get(uni, {})
        grp = "UG" if r.get("level") == "本科" else "VOC"
        target_yrs = list(range(2018, 2027)) if grp == "UG" else [2024, 2025, 2026, 2018, 2019, 2020, 2021, 2022, 2023]
        missing = [y for y in target_yrs if (uni, y) not in t1_dest]
        if not missing:
            continue
        hosts_sorted = sorted(hosts, key=lambda h: prio.get(h.split(".")[0], 50))
        jobs.append(
            {
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": r.get("uni_tier", ""),
                "province": r.get("province", ""),
                "root_domain": dom,
                "missing_years": missing,
                "hosts": hosts_sorted,
                "is_zero_t1": uni not in t1_unis,
            }
        )

    jobs.sort(key=lambda j: (0 if j["is_zero_t1"] else 1, 0 if j["group"] == "UG" else 1, -len(j["missing_years"])))
    if limit > 0:
        jobs = jobs[:limit]
    print(f"[V-2 DISCOVER] Crawling {len(jobs)} universities with brand-new live subdomains (36 threads)...", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    unis_hit = total_hits = done = 0
    by_gy = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            for res in ex.map(_discover_one_uni, jobs):
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_gy[(res["group"], int(h["cohort_year"]))] += 1
                if done % 60 == 0 or done == len(jobs):
                    print(
                        f"  [V-2 DISCOVER {done}/{len(jobs)} in {time.time()-t0:.1f}s] unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_gy.most_common(10))}",
                        flush=True,
                    )
    return 0


def stage_fetch_v2() -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    if not DISC_JSONL.exists():
        return 0
    import campaign_l2_deep_homepage_click_crawl as l2mod
    l2mod.UG_PDF_DIR = UG_PDF_DIR
    l2mod.VOC_PDF_DIR = VOC_PDF_DIR
    l2mod.UG_HTML_DIR = UG_HTML_DIR
    l2mod.VOC_HTML_DIR = VOC_HTML_DIR

    done_urls: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_urls.add(json.loads(ln).get("source_url", ""))
                except Exception:
                    pass

    jobs = []
    seen: set[tuple[str, int]] = set()
    for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        rec = json.loads(ln)
        for h in rec.get("hits", []):
            key = (rec["uni_name_cn"], int(h["cohort_year"]))
            if key in seen or h["url"] in done_urls:
                continue
            seen.add(key)
            jobs.append(
                {
                    "group": rec["group"],
                    "uni_name_cn": rec["uni_name_cn"],
                    "uni_tier": rec["uni_tier"],
                    "province": rec["province"],
                    "cohort_year": int(h["cohort_year"]),
                    "url": h["url"],
                    "via": h.get("via", "v2"),
                }
            )

    print(f"[V-2 FETCH] Fetching {len(jobs)} discovered links (10 threads)...", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    counts = Counter()
    done = 0
    with FETCH_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    res = fut.result(timeout=90)
                except Exception:
                    continue
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                counts[res["status"]] += 1
                if done % 40 == 0 or done == len(jobs):
                    print(f"  [V-2 FETCH {done}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
    return 0


def stage_merge_v2() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = added_meta = upgraded_t1_dest = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "html_ok", "pdf_no_dest"):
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_v1_{o.get('raw_format','pdf')}"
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
                    "audit_note": f"V1_breakthrough: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"V1_breakthrough: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "V1_official_report_meta_no_headline_dest",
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

    if added_dest + upgraded_t2 + added_meta + upgraded_t1_dest > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[V-1/V-2 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["elite5", "probe_v2", "discover_v2", "fetch_v2", "merge_v2", "all"], required=True)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.stage in ("elite5", "all"):
        stage_elite5()
    if args.stage in ("probe_v2", "all"):
        stage_probe_v2()
    if args.stage in ("discover_v2", "all"):
        stage_discover_v2(limit=args.limit)
    if args.stage in ("fetch_v2", "all"):
        stage_fetch_v2()
    if args.stage in ("merge_v2", "all"):
        stage_merge_v2()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
