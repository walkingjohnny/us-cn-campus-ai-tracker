#!/usr/bin/env python3
"""
Campaign L-2: Nationwide 4-Hop Deep Homepage-Click Crawler + Upgraded Multi-Format Fetcher.

Literally visits EVERY missing MOE-eligible university's own homepage (`www.<dom>`) + live
disclosure/academic/employment subdomains + previously verified directories using `LegacySSLAdapter`
(`@SECLEVEL=0` + `OP_LEGACY_SERVER_CONNECT`), clicking up to 4 hops deep across `<a href>`,
`<option value>`, `<iframe src>`, and `onclick` links with expanded Chinese navigation keywords,
context-aware year detection on dedicated report list pages, and `pdfjs?file=` extraction.

Strict compliance: zero CAPTCHA bypass, zero WAF bypass, zero login bypass.
Stages:
  --stage discover   4-hop homepage-click crawl across ALL schools missing 2024/2025/2026 or Zero-T1/Elite
  --stage fetch      Upgraded LegacySSL multi-format fetcher (PDF/pdfjs/ZIP/DOCX/ImgGallery/HTML) + Appendix-15 parser
  --stage merge      Clean merge into Master Panel & Vocational 2024-2025 export table
"""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import heapq
import html as html_lib
import io
import json
import pathlib
import re
import sys
import time
import zipfile
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import parse_qs, unquote, urljoin, urlparse

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf
from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier, safe_name, save_html_snapshot
from campaign_j1b_cms_and_imggallery_rescue import (
    extract_broad_docx,
    extract_broad_pdfs,
    extract_docx_text,
    extract_gallery_images,
    stitch_gallery_to_pdf,
)
from campaign_k1_provincial_hubs_and_elite import detect_report_year_v2
from campaign_k23_2024_2026_full_blitz import _clean_root_domain, _collect_known_portals
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text, parse_appendix15_layout
from campaign_l1_dns_and_home_audit import make_legacy_session
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

L1_SUBS_JSON = ROOT / "data" / "campaign_l" / "l1" / "l1_live_subdomains.json"
L1_HOME_JSONL = ROOT / "data" / "campaign_l" / "l1" / "l1_homepage_audit.jsonl"
K_SUBS_JSON = ROOT / "data" / "campaign_k" / "k23" / "k_new_subdomains.json"
I1_SUBS_JSON = ROOT / "data" / "campaign_i" / "i1" / "i1_live_subdomains.json"
H3_SUBS_JSON = ROOT / "data" / "campaign_h" / "h3" / "h3_live_subdomains.json"

OUT_DIR = ROOT / "data" / "campaign_l" / "l2"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
DISC_JSONL = OUT_DIR / "l2_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "l2_fetched.jsonl"

ELITE_TIERS = {
    "985_DoubleFirstClass_A",
    "985_DoubleFirstClass_B",
    "211_DoubleFirstClass",
    "211_DoubleFirstClass_Eng",
    "DoubleFirstClass",
}

BAD_TITLE_KWS = (
    "编制工作", "编制通知", "启动会", "部署会", "招标", "采购", "竞价", "成交公告",
    "中标", "磋商", "询价", "招聘公告", "公开招聘", "博士后", "奖学金", "中等职业",
    "中职", "成人教育", "继续教育", "留学生", "研究生教育质量", "研究生就业质量",
    "艺术教育", "体育工作", "美育", "信息公开工作年度报告", "信息公开年度报告",
    "信息公开工作报告", "财务", "决算", "预算", "审计", "党建", "工会", "图书",
    "法治", "调研通知", "调查问卷", "问卷调查", "企业年报", "市域产教", "双选会",
    "招聘会", "宣讲会", "就业指导课", "创业大赛",
)

TIER0_NAV = (
    "本科教学质量报告", "本科教育教学质量报告", "高等职业教育质量年度报告",
    "职业教育质量年度报告", "质量年度报告", "质量年报", "就业质量年度报告",
    "毕业生就业质量", "就业质量报告", "质量报告", "教学质量报告", "人才培养质量",
    "年度质量报告", "bkjxzlbg", "jxzlbg", "zlnb", "zlbg", "jyzl", "jiuyezhiliang",
)

TIER1_NAV = (
    "信息公开", "校务公开", "政务公开", "党务政务公开", "党务校务公开", "信息公开网",
    "信息公开专栏", "信息公开目录", "信息公开清单", "公开事项", "教学质量信息",
    "教学质量", "质量监控", "质量评估", "质量评价", "质量保障", "质量控制",
    "审核评估", "评估中心", "教学评估", "督导", "教务处", "教务部", "本科生院",
    "本科教育", "本科教学", "发展规划", "毕业生就业", "就业创业", "就业指导",
    "就业服务", "就业网", "就业信息", "招生就业", "高职年报", "职教年报",
    "职业教育质量", "双高", "xxgk", "xwgk", "gongkai", "jwc", "zljk", "zlpg",
    "zlpj", "pgzx", "bksy", "shpg", "fzghc", "zpzx", "dean",
)

TIER2_NAV = (
    "教育教学", "教学科研", "人才培养", "机构设置", "职能部门", "管理机构",
    "行政机构", "教学工作", "学生工作", "学生管理服务", "通知公告", "公示公告",
    "学校公告", "校园公告", "新闻公告", "基本办学条件", "质量工程", "年度报告",
)

DEDICATED_LIST_URL_KWS = (
    "zlbg", "zlnb", "bkjx", "jxzl", "jyzl", "zhiliang", "quality", "report", "ndbg",
)
DEDICATED_LIST_TITLE_KWS = (
    "本科教学质量报告", "高等职业教育质量", "职业教育质量年度报告", "质量年度报告",
    "质量年报", "就业质量报告", "就业质量年度报告", "教学质量报告",
)

SUBDOMAIN_PRIORITY = [
    "xxgk", "xxgkw", "gongkai", "xwgk", "open", "info",
    "jwc", "dean", "bksy", "bkjy", "bkjx", "jw", "jwgl",
    "jxzlpgzx", "zljk", "jxpj", "pgb", "pgzx", "zlpgzx", "shpg", "zlbz", "ddpg", "zlkz", "jxpg", "zpzx", "jxzljk", "jxzlpj",
    "fzghc", "fzc", "ghb", "zlbg", "zlnb",
    "jy", "jiuye", "career", "job", "zsjy", "jyzd", "jyc", "zjc",
]


def fast_get_html_legacy(sess: requests.Session, url: str, timeout=(5, 11)) -> tuple[int, str, str]:
    urls = [url]
    if url.startswith("https://"):
        urls.append("http://" + url[8:])
    elif url.startswith("http://"):
        urls.append("https://" + url[7:])
    last_code = 0
    for u in urls:
        try:
            r = sess.get(u, timeout=timeout, verify=False, allow_redirects=True)
            last_code = r.status_code
            if r.status_code in (202, 403, 404, 410, 412, 429, 521):
                return r.status_code, r.url, ""
            if r.status_code != 200:
                continue
            raw = r.content
            if raw[:4] == b"%PDF":
                return 200, r.url, "__RAW_PDF__"
            if len(raw) < 120:
                continue
            h = ""
            for enc in ("utf-8", "gb18030", "gbk"):
                try:
                    h = raw.decode(enc)
                    break
                except UnicodeDecodeError:
                    continue
            if not h:
                h = raw.decode("utf-8", "ignore")
            low = h.lower()
            if "createimage.jsp" in low or "aliyun_waf" in low:
                return 499, r.url, ""
            if 2150 <= len(raw) <= 2360 and ("webvpn" in low or "禁止访问" in h or "校内访问" in h):
                return 498, r.url, ""
            return 200, r.url, h
        except Exception:
            continue
    return last_code, url, ""


def detect_report_year_v3(title: str, href: str, is_ug: bool, on_dedicated_list: bool = False) -> int | None:
    yr = detect_report_year_v2(title, href, is_ug)
    if yr is not None:
        return yr
    if any(b in title for b in BAD_TITLE_KWS):
        return None
    s = f"{title} {href}"
    # Context-aware matching when already inside a dedicated quality/employment report list page!
    if on_dedicated_list:
        m_ay = re.search(r"(201[7-9]|202[0-5])\s*[-—–－～~至/_]\s*(201[8-9]|202[0-6])", s)
        if m_ay and int(m_ay.group(2)) == int(m_ay.group(1)) + 1:
            return int(m_ay.group(2))
        m_y = re.search(r"(201[8-9]|202[0-6])\s*(?:学年|年度|年报|年|届)", title)
        if m_y:
            return int(m_y.group(1))
        m_pdf = re.search(r"(201[8-9]|202[0-6])[^/]{0,20}\.pdf", href, re.I)
        if m_pdf:
            return int(m_pdf.group(1))
    # Also catch hyphenated full-width dash `－` or `年报` in non-dedicated pages
    if any(k in title for k in ("教学质量", "质量年报", "质量报告", "就业质量", "人才培养质量")):
        m_ay = re.search(r"(201[7-9]|202[0-5])\s*[-—–－～~至/_]\s*(201[8-9]|202[0-6])", s)
        if m_ay and int(m_ay.group(2)) == int(m_ay.group(1)) + 1:
            return int(m_ay.group(2))
        m_y = re.search(r"(201[8-9]|202[0-6])", title)
        if m_y:
            return int(m_y.group(1))
    return None


def _extract_clickable_links(page_url: str, html_text: str) -> tuple[str, list[tuple[str, str]]]:
    soup = BeautifulSoup(html_text, "html.parser")
    page_title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:120]
    links: list[tuple[str, str]] = []
    seen_u: set[str] = set()

    def add_link(raw_href: str, txt: str):
        href = html_lib.unescape((raw_href or "").strip())
        if not href or href.startswith(("#", "mailto:", "tel:", "data:")):
            return
        if href.lower().startswith("javascript:"):
            m_js = re.search(r"['\"]([^'\"]+(?:\.htm|\.html|\.jsp|\.aspx|\.php|\.pdf|/info/|/list))['\"]", href, re.I)
            if not m_js:
                return
            href = m_js.group(1)
        full_u = urljoin(page_url, href)
        if full_u in seen_u:
            return
        if any(ext in urlparse(full_u).path.lower() for ext in (".jpg", ".jpeg", ".png", ".gif", ".css", ".js", ".ico", ".mp4", ".mp3", ".svg", ".woff")):
            return
        seen_u.add(full_u)
        links.append((full_u, txt.strip()))

    # 1. Standard <a href> (plus parent <li> context if link text is generic like "查看"/"下载"/"详情")
    for a in soup.find_all("a", href=True):
        txt = f"{a.get_text(' ', strip=True)} {a.get('title') or ''}".strip()
        if len(txt) <= 4 and a.parent:
            ptxt = a.parent.get_text(" ", strip=True)
            if len(ptxt) <= 100:
                txt = f"{ptxt} {txt}"
        add_link(a.get("href", ""), txt)

    # 2. Dropdown <option value="..."> (common Chinese university department/info-disclosure menus)
    for opt in soup.find_all("option", value=True):
        val = (opt.get("value") or "").strip()
        if val.startswith(("http://", "https://", "/")):
            add_link(val, opt.get_text(" ", strip=True))

    # 3. Embedded <iframe src="...">
    for ifr in soup.find_all("iframe", src=True):
        src = (ifr.get("src") or "").strip()
        if src and src != "about:blank":
            add_link(src, f"iframe {ifr.get('title') or ''} {src}")

    # 4. onclick="window.open('...')"
    for tag in soup.find_all(attrs={"onclick": True}):
        oc = str(tag.get("onclick") or "")
        m = re.search(r"(?:window\.open|location\.href\s*=)\s*\(?\s*['\"]([^'\"]+)['\"]", oc)
        if m:
            add_link(m.group(1), tag.get_text(" ", strip=True))

    return page_title, links


def _discover_deep_one(job: dict[str, Any]) -> dict[str, Any]:
    grp = job["group"]
    is_ug = grp == "UG"
    uni = job["uni_name_cn"]
    want = set(job["target_years"])
    root_dom = job["root_domain"]
    seeds = job["seed_urls"]

    t_start = time.time()
    DEADLINE = 42.0
    MAX_PAGES = 30

    sess = make_legacy_session()
    hits_by_yr: dict[int, dict[str, Any]] = {}
    visited: set[str] = set()
    # Min-heap: (priority_tier, depth, seq, url, via)
    heap: list[tuple[int, int, int, str, str]] = []
    seq = 0
    queued: set[str] = set()

    for prio, u, via in seeds:
        if u not in queued:
            queued.add(u)
            heapq.heappush(heap, (prio, 0, seq, u, via))
            seq += 1

    pages_crawled = 0
    js_shells = []

    while heap and pages_crawled < MAX_PAGES and (time.time() - t_start) < DEADLINE:
        if want.issubset(hits_by_yr.keys()):
            break
        prio, depth, _, url, via = heapq.heappop(heap)
        if url in visited:
            continue
        visited.add(url)
        pages_crawled += 1

        code, fu, h = fast_get_html_legacy(sess, url)
        visited.add(fu)
        if code != 200 or not h:
            continue
        if h == "__RAW_PDF__":
            yr = detect_report_year_v3(url, fu, is_ug, on_dedicated_list=True)
            if yr is not None and yr in want and yr not in hits_by_yr:
                hits_by_yr[yr] = {"cohort_year": yr, "title": urlparse(fu).path.rsplit("/", 1)[-1][:100], "url": fu, "via": via}
            continue

        page_title, links = _extract_clickable_links(fu, h)
        if depth == 0 and len(links) < 12 and len(h) > 400:
            js_shells.append(fu)

        u_low = fu.lower()
        on_dedicated = any(k in u_low for k in DEDICATED_LIST_URL_KWS) or any(k in page_title for k in DEDICATED_LIST_TITLE_KWS)

        for full_u, txt in links:
            if full_u in visited:
                continue
            # Check if link is directly a target year report!
            yr = detect_report_year_v3(txt, full_u, is_ug, on_dedicated_list=on_dedicated)
            if yr is not None and yr in want and yr not in hits_by_yr:
                hits_by_yr[yr] = {
                    "cohort_year": yr,
                    "title": txt[:120],
                    "url": full_u,
                    "via": f"{via}|d{depth}",
                }
                continue

            if depth >= 3 or full_u in queued:
                continue
            if any(b in txt for b in BAD_TITLE_KWS):
                continue

            # Stay within university's root domain or trusted official campus career hosts
            netloc = urlparse(full_u).netloc.lower()
            if root_dom and root_dom not in netloc:
                if not any(h_ok in netloc for h_ok in ("bysjy.com.cn", "jiuyeqiao.cn", "ahbys.com", "91job.org.cn", "hnbys.haedu.gov.cn", "jysd.com")):
                    continue

            t_plus_u = f"{txt} {urlparse(full_u).path.lower()}"
            child_prio = None
            if any(k in t_plus_u for k in TIER0_NAV):
                child_prio = 0
            elif any(k in t_plus_u for k in TIER1_NAV):
                child_prio = 1
            elif depth <= 1 and any(k in txt for k in TIER2_NAV):
                child_prio = 2
            elif on_dedicated and txt.strip() in ("下一页", "下页", "2", "3"):
                child_prio = 1

            if child_prio is not None:
                queued.add(full_u)
                heapq.heappush(heap, (child_prio, depth + 1, seq, full_u, f"{via}->{txt[:16]}"))
                seq += 1

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "root_domain": root_dom,
        "pages_crawled": pages_crawled,
        "elapsed_s": round(time.time() - t_start, 1),
        "js_shells": js_shells[:3],
        "hits": list(hits_by_yr.values()),
    }


def _load_all_subdomains() -> dict[str, list[str]]:
    by_dom: dict[str, set[str]] = defaultdict(set)
    for p in (L1_SUBS_JSON, K_SUBS_JSON, I1_SUBS_JSON, H3_SUBS_JSON):
        if p.exists():
            d = json.loads(p.read_text(encoding="utf-8"))
            for dom, hosts in d.items():
                if isinstance(hosts, list):
                    for h in hosts:
                        by_dom[dom].add(h.lower())
    out = {}
    for dom, hs in by_dom.items():
        def rank(h: str) -> int:
            sub = h.split(".")[0]
            try:
                return SUBDOMAIN_PRIORITY.index(sub)
            except ValueError:
                return 999
        out[dom] = sorted(hs, key=rank)
    return out


def stage_discover(limit: int = 0) -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    pdirs, khosts = _collect_known_portals()
    all_subs = _load_all_subdomains()

    home_map: dict[str, dict[str, Any]] = {}
    if L1_HOME_JSONL.exists():
        for ln in L1_HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    home_map[o["uni_name_cn"]] = o
                except Exception:
                    pass

    t1_by_uni: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            t1_by_uni[r["uni_name_cn"]].add(int(r["cohort_year"]))

    done = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done.add(json.loads(ln)["uni_name_cn"])
                except Exception:
                    pass

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or uni in done:
            continue
        tier = r.get("uni_tier", "")
        is_ug = is_ug_tier(tier)
        is_elite = tier in ELITE_TIERS
        has_t1 = t1_by_uni.get(uni, set())

        if not has_t1 or is_elite:
            target = [y for y in [2025, 2024, 2026, 2023, 2022, 2021, 2020, 2019, 2018] if y not in has_t1]
        elif is_ug:
            target = [y for y in [2025, 2024, 2026] if y not in has_t1]
        else:
            target = [y for y in [2025, 2024] if y not in has_t1]
        if not target:
            continue

        dom = _clean_root_domain(r.get("root_domain", ""))
        if not dom:
            continue

        seeds: list[tuple[int, str, str]] = []
        # 1. Verified known report directories (highest priority)
        for u in pdirs.get(uni, [])[:4]:
            seeds.append((0, u, "known_dir"))
        # 2. Live homepage from L-1 (click through school's OWN menu!)
        hm = home_map.get(uni)
        if hm and hm.get("final_url") and hm.get("status") in ("static_rich", "js_shell_or_sparse"):
            seeds.append((0, hm["final_url"], "home"))
        else:
            seeds.append((0, f"https://www.{dom}/", "home"))
        # 3. Live quality/disclosure/academic/career subdomains (up to 10 top-ranked)
        for h in all_subs.get(dom, [])[:10]:
            seeds.append((1, f"https://{h}/", f"sub:{h.split('.')[0]}"))
        # 4. Known hosts from prior campaigns
        for u in khosts.get(uni, [])[:3]:
            seeds.append((1, u, "known_host"))
        # 5. Direct common path fallbacks on www.<dom>
        base = (hm["final_url"].rstrip("/") if hm and hm.get("final_url") and hm.get("status") == "static_rich" else f"https://www.{dom}")
        for subp in ("/xxgk/", "/xwgk/", "/jwc/", "/zlbg/", "/zlnb/"):
            seeds.append((2, base + subp, f"path:{subp.strip('/')}"))

        # Sort priority: Elite/Zero-T1 first, then UG, then VOC
        sort_rank = (0 if is_elite else (1 if not has_t1 else (2 if is_ug else 3)))
        jobs.append((sort_rank, {
            "group": "UG" if is_ug else "VOC",
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "root_domain": dom,
            "target_years": target,
            "seed_urls": seeds,
        }))

    jobs.sort(key=lambda x: x[0])
    todo = [j for _, j in jobs]
    if limit > 0:
        todo = todo[:limit]

    print(f"[L-2 DISCOVER] Starting 4-hop deep homepage crawl across {len(todo)} universities (36 threads)...", flush=True)
    t0 = time.time()
    total_hits = 0
    unis_hit = 0
    by_grp_yr = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = [ex.submit(_discover_deep_one, j) for j in todo]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_grp_yr[(res["group"], h["cohort_year"])] += 1
                if i % 100 == 0 or i == len(todo):
                    fout.flush()
                    print(
                        f"  [L-2 DISCOVER {i}/{len(todo)} in {time.time()-t0:.1f}s] "
                        f"unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_grp_yr.most_common(8))}",
                        flush=True,
                    )
    return 0


def extract_pdfjs_and_zip_urls(html_text: str, base_url: str) -> tuple[list[str], list[str]]:
    """Extract PDF URLs embedded in pdfjs viewer iframes/scripts AND .zip archive attachments."""
    pdfs = extract_broad_pdfs(html_text, base_url)
    seen = set(pdfs)
    # 1. pdfjs / viewer.html?file=...
    for m in re.finditer(r"(?:viewer\.html|pdf\.html|pdfview)[^\"'\s<>]*?[?&]file=([^\"'&\s<>]+)", html_text, re.I):
        raw_f = unquote(html_lib.unescape(m.group(1)))
        full_u = urljoin(base_url, raw_f)
        if full_u not in seen:
            seen.add(full_u)
            pdfs.insert(0, full_u)
    # 2. <object data="...pdf"> / <embed src="...pdf">
    for m in re.finditer(r"<(?:object|embed)[^>]+(?:data|src)=[\"']([^\"']+\.pdf[^\"']*)[\"']", html_text, re.I):
        full_u = urljoin(base_url, html_lib.unescape(m.group(1)))
        if full_u not in seen:
            seen.add(full_u)
            pdfs.append(full_u)
    # 3. .zip archives (sometimes official reports are uploaded as a .zip containing the .pdf)
    zips = []
    for m in re.finditer(r"href=[\"']([^\"']+\.zip(?:\?[^\"']*)?)[\"']", html_text, re.I):
        zu = urljoin(base_url, html_lib.unescape(m.group(1)))
        if zu not in zips:
            zips.append(zu)
    return pdfs, zips


def fetch_l2_one(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    grp = job["group"]
    is_ug = grp == "UG"
    pdf_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    html_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
    url = html_lib.unescape(job["url"].strip())

    sess = make_legacy_session()
    rec = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "cohort_year": yr,
        "source_url": url,
        "via": job.get("via", "l2"),
        "status": "init",
        "sha256": "",
        "local_archive": "",
        "raw_format": "",
        "raw_bytes": 0,
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }

    is_direct_pdf = any(k in url.lower() for k in (".pdf", "infofiles", "infofile_download", "virtual_attach_file", "download.jsp"))
    html_text = ""
    fu = url
    pdf_urls: list[str] = [url] if is_direct_pdf else []
    zip_urls: list[str] = []

    if not pdf_urls:
        code, fu, h = fast_get_html_legacy(sess, url, timeout=(6, 15))
        if code in (499, 498):
            rec["status"] = "skipped_captcha_or_webvpn"
            return rec
        if h == "__RAW_PDF__":
            pdf_urls = [fu]
        elif code == 200 and h:
            html_text = h
            pdf_urls, zip_urls = extract_pdfjs_and_zip_urls(h, fu)
        else:
            rec["status"] = f"html_http_{code}"
            return rec

    # 1. Try PDFs (with upgraded Appendix-15 layout parser!)
    for pu in pdf_urls[:3]:
        if "download.jsp" in pu.lower() and fu != pu:
            try:
                sess.get(fu, timeout=6, verify=False)
            except Exception:
                pass
        st, out_p, sha = _stream_download_pdf(sess, pu, fu, pdf_dir, uni, yr, timeout_s=75)
        if st == "ok" and out_p is not None and out_p.exists():
            m, tlen, snip = parse_appendix15_layout(out_p, yr, is_ug)
            rec.update({
                "source_url": pu,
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

    # 2. Try ZIP containing PDF!
    for zu in zip_urls[:1]:
        try:
            zr = sess.get(zu, headers={"Referer": fu}, timeout=(8, 45), verify=False)
            if zr.status_code == 200 and zr.content[:2] == b"PK" and len(zr.content) <= 80_000_000:
                with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                    pdf_members = [n for n in zf.namelist() if n.lower().endswith(".pdf")]
                    for pm in pdf_members[:2]:
                        pbytes = zf.read(pm)
                        if pbytes[:4] == b"%PDF":
                            sha = hashlib.sha256(pbytes).hexdigest()
                            pdf_dir.mkdir(parents=True, exist_ok=True)
                            out_p = pdf_dir / f"{safe_name(uni)}_{yr}_{sha[:10]}.pdf"
                            out_p.write_bytes(pbytes)
                            m, tlen, snip = parse_appendix15_layout(out_p, yr, is_ug)
                            rec.update({
                                "source_url": zu,
                                "sha256": sha,
                                "local_archive": str(out_p.relative_to(ROOT)),
                                "raw_format": "pdf",
                                "raw_bytes": len(pbytes),
                                "text_len": tlen,
                                "metrics": m,
                                "audit_snippet": snip,
                                "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
                            })
                            return rec
        except Exception:
            pass

    if html_text:
        soup = BeautifulSoup(html_text, "html.parser")
        # 3. DOCX check
        for du in extract_broad_docx(html_text, fu)[:1]:
            try:
                dr = sess.get(du, headers={"Referer": fu}, timeout=(8, 40), verify=False)
                if dr.status_code == 200 and dr.content[:2] == b"PK":
                    dtxt = extract_docx_text(dr.content)
                    if len(dtxt) >= 500:
                        m, snip = parse_text_upgraded(dtxt, yr, is_ug)
                        if m.get("dest_rate") is not None:
                            sha = hashlib.sha256(dr.content).hexdigest()
                            pdf_dir.mkdir(parents=True, exist_ok=True)
                            out_p = pdf_dir / f"{safe_name(uni)}_{yr}_{sha[:10]}.docx"
                            out_p.write_bytes(dr.content)
                            rec.update({
                                "source_url": du,
                                "sha256": sha,
                                "local_archive": str(out_p.relative_to(ROOT)),
                                "raw_format": "docx",
                                "raw_bytes": len(dr.content),
                                "text_len": len(dtxt),
                                "metrics": m,
                                "audit_snippet": snip,
                                "status": "docx_ok",
                            })
                            return rec
            except Exception:
                pass

        # 4. VSB JPG image gallery stitcher (max 60 pages to prevent OOM)
        g_imgs = extract_gallery_images(soup, fu)
        if 5 <= len(g_imgs) <= 80:
            out_p, sha, nbytes = stitch_gallery_to_pdf(sess, g_imgs, fu, pdf_dir, uni, yr)
            if out_p is not None:
                rec.update({
                    "source_url": fu,
                    "sha256": sha,
                    "local_archive": str(out_p.relative_to(ROOT)),
                    "raw_format": "pdf",
                    "raw_bytes": nbytes,
                    "status": "pdf_imggallery",
                })
                return rec

        # 5. Official HTML text snapshot fallback
        txt = soup.get_text("\n", strip=True)
        if len(txt) >= 500:
            m, snip = parse_text_upgraded(txt, yr, is_ug)
            if m.get("dest_rate") is not None:
                out_h, sha_h, nbytes = save_html_snapshot(html_text, html_dir, uni, yr, fu)
                rec.update({
                    "source_url": fu,
                    "sha256": sha_h,
                    "local_archive": str(out_h.relative_to(ROOT)),
                    "raw_format": "html",
                    "raw_bytes": nbytes,
                    "text_len": len(txt),
                    "metrics": m,
                    "audit_snippet": snip,
                    "status": "html_ok",
                })
                return rec
        rec["status"] = "html_no_dest"
    return rec


def stage_fetch() -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    done = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done.add((o["uni_name_cn"], int(o["cohort_year"])))
                except Exception:
                    pass

    jobs = []
    seen = set(done)
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            for h in o.get("hits", []):
                key = (o["uni_name_cn"], int(h["cohort_year"]))
                if key in seen:
                    continue
                seen.add(key)
                jobs.append({
                    "group": o["group"],
                    "uni_name_cn": o["uni_name_cn"],
                    "uni_tier": o["uni_tier"],
                    "province": o["province"],
                    "cohort_year": int(h["cohort_year"]),
                    "url": h["url"],
                    "via": h.get("via", "l2"),
                })

    print(f"[L-2 FETCH] Fetching {len(jobs)} newly discovered official report links (10 threads)...", flush=True)
    t0 = time.time()
    counts = Counter()
    with FETCHED_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                counts[res["status"]] += 1
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if i % 50 == 0 or i == len(jobs):
                    fout.flush()
                    print(f"  [L-2 FETCH {i}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
    return 0


def stage_merge() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []

    added = 0
    upgraded_t2 = 0
    added_meta_t1 = 0
    by_grp_yr = Counter()

    if not FETCHED_JSONL.exists():
        print("[L-2 MERGE] No fetched file yet.")
        return 0

    for ln in FETCHED_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "html_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = o.get("metrics") or {}
        has_dest = m.get("dest_rate") is not None

        if st == "pdf_no_dest":
            # Only accept pdf_no_dest if it's a verified genuine official report with >=2 core metrics
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or not is_genuine_report_text(fp, is_ug):
                continue
            rich_meta = sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None)
            if rich_meta < 2:
                continue

        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_l2_{o.get('raw_format', 'pdf')}"
        key = (uni, yr)
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                continue
            if not has_dest:
                # Never overwrite a Tier-2 dest_rate with a dest_rate=None record
                continue
            ex.update({
                "extraction_method": method,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"L2_deep: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_grp_yr[(o["group"], yr)] += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"L2_deep: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "L2_official_report_meta_no_headline_dest",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            if has_dest:
                added += 1
            else:
                added_meta_t1 += 1
            by_grp_yr[(o["group"], yr)] += 1

        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            vr = {
                "uni_name_cn": uni,
                "province": o["province"],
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
            new_voc_rows.append(vr)

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(panel)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False)

    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)

    print(
        f"[L-2 MERGE DONE] added_dest={added} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta_t1} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_grp_yr.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["discover", "fetch", "merge", "all"], required=True)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.stage in ("discover", "all"):
        stage_discover(limit=args.limit)
    if args.stage in ("fetch", "all"):
        stage_fetch()
    if args.stage in ("merge", "all"):
        stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
