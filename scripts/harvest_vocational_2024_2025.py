#!/usr/bin/env python3
"""
harvest_vocational_2024_2025.py
===============================
Campaign C: Extends the 2011-2023 `tech.net.cn` MOE Vocational Quality Annual Report
archive into `2024` & `2025` (creating a 15-year `2011-2025` Tier-1 vocational archive!)
by harvesting:
  1. Provincial DOE centralized hubs (Beijing Municipal Education Commission 2024 & 2025
     official `.gov.cn` PDF indices, `HTTP 200`).
  2. All 1,439 MOE Vocational Colleges' official `.edu.cn` / institutional portals
     (lean 45-thread crawler with strict 6.5s wall-clock cap/college, targeting `xxgk`,
     `jwc`, `zlnb`, `www` for `2024` & `2025` 年度《高等职业教育质量年度报告》 PDFs).
  3. Local `pdftotext` + `extract_vocational_metrics_v2` (from `postprocess_tech_net_cn.py`)
     AND MinerU Official v4 Direct URL Cloud Batch API (`model_version="vlm"`) for all
     scanned / image-Scorecard PDFs + US-VM timed-out `.edu.cn` PDFs.
  4. Lossless `ZIP_STORED` raw PDF archiving into Google Drive `2024` (`1qZ2xbSjvdQfpSw51AXmevyplcGMV9yDe`)
     and `2025` (`1nEW8JbMHAk3Jg-9FMF3-cdAioO5g3bMy`) folders under the master vocational root.
  5. Strict Tier-1 precedence merge into `config/cn_uni_employment_panel.json`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import time
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
import socket
import urllib3.util.connection as urllib3_cn
from bs4 import BeautifulSoup

requests.packages.urllib3.disable_warnings()  # type: ignore[attr-defined]
urllib3_cn.allowed_gai_family = lambda: socket.AF_INET

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from normalize_and_clean_panel import norm_prov  # noqa: E402
from postprocess_tech_net_cn import extract_vocational_metrics_v2  # noqa: E402
from harvest_undergrad_quality_reports import mineru_md_to_clean_lines  # noqa: E402

OUT_DIR = ROOT / "data" / "vocational_2024_2025"
STATE_DIR = OUT_DIR / "state"
PDF_DIR = OUT_DIR / "raw_pdfs"
OUT_DIR.mkdir(parents=True, exist_ok=True)
STATE_DIR.mkdir(parents=True, exist_ok=True)
PDF_DIR.mkdir(parents=True, exist_ok=True)

REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"

DISCOVERED_JSON = STATE_DIR / "discovered_voc_2024_2025.json"
FETCHED_JSONL = STATE_DIR / "fetched_voc_2024_2025.jsonl"
MINERU_PENDING_JSON = STATE_DIR / "mineru_pending_batches.json"
MINERU_RESULTS_JSONL = STATE_DIR / "mineru_results.jsonl"

GDRIVE_VOC_2024_ID = "1qZ2xbSjvdQfpSw51AXmevyplcGMV9yDe"
GDRIVE_VOC_2025_ID = "1nEW8JbMHAk3Jg-9FMF3-cdAioO5g3bMy"
MINERU_V4_BATCH_POST = "https://mineru.net/api/v4/extract/task/batch"
MINERU_V4_BATCH_GET = "https://mineru.net/api/v4/extract-results/batch/{batch_id}"

BEIJING_HUBS = [
    (2025, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202605/t20260507_4639748.html"),
    (2024, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202503/t20250319_4038943.html"),
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}


def norm_name(s: str) -> str:
    return re.sub(r"\s+", "", (s or "").strip()).replace("(", "（").replace(")", "）")


def load_vocational_registry() -> list[dict[str, Any]]:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    return [u for u in reg if u.get("level") != "本科"]


def infer_voc_year(text: str, url: str = "") -> int | None:
    """Identifies 2024 or 2025 annual quality report year (excludes 2023/earlier & unrelated notices)."""
    t = text or ""
    if re.search(r"2025\s*(?:年度|年|学年)?[^\n]{0,16}(?:质量|年报)|质量(?:年度)?报告[（(【\[]?\s*2025|2025\s*届", t):
        return 2025
    if re.search(r"2024\s*(?:年度|年|学年)?[^\n]{0,16}(?:质量|年报)|质量(?:年度)?报告[（(【\[]?\s*2024|2024\s*届", t):
        return 2024
    if re.search(r"2024\s*[-—–~～至]\s*2025", t):
        return 2025
    if re.search(r"2023\s*[-—–~～至]\s*2024", t):
        return 2024
    if re.search(r"质量(?:年度)?报告|质量年报", t):
        if "2025" in t or "2025" in url:
            return 2025
        if "2024" in t or "2024" in url:
            return 2024
    return None


def is_voc_quality_report_title(txt: str) -> bool:
    if not txt:
        return False
    if re.search(
        r"编制工作|编制部署|工作方案|报送工作|企业年报|企业质量|参与高等职业|典型案例|服务贡献|财务|预算|决算|采购|招标|招聘|职称|资产|"
        r"信息公开年度报告|信息公开工作报告|信息公开工作年度报告|法治工作|安全工作|党建|中职|中等职业",
        txt,
    ):
        return False
    return bool(re.search(r"(?:高等职业教育|职业教育|人才培养|教育教学|高职)?质量(?:年度)?报告|质量年报|毕业生就业质量", txt))


def harvest_beijing_hub(voc_reg: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Extracts official 2024 & 2025 Beijing vocational school PDFs from jw.beijing.gov.cn."""
    out: dict[str, list[dict[str, Any]]] = defaultdict(list)
    s = requests.Session()
    s.headers.update(HEADERS)

    # Match Beijing schools from full MOE registry (some upgraded to Vocational Undergrad like 北京科技职业大学 / 民政职业大学!)
    all_reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    bj_names = [u["uni_name_cn"] for u in all_reg if "北京" in (u.get("province") or "") or "北京" in u["uni_name_cn"] or "首钢" in u["uni_name_cn"] or "民政" in u["uni_name_cn"]]
    aliases = {
        "北京科技经管理学院": "北京科技经营管理学院",
        "北京科技职业大学": "北京电子科技职业学院",
        "民政职业大学": "北京社会管理职业学院",
    }

    for yr, hub_url in BEIJING_HUBS:
        try:
            r = s.get(hub_url, timeout=(5, 12))
            r.encoding = "utf-8"
            soup = BeautifulSoup(r.text, "html.parser")
            cnt = 0
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                txt = a.get_text(" ", strip=True)
                if ".pdf" not in href.lower():
                    continue
                if any(bad in txt for bad in ["企业年报", "企业质量", "北京市高等职业", "北京市职业教育"]):
                    continue
                # Extract school name prefix before 质量/教育/高等职业
                clean_t = re.sub(r"^\s*\d+\s*", "", txt)
                m = re.match(r"^([\u4e00-\u9fff（）()]{4,24}?)(?:高等职业|职业教育|教育质量|质量)", clean_t)
                if not m:
                    continue
                cand = norm_name(m.group(1))
                matched_u = aliases.get(cand)
                if not matched_u:
                    for bn in bj_names:
                        if norm_name(bn) == cand or (len(cand) >= 5 and cand in norm_name(bn)):
                            matched_u = bn
                            break
                if matched_u:
                    out[matched_u].append({
                        "url": urljoin(r.url, href),
                        "cohort_year": yr,
                        "title": txt[:120],
                        "via": "beijing_doe_hub",
                        "is_pdf": True,
                    })
                    cnt += 1
            print(f"  [Beijing DOE Hub] {yr}: matched {cnt} official school PDFs", flush=True)
        except Exception as e:
            print(f"  [Beijing DOE Hub ERR] {yr}: {e}", flush=True)
    return out


def stage_discover(workers: int = 45, retry_empty: bool = False) -> None:
    vocs = load_vocational_registry()
    print(f"[Campaign C Discover] Total MOE Vocational Targets={len(vocs)} (retry_empty={retry_empty})", flush=True)

    disc: dict[str, Any] = {}
    if DISCOVERED_JSON.exists():
        disc = json.loads(DISCOVERED_JSON.read_text(encoding="utf-8"))

    # 1. Beijing DOE centralized hub
    bj_hits = harvest_beijing_hub(vocs)
    for nm, reps in bj_hits.items():
        if nm not in disc:
            disc[nm] = {"uni_name_cn": nm, "reports": []}
        existing_u = {x["url"] for x in disc[nm]["reports"]}
        for rep in reps:
            if rep["url"] not in existing_u:
                disc[nm]["reports"].append(rep)
                existing_u.add(rep["url"])
    # Persist Beijing DOE hub hits immediately even if direct .edu.cn todo is empty
    DISCOVERED_JSON.write_text(json.dumps(disc, ensure_ascii=False, indent=2), encoding="utf-8")

    # 2. Direct .edu.cn multi-thread crawl across all 1,439 vocational colleges (IPv4 forced)
    if retry_empty:
        todo = [
            u for u in vocs
            if not disc.get(u["uni_name_cn"], {}).get("reports")
            and not disc.get(u["uni_name_cn"], {}).get("edu_crawled_v2")
        ]
    else:
        todo = [u for u in vocs if u["uni_name_cn"] not in disc or not disc[u["uni_name_cn"]].get("edu_crawled")]
    print(f"[Campaign C Discover] Direct .edu.cn targets={len(todo)}", flush=True)

    def _crawl_voc(u: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        t0 = time.monotonic()
        nm = u["uni_name_cn"]
        dom = (u.get("root_domain") or "").strip().lower()
        off_url = (u.get("official_url") or "").strip()
        s = requests.Session()
        s.headers.update(HEADERS)

        found: dict[str, dict[str, Any]] = {}
        for old in (disc.get(nm, {}).get("reports") or []):
            found[old["url"]] = old

        seeds: list[str] = []
        if dom:
            if retry_empty:
                # HTTP-first xxgk/zlnb/www probes over IPv4 for sites missed in pass 1
                seeds.extend([
                    f"http://xxgk.{dom}/",
                    f"https://xxgk.{dom}/",
                    f"http://www.{dom}/xxgk/",
                    f"https://www.{dom}/xxgk/",
                    f"http://www.{dom}/",
                    f"http://zlnb.{dom}/",
                    f"http://jwc.{dom}/",
                ])
            else:
                seeds.extend([
                    f"https://www.{dom}/",
                    f"https://xxgk.{dom}/",
                    f"http://www.{dom}/",
                    f"https://jwc.{dom}/",
                ])
        elif off_url:
            seeds.append(off_url)
        seeds = list(dict.fromkeys(seeds))[:6]

        visited: set[str] = set()
        lvl2: list[str] = []
        lvl3: list[str] = []
        cap_s = 9.0 if retry_empty else 6.5
        max_vis = 10 if retry_empty else 6

        def _scan(page_url: str, depth: int) -> None:
            if page_url in visited or len(visited) >= max_vis or (time.monotonic() - t0) > cap_s:
                return
            visited.add(page_url)
            try:
                r = s.get(page_url, timeout=(2.0, 3.2), verify=False)
                if r.status_code != 200:
                    return
                ct = (r.headers.get("Content-Type") or "").lower()
                if "pdf" in ct or r.content[:4] == b"%PDF":
                    yr = infer_voc_year(page_url, page_url)
                    if yr in (2024, 2025):
                        found[r.url] = {"url": r.url, "cohort_year": yr, "title": os.path.basename(urlparse(r.url).path), "via": "direct_pdf", "is_pdf": True}
                    return
                r.encoding = r.apparent_encoding or "utf-8"
                soup = BeautifulSoup(r.text, "html.parser")
                for a in soup.find_all("a", href=True):
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    full = urljoin(r.url, href)
                    txt = a.get_text(" ", strip=True)
                    low = full.lower()
                    if is_voc_quality_report_title(txt):
                        yr = infer_voc_year(txt, full)
                        if yr in (2024, 2025):
                            found[full] = {
                                "url": full,
                                "cohort_year": yr,
                                "title": txt[:120],
                                "via": f"voc_edu_d{depth}",
                                "is_pdf": low.endswith(".pdf") or "download.jsp" in low,
                            }
                        elif depth == 0 and (not dom or dom in low) and full not in visited and full not in lvl2:
                            lvl2.insert(0, full)
                        elif depth == 1 and (not dom or dom in low) and full not in visited and full not in lvl3:
                            lvl3.insert(0, full)
                    elif depth == 0 and re.search(r"信息公开|质量年报|质量报告|质控|质量管理|质量保证|教学质量|评建|督导|评估|发展规划|年度报告|zlnb|zlbg|xxgk|jxzl", txt + " " + low):
                        if (not dom or dom in low) and full not in visited and full not in lvl2:
                            lvl2.append(full)
                    elif depth == 1 and re.search(r"质量年报|质量报告|高等职业|教学质量|年度报告|zlnb|zlbg|zlndbg", txt + " " + low):
                        if (not dom or dom in low) and full not in visited and full not in lvl3:
                            lvl3.append(full)
            except Exception:
                return

        for sd in seeds:
            if (time.monotonic() - t0) > cap_s:
                break
            _scan(sd, depth=0)
            yrs = {v["cohort_year"] for v in found.values()}
            if 2024 in yrs and 2025 in yrs:
                break
        for q2 in lvl2[:5 if retry_empty else 3]:
            if (time.monotonic() - t0) > cap_s:
                break
            _scan(q2, depth=1)
        if retry_empty:
            for q3 in lvl3[:3]:
                if (time.monotonic() - t0) > cap_s:
                    break
                _scan(q3, depth=2)

        return nm, {
            "uni_name_cn": nm,
            "uni_tier": u.get("uni_tier", ""),
            "province": u.get("province", ""),
            "root_domain": dom,
            "edu_crawled": True,
            "edu_crawled_v2": True if retry_empty else disc.get(nm, {}).get("edu_crawled_v2", False),
            "reports": list(found.values()),
        }

    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_crawl_voc, u) for u in todo]
        for fut in concurrent.futures.as_completed(futs):
            nm, payload = fut.result()
            disc[nm] = payload
            done += 1
            if done % 100 == 0 or done == len(todo):
                DISCOVERED_JSON.write_text(json.dumps(disc, ensure_ascii=False, indent=2), encoding="utf-8")
                c24 = sum(1 for v in disc.values() if any(r.get("cohort_year") == 2024 for r in v.get("reports", [])))
                c25 = sum(1 for v in disc.values() if any(r.get("cohort_year") == 2025 for r in v.get("reports", [])))
                tot = sum(len(v.get("reports", [])) for v in disc.values())
                print(f"  [voc-discover] {done}/{len(todo)} | total_urls={tot} | 2024_unis={c24} | 2025_unis={c25}", flush=True)


def stage_discover_v3(workers: int = 55) -> None:
    """
    Deep v3 discovery for all 1,439 MOE vocational colleges missing either 2024 or 2025:
      1. Seeds from 849 cover-verified 2020-2023 official report URLs mined from local
         `tech.net.cn` fulltext shards (`mined_2022_2023_official_urls.json`).
      2. Derives exact CMS sibling list pages:
         - Sudy Webplus `/c(\d+)a\d+/page.htm` -> `/{col}/list.htm`
         - Hanweb Jcms `/art/.../art_(\d+)_\d+` -> `/col/col{col}/index.html`
         - Boda `/info/(\d+)/\d+.htm` & generic articles -> opens 2023 article page to grab breadcrumb list URL!
         - Direct year-named PDFs (`2023zlnb.pdf` -> tries `2024`/`2025` siblings).
      3. Fixes truncated anchor text (`a.get("title")`), expanded nav columns (`人才培养`,
         `专题专栏`, `通知公告`, `年度报告`, `质量报告`, `诊改`, `督导`, `信息公开`),
         and uses real mined live hosts before falling back to registry domains.
    """
    vocs = load_vocational_registry()
    disc: dict[str, Any] = json.loads(DISCOVERED_JSON.read_text(encoding="utf-8")) if DISCOVERED_JSON.exists() else {}
    mined_path = STATE_DIR / "mined_2022_2023_official_urls.json"
    mined_map: dict[str, list[str]] = json.loads(mined_path.read_text(encoding="utf-8")) if mined_path.exists() else {}

    todo = []
    for u in vocs:
        nm = u["uni_name_cn"]
        cur = disc.get(nm, {})
        if cur.get("edu_crawled_v3"):
            continue
        yrs = {r.get("cohort_year") for r in cur.get("reports", [])}
        if 2024 in yrs and 2025 in yrs:
            continue
        todo.append(u)

    print(f"[Campaign C Discover-v3] Targets={len(todo)} (mined_2023_urls={len(mined_map)})", flush=True)

    def _base_dom(host: str) -> str:
        h = (host or "").lower().strip()
        if not h:
            return ""
        parts = h.split(".")
        if h.endswith((".edu.cn", ".com.cn", ".org.cn", ".net.cn", ".gov.cn")) and len(parts) >= 3:
            return ".".join(parts[-3:])
        return ".".join(parts[-2:]) if len(parts) >= 2 else h

    def _crawl_v3(u: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        t0 = time.monotonic()
        nm = u["uni_name_cn"]
        reg_dom = (u.get("root_domain") or "").strip().lower()
        off_url = (u.get("official_url") or "").strip()
        mined_urls = mined_map.get(nm, [])

        s = requests.Session()
        s.headers.update(HEADERS)

        found: dict[str, dict[str, Any]] = {}
        for old in (disc.get(nm, {}).get("reports") or []):
            found[old["url"]] = old

        # Allowed organization base domains (from both mined live URLs and registry)
        allowed_bases: set[str] = set()
        if reg_dom:
            allowed_bases.add(_base_dom(reg_dom))
        mined_hosts: list[str] = []
        priority_seeds: list[str] = []
        home_seeds: list[str] = []

        for mu in mined_urls[:4]:
            p = urlparse(mu)
            h = (p.hostname or "").lower()
            if not h:
                continue
            allowed_bases.add(_base_dom(h))
            if h not in mined_hosts:
                mined_hosts.append(h)
            origin = f"{p.scheme}://{p.netloc}"
            # Rule 1: Sudy Webplus exact list page!
            ms = re.search(r"/c(\d+)a\d+/page\.htm", mu, re.I)
            if ms:
                priority_seeds.append(f"{origin}/{ms.group(1)}/list.htm")
            # Rule 2: Hanweb Jcms exact list page!
            mh = re.search(r"/art/\d+/\d+/\d+/art_(\d+)_\d+", mu, re.I)
            if mh:
                priority_seeds.append(f"{origin}/col/col{mh.group(1)}/index.html")
            # Rule 3: Parent directory of mined report URL (unless root)
            if p.path and p.path != "/" and not p.path.lower().endswith(".pdf"):
                priority_seeds.append(mu)
                parent = mu.rsplit("/", 1)[0] + "/"
                if parent != origin + "/":
                    priority_seeds.append(parent)
            elif p.path.lower().endswith(".pdf"):
                # Rule 4: Try year substitution 2023->2024/2025 on direct year-named PDFs
                for ny in (2025, 2024):
                    if "2023" in mu:
                        priority_seeds.append(mu.replace("2023", str(ny)))
                home_seeds.append(origin + "/")
            home_seeds.append(origin + "/")
            bd = _base_dom(h)
            if bd and not h.startswith("www."):
                home_seeds.append(f"https://www.{bd}/")
                home_seeds.append(f"http://www.{bd}/")
            if bd and not h.startswith("xxgk."):
                home_seeds.append(f"https://xxgk.{bd}/")
                home_seeds.append(f"http://xxgk.{bd}/")

        if off_url:
            home_seeds.append(off_url)
        if reg_dom:
            bd = _base_dom(reg_dom)
            home_seeds.extend([f"https://www.{bd}/", f"http://www.{bd}/", f"https://xxgk.{bd}/", f"http://xxgk.{bd}/"])

        priority_seeds = list(dict.fromkeys(priority_seeds))[:6]
        home_seeds = list(dict.fromkeys(home_seeds))[:6]

        def _same_org(url: str) -> bool:
            h = (urlparse(url).hostname or "").lower()
            return (not allowed_bases) or any(b and b in h for b in allowed_bases)

        visited: set[str] = set()
        q1: list[str] = []
        q2: list[str] = []
        cap_s = 15.0

        def _have_both() -> bool:
            yrs = {v.get("cohort_year") for v in found.values()}
            return (2024 in yrs) and (2025 in yrs)

        def _scan(page_url: str, depth: int) -> bool:
            if page_url in visited or len(visited) >= 18 or (time.monotonic() - t0) > cap_s:
                return False
            visited.add(page_url)
            try:
                r = s.get(page_url, timeout=(2.5, 4.0), verify=False, stream=True)
                if r.status_code != 200:
                    r.close()
                    return False
                ct = (r.headers.get("Content-Type") or "").lower()
                raw_buf = bytearray()
                t_rd = time.monotonic()
                for ch in r.iter_content(chunk_size=32768):
                    raw_buf.extend(ch)
                    if len(raw_buf) >= 1500000 or (time.monotonic() - t_rd) > 4.5:
                        break
                    if len(raw_buf) >= 16 and ("pdf" in ct or raw_buf[:4] == b"%PDF"):
                        break
                r.close()
                raw_b = bytes(raw_buf)
                if "pdf" in ct or raw_b[:4] == b"%PDF":
                    yr = infer_voc_year(page_url, page_url)
                    if yr in (2024, 2025):
                        found[r.url] = {
                            "url": r.url,
                            "cohort_year": yr,
                            "title": os.path.basename(urlparse(r.url).path)[:120],
                            "via": f"v3_direct_pdf_d{depth}",
                            "is_pdf": True,
                        }
                    return True
                text_html = raw_b.decode("utf-8", errors="ignore")
                if "charset=gb" in text_html[:1500].lower() or "gb2312" in ct or "gbk" in ct:
                    text_html = raw_b.decode("gb18030", errors="ignore")
                soup = BeautifulSoup(text_html, "html.parser")
                for a in soup.find_all("a", href=True):
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#", "tel:")):
                        continue
                    full = urljoin(r.url, href)
                    low = full.lower()
                    t_vis = a.get_text(" ", strip=True)
                    t_att = (a.get("title") or "").strip()
                    txt = t_att if len(t_att) > len(t_vis) else t_vis
                    if is_voc_quality_report_title(txt):
                        yr = infer_voc_year(txt, full)
                        if yr in (2024, 2025):
                            found[full] = {
                                "url": full,
                                "cohort_year": yr,
                                "title": txt[:120],
                                "via": f"v3_edu_d{depth}",
                                "is_pdf": low.endswith(".pdf") or "download.jsp" in low or "virtual_attach_file.vsb" in low,
                            }
                        elif depth < 2 and _same_org(full) and full not in visited:
                            (q1 if depth == 0 else q2).insert(0, full)
                    elif depth == 0 and _same_org(full) and full not in visited:
                        comb = txt + " " + low
                        if re.search(r"质量年报|质量年度报告|质量报告|教学质量|年度报告|zlnb|zlbg|zlndbg|ndbg", comb):
                            q1.insert(0, full)
                        elif re.search(r"信息公开|政务公开|校务公开|人才培养|教育教学|质量监控|质量保障|质量管理|诊改|督导|评估|专题专栏|通知公告|学院公告|公示公告|教务处|xxgk|zwgk|rcpy|jyjx|ztzl|tzgg|jwc|jw\.", comb):
                            q1.append(full)
                    elif depth == 1 and _same_org(full) and full not in visited:
                        comb = txt + " " + low
                        if re.search(r"质量年报|质量年度报告|质量报告|年度报告|教学质量|人才培养质量|高职教育质量|zlnb|zlbg|zlndbg|ndbg|jxzl", comb):
                            q2.insert(0, full)
                        elif re.search(r"信息公开|公开目录|公开事项|教育教学|质量监控|通知公告|公示|公告|专题", comb):
                            q2.append(full)
                return True
            except Exception:
                return False

        # Phase 1: Hit derived CMS list pages & mined 2023 report pages FIRST!
        for ps in priority_seeds:
            if (time.monotonic() - t0) > cap_s or _have_both():
                break
            _scan(ps, depth=0)

        # Phase 2: Hit live homepage / xxgk if still missing 2024 or 2025
        ok_homes = 0
        for hs in home_seeds:
            if (time.monotonic() - t0) > cap_s or _have_both() or ok_homes >= 2:
                break
            if _scan(hs, depth=0):
                ok_homes += 1

        # Phase 3: Walk prioritized depth-1 & depth-2 navigation pages
        for u1 in list(dict.fromkeys(q1))[:9]:
            if (time.monotonic() - t0) > cap_s or _have_both():
                break
            _scan(u1, depth=1)
        for u2 in list(dict.fromkeys(q2))[:6]:
            if (time.monotonic() - t0) > cap_s or _have_both():
                break
            _scan(u2, depth=2)

        prev = disc.get(nm, {})
        return nm, {
            "uni_name_cn": nm,
            "uni_tier": u.get("uni_tier", prev.get("uni_tier", "")),
            "province": u.get("province", prev.get("province", "")),
            "root_domain": mined_hosts[0] if mined_hosts else reg_dom,
            "edu_crawled": True,
            "edu_crawled_v2": True,
            "edu_crawled_v3": True,
            "reports": list(found.values()),
        }

    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_crawl_v3, u) for u in todo]
        for fut in concurrent.futures.as_completed(futs):
            nm, payload = fut.result()
            disc[nm] = payload
            done += 1
            if done % 100 == 0 or done == len(todo):
                DISCOVERED_JSON.write_text(json.dumps(disc, ensure_ascii=False, indent=2), encoding="utf-8")
                c24 = sum(1 for v in disc.values() if any(r.get("cohort_year") == 2024 for r in v.get("reports", [])))
                c25 = sum(1 for v in disc.values() if any(r.get("cohort_year") == 2025 for r in v.get("reports", [])))
                union_c = sum(1 for v in disc.values() if v.get("reports"))
                tot = sum(len(v.get("reports", [])) for v in disc.values())
                print(f"  [voc-v3] {done}/{len(todo)} | total_urls={tot} | union_unis={union_c} | 2024_unis={c24} | 2025_unis={c25}", flush=True)


def _download_voc_pdf(s: requests.Session, pdf_url: str, dest: Path) -> tuple[bool, str, str, int, str]:
    try:
        t0 = time.monotonic()
        r = s.get(pdf_url, timeout=(5, 12), verify=False, stream=True)
        if r.status_code != 200:
            return False, "", "", 0, f"HTTP_{r.status_code}"
        buf = bytearray()
        for ch in r.iter_content(chunk_size=65536):
            buf.extend(ch)
            if len(buf) > 95 * 1024 * 1024:
                return False, "", "", len(buf), "TOO_LARGE"
            if (time.monotonic() - t0) > 22.0:
                return False, "", "", len(buf), "STREAM_TIMEOUT"
        raw = bytes(buf)
        if not raw.startswith(b"%PDF") and b"%PDF-" not in raw[:1024]:
            return False, "", "", len(raw), "NOT_PDF"
        sha = hashlib.sha256(raw).hexdigest()
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
        txt = ""
        try:
            txt = subprocess.check_output(["pdftotext", str(dest), "-"], stderr=subprocess.DEVNULL, timeout=20).decode("utf-8", "ignore")
        except Exception:
            txt = ""
        return True, sha, txt, len(raw), ""
    except Exception as e:
        return False, "", "", 0, str(e)[:80]


def _locate_voc_scorecard(txt: str) -> str:
    if not txt:
        return "1-4,-8--1"
    pages = txt.split("\x0c")
    n = len(pages)
    if n <= 10:
        return f"1-{n}"
    for i in range(n - 1, -1, -1):
        if "计分卡" in pages[i] or "毕业去向落实率" in pages[i]:
            p = i + 1
            return f"1-3,{max(1,p)}-{min(n,p+2)}"
    return "1-4,-8--1"


def stage_fetch(workers: int = 24) -> None:
    disc = json.loads(DISCOVERED_JSON.read_text(encoding="utf-8"))
    fetched: dict[str, Any] = {}
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                r = json.loads(ln)
                fetched[r["url"]] = r

    jobs: list[dict[str, Any]] = []
    for nm, rec in disc.items():
        for rep in rec.get("reports", []):
            u = rep["url"]
            if u in fetched and (fetched[u].get("status") == "ok" or fetched[u].get("error") != "no_pdf_link"):
                continue
            yr = rep.get("cohort_year")
            if yr not in (2024, 2025):
                continue
            jobs.append({
                "uni_name_cn": nm,
                "uni_tier": rec.get("uni_tier", "Vocational_College_Public"),
                "province": rec.get("province", ""),
                "url": u,
                "cohort_year": yr,
                "title": rep.get("title", ""),
                "is_pdf": rep.get("is_pdf", False),
                "via": rep.get("via", ""),
            })

    print(f"[Campaign C Fetch] Pending URLs={len(jobs)} (cached={len(fetched)})", flush=True)

    def _run_one(job: dict[str, Any]) -> dict[str, Any]:
        s = requests.Session()
        s.headers.update(HEADERS)
        nm = job["uni_name_cn"]
        url = job["url"]
        yr = int(job["cohort_year"])
        out = dict(job)
        out.update({
            "status": "error", "pdf_url": None, "local_pdf": None, "sha256": None,
            "pdf_bytes": 0, "text_len": 0, "page_hint": "1-4,-8--1", "needs_mineru": False,
            "metrics": {}, "extraction_mode": None, "error": None,
        })
        try:
            cand_pdfs: list[str] = []
            if job["is_pdf"] or url.lower().endswith(".pdf"):
                cand_pdfs.append(url)
            else:
                r = s.get(url, timeout=(4, 10), verify=False)
                if r.status_code != 200:
                    out["error"] = f"HTTP_{r.status_code}"
                    return out
                ct = (r.headers.get("Content-Type") or "").lower()
                if "pdf" in ct or r.content[:4] == b"%PDF":
                    cand_pdfs.append(r.url)
                else:
                    r.encoding = r.apparent_encoding or "utf-8"
                    html = r.text
                    soup = BeautifulSoup(html, "html.parser")
                    from urllib.parse import unquote
                    scored_pdfs: list[tuple[int, str]] = []

                    def _add_cand(raw_u: str, label: str = "") -> None:
                        if not raw_u:
                            return
                        u_clean = raw_u.replace("\\/", "/").strip()
                        # Unpack pdf.js / viewer.html?file=...pdf
                        m_f = re.search(r"[?&]file=([^&]+)", u_clean, re.I)
                        if m_f:
                            u_clean = unquote(m_f.group(1))
                        full_u = urljoin(r.url, u_clean)
                        low_u = full_u.lower()
                        if low_u.endswith((".jpg", ".png", ".gif", ".css", ".js", ".ico")):
                            return
                        # Score: prefer main school report over 企业年报/典型案例
                        prio = 0
                        if re.search(r"企业|案例|典型|贡献|附件\s*[2-9]", label):
                            prio += 10
                        if re.search(r"质量(?:年度)?报告|质量年报|202[45]", label + " " + low_u):
                            prio -= 3
                        if low_u.endswith(".pdf"):
                            prio -= 2
                        scored_pdfs.append((prio, full_u))

                    for a in soup.find_all("a", href=True):
                        h = a["href"].strip()
                        lbl = (a.get("title") or "") + " " + a.get_text(" ", strip=True)
                        hl = h.lower()
                        if ".pdf" in hl or "download.jsp" in hl or "downloadattachurl" in hl or "virtual_attach_file.vsb" in hl:
                            _add_cand(h, lbl)
                    for tag in soup.find_all(["iframe", "embed", "object"]):
                        src = (tag.get("src") or tag.get("data") or "").strip()
                        if ".pdf" in src.lower() or "virtual_attach_file.vsb" in src.lower() or "pdf" in src.lower():
                            _add_cand(src, "iframe")
                    for m_vsb in re.findall(r'showVsbpdfIframe\s*\(\s*["\']([^"\']+)["\']', html, re.I):
                        _add_cand(m_vsb, "vsb_pdf")
                    for m_ps in re.findall(r'pdfsrc\s*=\s*["\']([^"\']+)["\']', html, re.I):
                        _add_cand(m_ps, "pdfsrc")
                    for m_p in re.findall(
                        r'(?:https?://[^\s"\'<>\\]+\.pdf(?:\?[^\s"\'<>\\]*)?|/__local/[^\s"\'<>\\]+\.pdf|/_upload/[^\s"\'<>\\]+\.pdf|/upload[^\s"\'<>\\]+\.pdf|/static/upload/[^\s"\'<>\\]+\.pdf|/system/_content/download\.jsp[^\s"\'<>\\]+|/virtual_attach_file\.vsb[^\s"\'<>\\]+)',
                        html,
                        re.I,
                    ):
                        _add_cand(m_p, "regex")

                    scored_pdfs.sort(key=lambda x: x[0])
                    cand_pdfs = list(dict.fromkeys(u for _, u in scored_pdfs))
                    if not cand_pdfs:
                        # Try extracting metrics from official HTML directly
                        txt = soup.get_text("\n", strip=True)
                        mv = extract_vocational_metrics_v2(txt, index_year=yr)
                        if mv.get("dest_rate") is not None or mv.get("total_graduates") is not None:
                            out.update({
                                "status": "ok",
                                "sha256": hashlib.sha256(r.content).hexdigest(),
                                "text_len": len(txt),
                                "metrics": {k: mv.get(k) for k in ("total_graduates", "dest_rate", "monthly_income_rmb", "home_prov_emp_rate", "further_study_rate", "employer_satisfaction")},
                                "extraction_mode": "voc_edu_html",
                            })
                            return out
                        out["error"] = "no_pdf_link"
                        return out

            for cand in cand_pdfs[:3]:
                uhash = hashlib.md5(cand.encode("utf-8")).hexdigest()[:8]
                dest = PDF_DIR / str(yr) / f"{nm}_{yr}_{uhash}.pdf"
                ok, sha, txt, sz, err = _download_voc_pdf(s, cand, dest)
                if ok:
                    mv = extract_vocational_metrics_v2(txt, index_year=yr)
                    m_sub = {k: mv.get(k) for k in ("total_graduates", "dest_rate", "monthly_income_rmb", "home_prov_emp_rate", "further_study_rate", "employer_satisfaction")}
                    n_pg = max(1, txt.count("\x0c"))
                    cpp = len(txt.strip()) / n_pg
                    needs_m = (cpp < 200) or (m_sub["dest_rate"] is None) or (m_sub["monthly_income_rmb"] is None)
                    out.update({
                        "status": "ok",
                        "pdf_url": cand,
                        "local_pdf": str(dest.relative_to(ROOT)),
                        "sha256": sha,
                        "pdf_bytes": sz,
                        "text_len": len(txt),
                        "page_hint": _locate_voc_scorecard(txt) if cpp >= 200 else "1-4,-8--1",
                        "needs_mineru": needs_m,
                        "metrics": m_sub,
                        "extraction_mode": "voc_pdf_pdftotext" if cpp >= 200 else "voc_pdf_scanned_pending_mineru",
                    })
                    return out
                out["pdf_url"] = cand
                out["error"] = err
            return out
        except Exception as e:
            out["error"] = str(e)[:80]
            return out

    if jobs:
        done = ok_pdf = ok_html = need_m = 0
        with FETCHED_JSONL.open("a", encoding="utf-8") as fh:
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                futs = [ex.submit(_run_one, j) for j in jobs]
                for fut in concurrent.futures.as_completed(futs):
                    rec = fut.result()
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    fh.flush()
                    done += 1
                    if rec["status"] == "ok":
                        if rec["pdf_url"]:
                            ok_pdf += 1
                        else:
                            ok_html += 1
                        if rec["needs_mineru"]:
                            need_m += 1
                    if done % 25 == 0 or done == len(jobs):
                        print(f"  [voc-fetch] {done}/{len(jobs)} | PDFs={ok_pdf} | HTML={ok_html} | MinerU_Queue={need_m}", flush=True)


def stage_mineru_submit(batch_size: int = 40, max_batches: int = 8) -> None:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("MINERU_API_KEY missing!")
    done_urls: set[str] = set()
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_urls.add(json.loads(ln)["pdf_url"])
    pending: dict[str, Any] = json.loads(MINERU_PENDING_JSON.read_text(encoding="utf-8")) if MINERU_PENDING_JSON.exists() else {}
    for b in pending.values():
        for it in b.get("items", []):
            done_urls.add(it["pdf_url"])

    queue: list[dict[str, Any]] = []
    seen: set[str] = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            pdf_url = rec.get("pdf_url") or (rec.get("url") if str(rec.get("url", "")).lower().endswith(".pdf") else None)
            if not pdf_url or pdf_url in done_urls or pdf_url in seen:
                continue
            p_low = urlparse(pdf_url).path.lower()
            if p_low.endswith((".html", ".htm", ".php", ".aspx")) or "viewer.html" in p_low:
                continue
            if (rec.get("status") == "ok" and rec.get("needs_mineru")) or (rec.get("status") != "ok" and p_low.endswith(".pdf")):
                seen.add(pdf_url)
                rc = dict(rec)
                rc["pdf_url"] = pdf_url
                queue.append(rc)

    print(f"[Campaign C MinerU Submit] Queue={len(queue)} PDFs | batch_size={batch_size}", flush=True)
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {api_key}"}
    submitted = 0
    for start in range(0, len(queue), batch_size):
        if submitted >= max_batches:
            break
        chunk = queue[start : start + batch_size]
        files_p, items_m = [], []
        for rec in chunk:
            did = f"voc_{hashlib.md5(rec['pdf_url'].encode('utf-8')).hexdigest()[:12]}"
            files_p.append({"url": rec["pdf_url"], "data_id": did, "page_ranges": rec.get("page_hint") or "1-4,-8--1"})
            items_m.append({"data_id": did, "uni_name_cn": rec["uni_name_cn"], "cohort_year": rec["cohort_year"], "pdf_url": rec["pdf_url"]})
        r = requests.post(MINERU_V4_BATCH_POST, headers=headers, json={"files": files_p, "model_version": "vlm", "enable_table": True, "enable_formula": False}, timeout=30)
        js = r.json()
        if r.status_code == 200 and js.get("code") == 0:
            bid = js["data"]["batch_id"]
            pending[bid] = {"batch_id": bid, "submitted_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "items": items_m}
            MINERU_PENDING_JSON.write_text(json.dumps(pending, ensure_ascii=False, indent=2), encoding="utf-8")
            submitted += 1
            print(f"  [MinerU] Submitted batch {submitted}: {bid} ({len(chunk)} PDFs)", flush=True)
        else:
            print(f"  [MinerU ERR] {r.status_code} {js}", flush=True)
        if start + batch_size < len(queue) and submitted < max_batches:
            time.sleep(65)


def stage_mineru_harvest(wait_seconds: int = 120) -> None:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not MINERU_PENDING_JSON.exists():
        return
    pending = json.loads(MINERU_PENDING_JSON.read_text(encoding="utf-8"))
    if not pending:
        print("[Campaign C MinerU Harvest] 0 pending batches.", flush=True)
        return

    harvested_ids: set[str] = set()
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                r = json.loads(ln)
                if r.get("data_id"):
                    harvested_ids.add(r["data_id"])

    headers = {"Authorization": f"Bearer {api_key}"}
    deadline = time.time() + wait_seconds
    while pending:
        still_open = False
        new_any = False
        for bid in list(pending.keys()):
            binfo = pending[bid]
            meta_by_id = {it["data_id"]: it for it in binfo["items"]}
            r = requests.get(MINERU_V4_BATCH_GET.format(batch_id=bid), headers=headers, timeout=30)
            js = r.json()
            if r.status_code != 200 or js.get("code") != 0:
                still_open = True
                continue
            elist = js.get("data", {}).get("extract_result", [])
            states = defaultdict(int)
            for er in elist:
                states[er.get("state", "unknown")] += 1
            in_prog = sum(v for k, v in states.items() if k not in ("done", "failed"))

            # Incrementally harvest ALL newly finished (done or failed) items immediately!
            ready = [
                er for er in elist
                if er.get("state") in ("done", "failed") and er.get("data_id") not in harvested_ids
            ]
            print(f"  [Campaign C MinerU] batch {bid}: {dict(states)} | new_ready={len(ready)}", flush=True)

            if ready:
                def _dl(er: dict[str, Any]) -> dict[str, Any]:
                    meta = meta_by_id.get(er.get("data_id", ""), {})
                    out = dict(meta)
                    out["mineru_state"] = er.get("state")
                    zurl = er.get("full_zip_url")
                    if er.get("state") == "done" and zurl:
                        try:
                            zr = requests.get(zurl, timeout=45)
                            zf = zipfile.ZipFile(io.BytesIO(zr.content))
                            mdn = next((n for n in zf.namelist() if n.endswith("full.md")), None)
                            clean = mineru_md_to_clean_lines(zf.read(mdn).decode("utf-8", "ignore") if mdn else "")
                            mv = extract_vocational_metrics_v2(clean, index_year=int(meta.get("cohort_year") or 2024))
                            out["metrics"] = {k: mv.get(k) for k in ("total_graduates", "dest_rate", "monthly_income_rmb", "home_prov_emp_rate", "further_study_rate", "employer_satisfaction")}
                        except Exception:
                            out["metrics"] = {}
                    else:
                        out["metrics"] = {}
                    return out

                with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
                    res = list(ex.map(_dl, ready))
                with MINERU_RESULTS_JSONL.open("a", encoding="utf-8") as fh:
                    for h in res:
                        fh.write(json.dumps(h, ensure_ascii=False) + "\n")
                        if h.get("data_id"):
                            harvested_ids.add(h["data_id"])
                new_any = True
                ok_c = sum(1 for x in res if x.get("mineru_state") == "done")
                dr_c = sum(1 for x in res if (x.get("metrics") or {}).get("dest_rate") is not None)
                print(f"    -> Harvested {len(res)} items (done={ok_c}, dest_rate={dr_c})", flush=True)

            if in_prog == 0:
                del pending[bid]
                MINERU_PENDING_JSON.write_text(json.dumps(pending, ensure_ascii=False, indent=2), encoding="utf-8")
                print(f"  [Campaign C MinerU] CLOSED {bid}", flush=True)
            else:
                still_open = True
        if not pending or not still_open or time.time() >= deadline:
            break
        time.sleep(15 if new_any else 20)


def stage_export_and_merge() -> None:
    mineru_by_pdf: dict[str, dict[str, Any]] = {}
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                rec = json.loads(ln)
                if rec.get("mineru_state") == "done":
                    mineru_by_pdf[rec["pdf_url"]] = rec

    best: dict[tuple[str, int], dict[str, Any]] = {}
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            pdf_url = rec.get("pdf_url") or (rec.get("url") if str(rec.get("url", "")).lower().endswith(".pdf") else None)
            m = dict(rec.get("metrics") or {})
            mode = rec.get("extraction_mode") or "voc_pdf_pdftotext"
            if pdf_url and pdf_url in mineru_by_pdf:
                mm = mineru_by_pdf[pdf_url].get("metrics") or {}
                for k, v in mm.items():
                    if v is not None and (m.get(k) is None or "scanned" in mode):
                        m[k] = v
                mode = "voc_pdf_mineru_vlm"
            elif rec.get("status") != "ok":
                continue
            yr = int(rec["cohort_year"])
            nm = rec["uni_name_cn"]
            if m.get("dest_rate") is None and m.get("total_graduates") is None and m.get("monthly_income_rmb") is None:
                continue
            cand = {
                "uni_name_cn": nm,
                "uni_tier": rec.get("uni_tier", "Vocational_College_Public"),
                "province": norm_prov(rec.get("province", "")),
                "cohort_year": yr,
                "total_graduates": m.get("total_graduates"),
                "dest_rate": m.get("dest_rate"),
                "monthly_income_rmb": m.get("monthly_income_rmb"),
                "home_prov_emp_rate": m.get("home_prov_emp_rate"),
                "further_study_rate": m.get("further_study_rate"),
                "employer_satisfaction": m.get("employer_satisfaction"),
                "source_url": pdf_url or rec["url"],
                "local_pdf": rec.get("local_pdf"),
                "sha256": rec.get("sha256"),
                "extraction_mode": mode,
            }
            key = (nm, yr)
            score_c = sum(1 for k in ("dest_rate", "total_graduates", "monthly_income_rmb", "home_prov_emp_rate", "further_study_rate") if cand.get(k) is not None)
            if key not in best or score_c > best[key]["_score"]:
                cand["_score"] = score_c
                best[key] = cand

    rows = [{k: v for k, v in r.items() if k != "_score"} for r in sorted(best.values(), key=lambda x: (x["cohort_year"], x["uni_name_cn"]))]
    df = pd.DataFrame(rows)
    out_pq = OUT_DIR / "vocational_2024_2025_metrics.parquet"
    out_csv = OUT_DIR / "vocational_2024_2025_metrics.csv"
    df.to_parquet(out_pq, index=False)
    df.to_csv(out_csv, index=False, encoding="utf-8-sig")
    print(f"[Campaign C Export] Total Tier-1 rows={len(df)} | Unique unis={df['uni_name_cn'].nunique() if len(df) else 0}", flush=True)
    if len(df):
        for yr, g in df.groupby("cohort_year"):
            print(f"  {int(yr)}: {len(g)} rows | dest_rate={int(g['dest_rate'].notna().sum())} | grads={int(g['total_graduates'].notna().sum())} | income={int(g['monthly_income_rmb'].notna().sum())}", flush=True)

    # Merge into master panel with strict Tier-1 precedence & 0-1 proportion scaling
    if not len(df):
        return
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    def _prop(v: Any, lo: float = 0.15) -> float | None:
        if v is None or pd.isna(v):
            return None
        f = float(v)
        if f > 1.0:
            f = f / 100.0
        return round(f, 4) if lo <= f <= 1.0 else None

    added = upgraded = enriched = 0
    for rec in rows:
        u = rec["uni_name_cn"]
        yr = int(rec["cohort_year"])
        rm = reg_map.get(u, {})
        dr = _prop(rec.get("dest_rate"), 0.20)
        hp = _prop(rec.get("home_prov_emp_rate"), 0.05)
        fs = _prop(rec.get("further_study_rate"), 0.002)
        tg = int(rec["total_graduates"]) if pd.notna(rec.get("total_graduates")) and 30 <= float(rec["total_graduates"]) <= 35000 else None
        if dr is None and tg is None:
            continue
        new_r = {
            "uni_name_cn": u,
            "uni_tier": rm.get("uni_tier") or rec["uni_tier"],
            "province": norm_prov(rm.get("province") or rec["province"]),
            "cohort_year": yr,
            "total_graduates": tg,
            "dest_rate": dr,
            "further_study_rate": fs,
            "ba_further_study_rate": None,
            "direct_emp_rate": None,
            "flexible_emp_rate": None,
            "soe_emp_rate": None,
            "public_sector_rate": None,
            "home_prov_emp_rate": hp,
            "it_tech_ind_rate": None,
            "source_url": rec["source_url"],
            "sha256": rec.get("sha256"),
            "local_archive": rec.get("local_pdf"),
            "extraction_method": f"voc2425_{rec['extraction_mode']}",
        }
        key = (u, yr)
        if key not in by_key:
            by_key[key] = new_r
            added += 1
        else:
            cur = by_key[key]
            cur_m = (cur.get("extraction_method") or "").lower()
            if "gaokao_cn" in cur_m or "dxsbb" in cur_m or "eol_official" in cur_m:
                merged = dict(cur)
                merged["source_url"] = new_r["source_url"]
                merged["sha256"] = new_r["sha256"] or cur.get("sha256")
                merged["local_archive"] = new_r["local_archive"] or cur.get("local_archive")
                merged["extraction_method"] = new_r["extraction_method"]
                for col in ("total_graduates", "dest_rate", "further_study_rate", "home_prov_emp_rate"):
                    if new_r[col] is not None:
                        merged[col] = new_r[col]
                by_key[key] = merged
                upgraded += 1
            else:
                ch = False
                for col in ("total_graduates", "dest_rate", "further_study_rate", "home_prov_emp_rate"):
                    if cur.get(col) is None and new_r[col] is not None:
                        cur[col] = new_r[col]
                        ch = True
                if ch:
                    enriched += 1

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    out_df = pd.DataFrame(out_rows)
    out_df.to_parquet(PANEL_PQ, index=False)
    out_df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")
    print(f"[Campaign C Merge] +{added} new rows | {upgraded} Tier2->Tier1 upgrades | {enriched} enriched | Panel total={len(out_rows)}", flush=True)


def stage_archive_gdrive() -> None:
    zip_dir = OUT_DIR / "gdrive_zips"
    zip_dir.mkdir(parents=True, exist_ok=True)
    for yr, folder_id in [(2024, GDRIVE_VOC_2024_ID), (2025, GDRIVE_VOC_2025_ID)]:
        ydir = PDF_DIR / str(yr)
        if not ydir.exists():
            continue
        pdfs = sorted(ydir.glob("*.pdf"))
        if not pdfs:
            continue
        part = 1
        cur_sz = 0
        cur_f: list[Path] = []
        zips: list[Path] = []

        def _flush() -> None:
            nonlocal part, cur_sz, cur_f
            if not cur_f:
                return
            zp = zip_dir / f"Vocational_Quality_{yr}_part{part:02d}.zip"
            with zipfile.ZipFile(zp, "w", compression=zipfile.ZIP_STORED) as zf:
                for p in cur_f:
                    zf.write(p, arcname=p.name)
            zips.append(zp)
            print(f"  [ZIP] {zp.name}: {len(cur_f)} PDFs ({zp.stat().st_size/1e6:.1f} MB)", flush=True)
            part += 1
            cur_sz = 0
            cur_f = []

        for p in pdfs:
            sz = p.stat().st_size
            if cur_f and cur_sz + sz > 450 * 1024 * 1024:
                _flush()
            cur_f.append(p)
            cur_sz += sz
        _flush()

        for zp in zips:
            for att in range(3):
                res = subprocess.run(["gdrive", "mutate", "upload", str(zp), "--parent", folder_id])
                if res.returncode == 0:
                    break
                time.sleep(8)
            else:
                raise RuntimeError(f"Failed to upload {zp.name} after 3 attempts")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["discover", "discover-v3", "fetch", "mineru-submit", "mineru-harvest", "export-merge", "archive-gdrive"], required=True)
    ap.add_argument("--workers", type=int, default=45)
    ap.add_argument("--batch-size", type=int, default=40)
    ap.add_argument("--max-batches", type=int, default=8)
    ap.add_argument("--wait-seconds", type=int, default=120)
    ap.add_argument("--retry-empty", action="store_true")
    args = ap.parse_args()

    if args.stage == "discover":
        stage_discover(workers=args.workers, retry_empty=args.retry_empty)
    elif args.stage == "discover-v3":
        stage_discover_v3(workers=args.workers)
    elif args.stage == "fetch":
        stage_fetch(workers=args.workers)
    elif args.stage == "mineru-submit":
        stage_mineru_submit(batch_size=args.batch_size, max_batches=args.max_batches)
    elif args.stage == "mineru-harvest":
        stage_mineru_harvest(wait_seconds=args.wait_seconds)
    elif args.stage == "export-merge":
        stage_export_and_merge()
    elif args.stage == "archive-gdrive":
        stage_archive_gdrive()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
