#!/usr/bin/env python3
"""
harvest_undergrad_quality_reports.py
====================================
Nationwide harvesting, MinerU v4 Cloud VLM parsing, and Google Drive archiving pipeline
for Chinese Undergraduate Teaching Quality Annual Reports (《本科教学质量报告》, 2017-2018
through 2024-2025 academic years -> cohort_year 2018-2025).

Supports `--tier elite` (141 985/211/Double-First-Class universities, Campaign B-1)
and `--tier all-undergrad` (all 1,276 undergraduate institutions, Campaign B-2).

Architecture (100% Real, Zero-Fabrication, MinerU-First PDF Policy):
  Stage 1 (`discover`):
    - Channel A: Parses `data/undergrad_quality/dxsbb_list815_index.json` (139/141 elite,
      1,218/1,276 undergrads) to collect every officially cited `.edu.cn` report URL AND
      derives parent `xxgk` / `jwc` archive list URLs. Also records verbatim secondary
      excerpts strictly labeled as `tier2_dxsbb_verbatim` fallback.
    - Channel B: Lean 25-thread `.edu.cn` crawler (`timeout=(3, 6)`) visiting derived
      parent list pages + smart `xxgk` / `gk` / `jwc` portals to locate ALL 2018-2025
      《本科教学质量报告》 PDFs and official `.edu.cn` HTML pages (including 2024-2025!).
  Stage 2 (`fetch`):
    - Downloads official `.edu.cn` HTML pages (following embedded `.pdf` / attachment links)
      and verifies `%PDF` headers + SHA-256 hashes.
    - Runs `pdftotext` for initial fulltext + pinpointing `毕业生`/`落实率`/`深造率`/`附表` pages.
  Stage 3 (`mineru-submit` / `mineru-harvest`):
    - Submits ALL scanned PDFs and ALL PDFs missing key metrics (`dest_rate`, `total_graduates`,
      or `ba_further_study_rate`) to MinerU Official v4 Direct URL Cloud Batch API
      (`https://mineru.net/api/v4/extract/task/batch`, `model_version="vlm"`, `<= 45` files/batch,
      `64s` spacing, persisted in `data/undergrad_quality/state/mineru_pending_batches.json`).
    - Harvests completed MinerU Markdown, normalizes HTML tables cleanly, and re-extracts metrics.
  Stage 4 (`export` / `archive-gdrive` / `merge`):
    - Exports `data/undergrad_quality/undergrad_quality_reports_2018_2025.parquet` & `.csv`.
    - Archives lossless `ZIP_STORED` raw PDF bundles to Google Drive folder
      `1jbm1pTAS46uQtP85yKvybcj6PD1jiLlN` (`全国普通高校本科教学质量报告_2018-2025_全库原件`).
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
OUT_DIR = ROOT / "data" / "undergrad_quality"
STATE_DIR = OUT_DIR / "state"
PDF_DIR = OUT_DIR / "raw_pdfs"
OUT_DIR.mkdir(parents=True, exist_ok=True)
STATE_DIR.mkdir(parents=True, exist_ok=True)
PDF_DIR.mkdir(parents=True, exist_ok=True)

REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
DXSBB_INDEX_JSON = OUT_DIR / "dxsbb_list815_index.json"
DXSBB_PARSED_JSON = STATE_DIR / "dxsbb_parsed.json"
DISCOVERED_URLS_JSON = STATE_DIR / "discovered_edu_reports.json"
FETCHED_JSONL = STATE_DIR / "fetched_reports.jsonl"
MINERU_PENDING_JSON = STATE_DIR / "mineru_pending_batches.json"
MINERU_RESULTS_JSONL = STATE_DIR / "mineru_results.jsonl"

GDRIVE_UNDERGRAD_FOLDER_ID = "1jbm1pTAS46uQtP85yKvybcj6PD1jiLlN"
MINERU_V4_BATCH_POST = "https://mineru.net/api/v4/extract/task/batch"
MINERU_V4_BATCH_GET = "https://mineru.net/api/v4/extract-results/batch/{batch_id}"

ELITE_TIERS = {
    "985_DoubleFirstClass_A",
    "985_DoubleFirstClass_B",
    "211_DoubleFirstClass",
    "211_DoubleFirstClass_Eng",
    "DoubleFirstClass",
}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}

# Known direct high-yield official xxgk/jwc portals for top universities (including the 2 missed by dxsbb)
SEED_EXTRA_PORTALS: dict[str, list[str]] = {
    "中国科学院大学": [
        "https://www.ucas.ac.cn/xxgk1/sx/bkjxzlbg/index.htm",
        "https://xxgk.ucas.ac.cn/index.php/xxgk/jxxx",
        "https://xxgk.ucas.ac.cn/",
    ],
    "华中师范大学": [
        "http://xxgk.ccnu.edu.cn/gkml/jxxx/bkjxzlbg.htm",
        "https://xxgk.ccnu.edu.cn/",
        "https://jwc.ccnu.edu.cn/",
    ],
    "北京大学": ["https://dean.pku.edu.cn/web/openinfo.php", "https://xxgk.pku.edu.cn/"],
    "清华大学": ["https://www.tsinghua.edu.cn/jwc/info/1068/1274.htm", "https://xxgk.tsinghua.edu.cn/"],
    "复旦大学": ["https://xxgk.fudan.edu.cn/bkjxzlbg_12643/list.htm"],
    "上海交通大学": ["https://gk.sjtu.edu.cn/phone/list/bkjxzlbg", "https://gk.sjtu.edu.cn/"],
    "华东师范大学": ["https://xxgk.ecnu.edu.cn/11842/list.htm", "https://xxgk.ecnu.edu.cn/11889/list.htm"],
    "浙江大学": ["https://www.zju.edu.cn/xxgk/1685/list.htm", "https://xxgk.zju.edu.cn/"],
    "南京大学": ["https://xxgk.nju.edu.cn/b3/3b/c16401a832315/page.htm", "https://xxgk.nju.edu.cn/"],
    "中国科学技术大学": ["https://xxgk.ustc.edu.cn/", "https://www.teach.ustc.edu.cn/"],
    "中国人民大学": ["https://xxgk.ruc.edu.cn/"],
    "武汉大学": ["https://xxgk.whu.edu.cn/"],
    "华中科技大学": ["http://xxgk.hust.edu.cn/mlqd1/jxzl.htm"],
    "中山大学": ["https://xxgk.sysu.edu.cn/"],
    "四川大学": ["https://xxgk.scu.edu.cn/info/1115/6503.htm", "https://xxgk.scu.edu.cn/"],
    "重庆大学": ["https://gongkai.cqu.edu.cn/info/1239/4784.htm"],
    "电子科技大学": ["https://xxgkw.uestc.edu.cn/xxgkml/jxzlxx/bkjxzlbg.htm"],
    "西北工业大学": ["https://xxgk.nwpu.edu.cn/gksx/jxzlxx/bkjxzlbg.htm", "https://xxgk.nwpu.edu.cn/gksx/jxzlxx/gxbysjyzlndbg.htm"],
    "东北大学": ["http://tqme.neu.edu.cn/7619/list.htm"],
    "东南大学": ["https://xxgk.seu.edu.cn/bkjxzlbg/list.htm"],
    "厦门大学": ["https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm", "https://gk.xmu.edu.cn/"],
    "南开大学": ["https://xxgk.nankai.edu.cn/zxgkxx/list.htm", "https://xxgk.nankai.edu.cn/2927/list.htm"],
    "中国地质大学（北京）": ["https://jwc.cugb.edu.cn/zlpj/zlbg/"],
    "华东理工大学": ["https://shpg.ecust.edu.cn/2026/0813/c13989a192727/page.htm", "https://jwc.ecust.edu.cn/3948/list.htm"],
}


def norm_name(s: str) -> str:
    return re.sub(r"\s+", "", (s or "").strip()).replace("(", "（").replace(")", "）")


def load_targets(tier: str) -> list[dict[str, Any]]:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    if tier == "elite":
        return [u for u in reg if u.get("uni_tier") in ELITE_TIERS]
    if tier == "regular":
        return [u for u in reg if u.get("level") == "本科" and u.get("uni_tier") not in ELITE_TIERS]
    return [u for u in reg if u.get("level") == "本科"]


def infer_cohort_year(text: str, url: str = "") -> int | None:
    """
    Maps academic year to graduating cohort year:
      - '2024-2025学年' / '2024—2025' -> 2025
      - '2024届' / '2024年度本科教学质量报告' -> 2024
    """
    combo = f"{text} {url}"
    # 1. Academic year span: 2024-2025 / 2024—2025 / 2024～2025 / 2024至2025
    m = re.search(r"(201[6-9]|202[0-5])\s*[-—–~～至/]\s*(201[7-9]|202[0-6])", combo)
    if m:
        y1, y2 = int(m.group(1)), int(m.group(2))
        if y2 == y1 + 1 and 2018 <= y2 <= 2026:
            return y2
    # Short academic year span: 2024-25
    m2 = re.search(r"(201[6-9]|202[0-5])\s*[-—–]\s*(\d{2})(?!\d)", combo)
    if m2:
        y1 = int(m2.group(1))
        y2 = 2000 + int(m2.group(2))
        if y2 == y1 + 1 and 2018 <= y2 <= 2026:
            return y2
    # 2. Explicit cohort: 2024届
    m3 = re.search(r"(201[89]|202[0-6])\s*届", text)
    if m3:
        return int(m3.group(1))
    # 3. Single year with report keyword: 2024年(度)?(本科)?教学质量报告 / 就业质量
    m4 = re.search(r"(201[89]|202[0-6])\s*年(?:度)?[^\n]{0,12}(?:质量报告|就业质量)", text)
    if m4:
        return int(m4.group(1))
    return None


def derive_parent_list_urls(cited_url: str) -> list[str]:
    """Given an official article URL, derives likely parent category/list URLs on the same host."""
    out: list[str] = []
    try:
        p = urlparse(cited_url)
        if not p.scheme or not p.netloc:
            return []
        base = f"{p.scheme}://{p.netloc}"
        path = p.path or "/"
        # Pattern 1: Sudy CMS /2024/1205/c12643a99999/page.htm -> /12643/list.htm
        m = re.search(r"/c(\d+)a\d+/page\.htm", path, re.I)
        if m:
            out.append(f"{base}/{m.group(1)}/list.htm")
        # Pattern 2: /info/1033/4337.htm -> root + /xxgk/
        if "/info/" in path:
            out.append(base + "/")
        # Pattern 3: /index.php?classid=4549&newsid=... -> strip newsid
        if "classid=" in p.query:
            cm = re.search(r"classid=(\d+)", p.query)
            if cm:
                out.append(f"{base}{path}?classid={cm.group(1)}")
        # Pattern 4: parent directory of path
        parts = [x for x in path.split("/") if x]
        if len(parts) >= 2:
            out.append(f"{base}/{'/'.join(parts[:-1])}/")
        out.append(base + "/")
    except Exception:
        pass
    return list(dict.fromkeys(out))


def mineru_md_to_clean_lines(md: str) -> str:
    if not md:
        return ""
    txt = md
    txt = re.sub(r"</tr\s*>", "\n", txt, flags=re.I)
    txt = re.sub(r"</t[dh]\s*>", "  ", txt, flags=re.I)
    txt = re.sub(r"<br\s*/?>", " ", txt, flags=re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = re.sub(r"[|*#`>]", " ", txt)
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in txt.splitlines()]
    return "\n".join(ln for ln in lines if ln)


def extract_undergrad_metrics(text: str, cohort_year: int | None = None) -> dict[str, Any]:
    """
    Precision extractor for 《本科教学质量报告》 & 《毕业生就业质量年度报告》.
    Strictly parses verified figures with explicit plausibility guards (0% < rate <= 100%).
    """
    res: dict[str, Any] = {
        "total_graduates": None,
        "dest_rate": None,
        "ba_further_study_rate": None,
        "domestic_grad_rate": None,
        "abroad_rate": None,
        "home_prov_emp_rate": None,
        "employer_satisfaction": None,
        "grad_rate": None,
        "degree_rate": None,
        "major_added_count": None,
        "major_revoked_count": None,
        "ai_major_mentioned": False,
    }
    if not text or len(text) < 20:
        return res

    # Normalize fullwidth numbers/percent & compact spaces within lines
    clean = text.replace("％", "%").replace("，", ",").replace("。", "。")
    clean = re.sub(r"[ \t]+", " ", clean)

    def _pct(val_str: str, lo: float = 1.0, hi: float = 100.0) -> float | None:
        try:
            v = float(val_str)
            return round(v, 4) if lo <= v <= hi else None
        except Exception:
            return None

    def _int_num(val_str: str, lo: int = 30, hi: int = 30000) -> int | None:
        try:
            v = int(val_str.replace(",", ""))
            return v if lo <= v <= hi else None
        except Exception:
            return None

    # 1. Total undergrad graduates (应届本科毕业生总数 / 共计 XXXX 人)
    grad_pats = [
        r"(?:应届)?本科毕业生(?:共计|总人数|总数|人数|共)?(?:为|有|达|达到)?\s*([1-9]\d{1,4}(?:,\d{3})?)\s*(?:人|名)",
        r"20\d{2}\s*届(?:应届)?本科(?:毕业)?生(?:共计|总计|共|人数)?(?:为|有)?\s*([1-9]\d{1,4}(?:,\d{3})?)\s*(?:人|名)",
        r"实际毕业(?:人数)?(?:为)?\s*([1-9]\d{1,4}(?:,\d{3})?)\s*(?:人|名)",
        r"毕业生(?:总数|总人数|共计)(?:为|达)?\s*([1-9]\d{1,4}(?:,\d{3})?)\s*(?:人|名)",
    ]
    for pat in grad_pats:
        m = re.search(pat, clean)
        if m:
            n = _int_num(m.group(1))
            if n:
                res["total_graduates"] = n
                break

    # 2. Destination / Employment rate (毕业去向落实率 / 总体就业率 / 初次就业率)
    dest_pats = [
        r"(?:本科(?:毕业)?生|应届本科毕业生|总体|年终|初次)?毕业去向落实率(?:（[^）]{0,20}）)?(?:为|达|达到|达到了|高达|约|是)?\s*(\d{2}(?:\.\d{1,2})?)\s*%",
        r"(?:应届)?本科(?:毕业)?生(?:总体|年终|初次|毕业)?就业率(?:为|达|达到|高达|是)?\s*(\d{2}(?:\.\d{1,2})?)\s*%",
        r"(?:总体|年终|初次)就业率(?:为|达|达到|高达|是)?\s*(\d{2}(?:\.\d{1,2})?)\s*%",
        r"就业率(?:为|达|达到|高达)\s*(\d{2}(?:\.\d{1,2})?)\s*%",
        r"毕业去向落实率\s+(\d{2}(?:\.\d{1,2})?)\s*%?",
    ]
    for pat in dest_pats:
        for m in re.finditer(pat, clean):
            # Guard against "毕业率" / "学位授予率" / "满意度" bleeding into match
            ctx_pre = clean[max(0, m.start() - 20):m.start()]
            if any(bad in ctx_pre for bad in ["研究生", "硕士", "博士", "专科"]):
                if "本科" not in m.group(0):
                    continue
            v = _pct(m.group(1), lo=15.0, hi=100.0)
            if v is not None:
                res["dest_rate"] = v
                break
        if res["dest_rate"] is not None:
            break

    # 3. Further study rate (深造率 / 升学率)
    fs_pats = [
        r"(?:本科(?:毕业)?生)?(?:总体|总)?深造率(?:为|达|达到|约|是)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*%",
        r"(?:升学|深造)(?:出国[（(]出?境[）)])?率(?:为|达|达到|约|是)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*%",
        r"(?:继续)?深造(?:人数)?[^。；\n]{0,25}(?:占|占比|比例为|占毕业生总数的)\s*(\d{1,2}(?:\.\d{1,2})?)\s*%",
        r"升学\s*\d+\s*人[^。；\n]{0,15}(?:占|占比)\s*(\d{1,2}(?:\.\d{1,2})?)\s*%",
    ]
    for pat in fs_pats:
        m = re.search(pat, clean)
        if m:
            v = _pct(m.group(1), lo=0.2, hi=95.0)
            if v is not None:
                res["ba_further_study_rate"] = v
                break

    # 4. Domestic graduate study rate & abroad rate
    m_dom = re.search(
        r"(?:国内(?:升学|读研|深造|考研)(?:率|占比|比例)(?:为|达)?|国内升学[^。；\n]{0,18}占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*%",
        clean,
    )
    if m_dom:
        res["domestic_grad_rate"] = _pct(m_dom.group(1), lo=0.1, hi=90.0)

    m_abr = re.search(
        r"(?:出国[（(]境[）)]?(?:深造|留学|升学)?(?:率|占比|比例)(?:为|达)?|出国[（(]境[）)]?(?:留学|深造)[^。；\n]{0,18}占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*%",
        clean,
    )
    if m_abr:
        res["abroad_rate"] = _pct(m_abr.group(1), lo=0.05, hi=70.0)

    # If total further_study missing but domestic + abroad both exist, compute sum cleanly
    if res["ba_further_study_rate"] is None and res["domestic_grad_rate"] is not None:
        tot_fs = res["domestic_grad_rate"] + (res["abroad_rate"] or 0.0)
        if 0.2 <= tot_fs <= 95.0:
            res["ba_further_study_rate"] = round(tot_fs, 4)

    # 5. Employer satisfaction (用人单位总体满意度)
    m_sat = re.search(
        r"用人单位[^。；\n]{0,30}满意度(?:为|达|达到|高达|在)?\s*(\d{2}(?:\.\d{1,2})?)\s*%",
        clean,
    )
    if m_sat:
        res["employer_satisfaction"] = _pct(m_sat.group(1), lo=50.0, hi=100.0)

    # 6. Home province employment rate
    m_hp = re.search(
        r"(?:留[京津沪渝冀晋蒙辽吉黑苏浙皖闽赣鲁豫鄂湘粤桂琼川贵云藏陕甘青宁新]|省内就业|区内就业|本地就业|留在[本省市区])[^。；\n]{0,25}(?:占比|比例|率)(?:为|达)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*%",
        clean,
    )
    if m_hp:
        res["home_prov_emp_rate"] = _pct(m_hp.group(1), lo=5.0, hi=100.0)

    # 7. Graduation & Degree award rates
    m_gr = re.search(r"(?:应届本科生|本科)?(?:首次)?毕业率(?:为|达|达到)?\s*(\d{2}(?:\.\d{1,2})?)\s*%", clean)
    if m_gr:
        res["grad_rate"] = _pct(m_gr.group(1), lo=60.0, hi=100.0)
    m_dg = re.search(r"学位授予率(?:为|达|达到)?\s*(\d{2}(?:\.\d{1,2})?)\s*%", clean)
    if m_dg:
        res["degree_rate"] = _pct(m_dg.group(1), lo=60.0, hi=100.0)

    # 8. AI-era major restructuring signals
    m_add = re.search(r"新增[^。；\n]{0,12}(\d{1,2})\s*个(?:本科)?专业", clean)
    if m_add:
        res["major_added_count"] = int(m_add.group(1))
    m_rev = re.search(r"(?:撤销|停招)[^。；\n]{0,12}(\d{1,2})\s*个(?:本科)?专业", clean)
    if m_rev:
        res["major_revoked_count"] = int(m_rev.group(1))
    res["ai_major_mentioned"] = bool(re.search(r"人工智能|大模型|智能科学|AI赋能|智慧课程", clean))

    return res


def parse_dxsbb_sections(text: str) -> list[dict[str, Any]]:
    """Parses structured year-by-year sections on a dxsbb.com school page."""
    rows: list[dict[str, Any]] = []
    # Split by headings like "1、2024届..." or "一、2024届..." or "2024届..."
    parts = re.split(r"(?=(?:[1-9一二三四五六七八九]、\s*)?20(?:1[89]|2[0-6])\s*届)", text)
    for chunk in parts:
        m_yr = re.match(r"^(?:[1-9一二三四五六七八九]、\s*)?(20(?:1[89]|2[0-6]))\s*届", chunk.strip())
        if not m_yr:
            continue
        yr = int(m_yr.group(1))
        # Guard: skip chunks talking about other unrelated schools
        snippet = chunk[:2500]
        cited = re.findall(r"https?://[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+", snippet)
        cited = [c.rstrip(".,;)。，；") for c in cited if "dxsbb.com" not in c]
        metrics = extract_undergrad_metrics(snippet, cohort_year=yr)
        if metrics["dest_rate"] is not None or cited:
            rows.append({
                "cohort_year": yr,
                "cited_urls": list(dict.fromkeys(cited)),
                "metrics": metrics,
                "excerpt": snippet[:500],
            })
    return rows


def stage_discover(tier: str, workers_dxsbb: int = 10, workers_edu: int = 40) -> None:
    targets = load_targets(tier)
    print(f"[Discover] Tier={tier} | Targets={len(targets)}", flush=True)

    # Load dxsbb index
    dxsbb_idx = json.loads(DXSBB_INDEX_JSON.read_text(encoding="utf-8")) if DXSBB_INDEX_JSON.exists() else []
    dxsbb_by_name = {norm_name(it["uni_raw"]): it for it in dxsbb_idx}

    # Load existing dxsbb cache
    dxsbb_cache: dict[str, Any] = {}
    if DXSBB_PARSED_JSON.exists():
        dxsbb_cache = json.loads(DXSBB_PARSED_JSON.read_text(encoding="utf-8"))

    # Step 1A: Fetch missing dxsbb pages cleanly with incremental checkpoints
    need_dxsbb = []
    for u in targets:
        nm = u["uni_name_cn"]
        if nm in dxsbb_cache and not dxsbb_cache[nm].get("error"):
            continue
        hit = dxsbb_by_name.get(norm_name(nm))
        if hit:
            need_dxsbb.append((nm, hit["url"], hit.get("date", "")))

    print(f"[Discover 1A] dxsbb pages to fetch: {len(need_dxsbb)} (cached={len(dxsbb_cache)})", flush=True)

    def _fetch_one_dxsbb(item: tuple[str, str, str]) -> tuple[str, dict[str, Any]]:
        nm, url, dt = item
        s = requests.Session()
        s.headers.update(HEADERS)
        for attempt in range(2):
            try:
                r = s.get(url, timeout=(3.5, 7))
                if r.status_code == 200 and len(r.content) > 2500:
                    r.encoding = r.apparent_encoding or "utf-8"
                    soup = BeautifulSoup(r.text, "html.parser")
                    main = soup.find("div", class_=re.compile(r"content|article|news_con", re.I)) or soup
                    txt = main.get_text("\n", strip=True)
                    cited_all = re.findall(r"https?://[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+", txt)
                    cited_all = [c.rstrip(".,;)。，；") for c in cited_all if "dxsbb.com" not in c]
                    for a in main.find_all("a", href=True):
                        h = a["href"].strip()
                        if h.startswith("http") and "dxsbb.com" not in h:
                            cited_all.append(h)
                    sections = parse_dxsbb_sections(txt)
                    return nm, {
                        "uni_name_cn": nm,
                        "dxsbb_url": url,
                        "date": dt,
                        "cited_urls": list(dict.fromkeys(cited_all)),
                        "sections": sections,
                    }
            except Exception:
                time.sleep(0.25 * (attempt + 1))
        return nm, {"uni_name_cn": nm, "dxsbb_url": url, "error": "fetch_failed", "cited_urls": [], "sections": []}

    if need_dxsbb:
        done = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers_dxsbb) as ex:
            futs = [ex.submit(_fetch_one_dxsbb, it) for it in need_dxsbb]
            for fut in concurrent.futures.as_completed(futs):
                nm, payload = fut.result()
                dxsbb_cache[nm] = payload
                done += 1
                if done % 50 == 0 or done == len(need_dxsbb):
                    DXSBB_PARSED_JSON.write_text(json.dumps(dxsbb_cache, ensure_ascii=False, indent=2), encoding="utf-8")
                    ok_sec = sum(1 for v in dxsbb_cache.values() if v.get("sections"))
                    print(f"  [dxsbb] {done}/{len(need_dxsbb)} fetched | unis_with_sections={ok_sec}", flush=True)

    # Step 1B: Direct .edu.cn multi-year quality report portal discovery (strict 8s budget/uni)
    disc_cache: dict[str, Any] = {}
    if DISCOVERED_URLS_JSON.exists():
        disc_cache = json.loads(DISCOVERED_URLS_JSON.read_text(encoding="utf-8"))

    target_objs = [u for u in targets if u["uni_name_cn"] not in disc_cache]
    print(f"[Discover 1B] Direct .edu.cn crawl targets: {len(target_objs)} (cached={len(disc_cache)})", flush=True)

    def _discover_one_edu(u: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        t0 = time.monotonic()
        nm = u["uni_name_cn"]
        dom = (u.get("root_domain") or "").strip().lower()
        s = requests.Session()
        s.headers.update(HEADERS)

        found_reports: dict[str, dict[str, Any]] = {}
        list_seeds: list[str] = []

        drec = dxsbb_cache.get(nm, {})
        for sec in drec.get("sections", []):
            yr = sec.get("cohort_year")
            for cu in sec.get("cited_urls", []):
                if any(bad in cu.lower() for bad in ["mp.weixin.qq.com", "dxsbb.com", "baidu.com"]):
                    continue
                found_reports[cu] = {
                    "url": cu,
                    "cohort_year": yr,
                    "title": f"dxsbb_cited_{yr}",
                    "via": "dxsbb_cited",
                    "is_pdf": cu.lower().endswith(".pdf"),
                }
                for p_url in derive_parent_list_urls(cu):
                    if dom and dom in p_url.lower():
                        list_seeds.append(p_url)

        for extra in SEED_EXTRA_PORTALS.get(nm, []):
            list_seeds.append(extra)
        if dom:
            list_seeds.extend([
                f"https://xxgk.{dom}/",
                f"http://xxgk.{dom}/",
                f"https://jwc.{dom}/",
            ])
        list_seeds = list(dict.fromkeys(list_seeds))[:4]

        visited: set[str] = set()
        queue_lvl2: list[str] = []

        def _scan_page(page_url: str, depth: int) -> None:
            if page_url in visited or len(visited) >= 6 or (time.monotonic() - t0) > 8.0:
                return
            visited.add(page_url)
            try:
                r = s.get(page_url, timeout=(2.0, 3.8), verify=False)
                if r.status_code != 200:
                    return
                ct = (r.headers.get("Content-Type") or "").lower()
                if "pdf" in ct or r.content[:4] == b"%PDF":
                    yr = infer_cohort_year(page_url, page_url)
                    found_reports[r.url] = {
                        "url": r.url,
                        "cohort_year": yr,
                        "title": os.path.basename(urlparse(r.url).path),
                        "via": "direct_pdf",
                        "is_pdf": True,
                    }
                    return
                r.encoding = r.apparent_encoding or "utf-8"
                soup = BeautifulSoup(r.text, "html.parser")
                for a in soup.find_all("a", href=True):
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    full = urljoin(r.url, href)
                    txt = a.get_text(" ", strip=True)
                    low_full = full.lower()
                    is_qr_txt = bool(re.search(r"本科教学质量|教学质量年度?报告|毕业生就业质量", txt))
                    is_qr_url = bool(re.search(r"bkjxzlbg|jxzlbg|zlbg|jyzl", low_full))
                    yr = infer_cohort_year(txt, full)
                    if is_qr_txt and (yr is not None or low_full.endswith(".pdf") or "download" in low_full):
                        if not re.search(r"信息公开|艺术教育|体育工作|研究生|高职|中职", txt):
                            found_reports[full] = {
                                "url": full,
                                "cohort_year": yr,
                                "title": txt[:120],
                                "via": f"edu_crawl_d{depth}",
                                "is_pdf": low_full.endswith(".pdf") or "download.jsp" in low_full,
                            }
                    elif depth == 0 and (is_qr_txt or is_qr_url or re.search(r"教学质量|质量报告|信息公开目录", txt)):
                        if not dom or dom in low_full:
                            if full not in visited and full not in queue_lvl2:
                                queue_lvl2.append(full)
            except Exception:
                return

        for seed in list_seeds:
            if (time.monotonic() - t0) > 8.0:
                break
            _scan_page(seed, depth=0)
            yrs_now = {v["cohort_year"] for v in found_reports.values() if v.get("cohort_year")}
            if len(yrs_now) >= 5 and (2025 in yrs_now or 2024 in yrs_now):
                break
        for q2 in queue_lvl2[:3]:
            if (time.monotonic() - t0) > 8.0:
                break
            _scan_page(q2, depth=1)

        return nm, {
            "uni_name_cn": nm,
            "uni_tier": u.get("uni_tier", ""),
            "province": u.get("province", ""),
            "root_domain": dom,
            "reports": list(found_reports.values()),
            "visited_count": len(visited),
        }

    if target_objs:
        done = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers_edu) as ex:
            futs = [ex.submit(_discover_one_edu, u) for u in target_objs]
            for fut in concurrent.futures.as_completed(futs):
                nm, payload = fut.result()
                disc_cache[nm] = payload
                done += 1
                if done % 50 == 0 or done == len(target_objs):
                    DISCOVERED_URLS_JSON.write_text(json.dumps(disc_cache, ensure_ascii=False, indent=2), encoding="utf-8")
                    tot_r = sum(len(v["reports"]) for v in disc_cache.values())
                    print(f"  [edu-crawl] {done}/{len(target_objs)} unis | total discovered report URLs={tot_r}", flush=True)

    # Print summary matrix
    yr_unis: dict[int, set[str]] = defaultdict(set)
    t_names = {u["uni_name_cn"] for u in targets}
    unis_with_any = 0
    for nm in t_names:
        rec = disc_cache.get(nm, {})
        reps = rec.get("reports", [])
        if reps:
            unis_with_any += 1
        for rep in reps:
            y = rep.get("cohort_year")
            if y and 2018 <= int(y) <= 2025:
                yr_unis[int(y)].add(nm)
    print(f"\n[Discover Summary | Tier={tier}] Unis with >=1 official URL: {unis_with_any}/{len(t_names)}", flush=True)
    for y in range(2018, 2026):
        print(f"  cohort_year={y}: {len(yr_unis[y]):3d}/{len(t_names)} unis", flush=True)


def _download_pdf_and_pdftotext(
    s: requests.Session, pdf_url: str, dest_path: Path
) -> tuple[bool, str, str, int, str]:
    """Downloads PDF with strict 22s wall-clock cap, verifies %PDF, computes SHA-256, runs pdftotext."""
    try:
        t0 = time.monotonic()
        r = s.get(pdf_url, timeout=(5, 12), verify=False, stream=True)
        if r.status_code != 200:
            return False, "", "", 0, f"HTTP_{r.status_code}"
        buf = bytearray()
        for chunk in r.iter_content(chunk_size=65536):
            buf.extend(chunk)
            if len(buf) > 85 * 1024 * 1024:
                return False, "", "", len(buf), "TOO_LARGE"
            if (time.monotonic() - t0) > 22.0:
                return False, "", "", len(buf), "STREAM_TIMEOUT"
        raw = bytes(buf)
        if not raw.startswith(b"%PDF") and b"%PDF-" not in raw[:1024]:
            return False, "", "", len(raw), "NOT_PDF"
        sha = hashlib.sha256(raw).hexdigest()
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(raw)
        txt = ""
        try:
            txt = subprocess.check_output(
                ["pdftotext", str(dest_path), "-"], stderr=subprocess.DEVNULL, timeout=20
            ).decode("utf-8", "ignore")
        except Exception:
            txt = ""
        return True, sha, txt, len(raw), ""
    except Exception as e:
        return False, "", "", 0, str(e)[:80]


def _locate_undergrad_metric_pages(full_text: str) -> str:
    """Locates 1-based page numbers mentioning 毕业去向/就业率/深造率/附表 for surgical MinerU VLM."""
    if not full_text:
        return "1-4,-12--1"
    pages = full_text.split("\x0c")
    n_pages = len(pages)
    if n_pages <= 12:
        return f"1-{n_pages}"
    hit_pages: list[int] = []
    for idx, pg in enumerate(pages, 1):
        if re.search(r"毕业去向落实率|就业率|深造率|学习效果|毕业生就业|附表|核心数据", pg):
            hit_pages.append(idx)
    if not hit_pages:
        return "1-4,-10--1"
    # Take up to 8 relevant pages (compact range)
    selected = sorted(set(hit_pages[:6] + hit_pages[-3:]))
    # Merge adjacent ints into ranges
    ranges: list[str] = []
    start = prev = selected[0]
    for p in selected[1:]:
        if p == prev + 1:
            prev = p
        else:
            ranges.append(f"{start}-{prev}" if start != prev else str(start))
            start = prev = p
    ranges.append(f"{start}-{prev}" if start != prev else str(start))
    return ",".join(ranges[:5])


def stage_fetch(tier: str, workers: int = 16) -> None:
    targets = load_targets(tier)
    t_map = {u["uni_name_cn"]: u for u in targets}
    disc_cache = json.loads(DISCOVERED_URLS_JSON.read_text(encoding="utf-8"))

    # Load already fetched (url -> rec)
    fetched: dict[str, dict[str, Any]] = {}
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                rec = json.loads(ln)
                fetched[rec["url"]] = rec

    jobs: list[dict[str, Any]] = []
    for nm, u in t_map.items():
        d = disc_cache.get(nm, {})
        for rep in d.get("reports", []):
            url = rep["url"]
            if url in fetched:
                continue
            yr = rep.get("cohort_year")
            if yr is not None and not (2018 <= int(yr) <= 2026):
                continue
            jobs.append({
                "uni_name_cn": nm,
                "uni_tier": u.get("uni_tier", ""),
                "province": u.get("province", ""),
                "url": url,
                "cohort_year": yr,
                "title": rep.get("title", ""),
                "is_pdf": rep.get("is_pdf", False),
                "via": rep.get("via", ""),
            })

    print(f"[Fetch] Tier={tier} | Pending URLs={len(jobs)} (already fetched={len(fetched)})")

    def _process_one(job: dict[str, Any]) -> dict[str, Any]:
        s = requests.Session()
        s.headers.update(HEADERS)
        nm = job["uni_name_cn"]
        url = job["url"]
        yr = job["cohort_year"]
        out = dict(job)
        out.update({
            "status": "error",
            "pdf_url": None,
            "local_pdf": None,
            "sha256": None,
            "pdf_bytes": 0,
            "text_len": 0,
            "page_hint": None,
            "needs_mineru": False,
            "metrics": {},
            "extraction_mode": None,
            "error": None,
        })

        try:
            # Case 1: Direct PDF URL
            if job["is_pdf"] or url.lower().endswith(".pdf"):
                fn_yr = str(yr or "unk")
                uhash = hashlib.md5(url.encode("utf-8")).hexdigest()[:8]
                dest = PDF_DIR / tier / nm / f"{nm}_{fn_yr}_{uhash}.pdf"
                ok, sha, txt, sz, err = _download_pdf_and_pdftotext(s, url, dest)
                if ok:
                    if yr is None:
                        yr = infer_cohort_year(txt[:2500], url)
                        out["cohort_year"] = yr
                    m = extract_undergrad_metrics(txt, cohort_year=yr)
                    # Determine if scanned or missing key metrics -> flag for MinerU VLM!
                    n_pages = max(1, txt.count("\x0c"))
                    chars_per_page = len(txt.strip()) / n_pages
                    needs_m = (chars_per_page < 200) or (m["dest_rate"] is None) or (m["total_graduates"] is None)
                    out.update({
                        "status": "ok",
                        "pdf_url": url,
                        "local_pdf": str(dest.relative_to(ROOT)),
                        "sha256": sha,
                        "pdf_bytes": sz,
                        "text_len": len(txt),
                        "page_hint": _locate_undergrad_metric_pages(txt) if chars_per_page >= 200 else "1-5,-10--1",
                        "needs_mineru": needs_m,
                        "metrics": m,
                        "extraction_mode": "edu_pdf_pdftotext" if chars_per_page >= 200 else "edu_pdf_scanned_pending_mineru",
                    })
                    return out
                out["error"] = err
                return out

            # Case 2: Official .edu.cn HTML article page (may embed PDF link OR contain inline report text!)
            r = s.get(url, timeout=(5, 12), verify=False)
            if r.status_code != 200:
                out["error"] = f"HTTP_{r.status_code}"
                return out
            ct = (r.headers.get("Content-Type") or "").lower()
            if "pdf" in ct or r.content[:4] == b"%PDF":
                uhash = hashlib.md5(url.encode("utf-8")).hexdigest()[:8]
                dest = PDF_DIR / tier / nm / f"{nm}_{yr or 'unk'}_{uhash}.pdf"
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(r.content)
                sha = hashlib.sha256(r.content).hexdigest()
                txt = subprocess.check_output(["pdftotext", str(dest), "-"], stderr=subprocess.DEVNULL, timeout=25).decode("utf-8", "ignore")
                if yr is None:
                    yr = infer_cohort_year(txt[:2500], url)
                    out["cohort_year"] = yr
                m = extract_undergrad_metrics(txt, cohort_year=yr)
                n_pages = max(1, txt.count("\x0c"))
                chars_per_page = len(txt.strip()) / n_pages
                out.update({
                    "status": "ok",
                    "pdf_url": r.url,
                    "local_pdf": str(dest.relative_to(ROOT)),
                    "sha256": sha,
                    "pdf_bytes": len(r.content),
                    "text_len": len(txt),
                    "page_hint": _locate_undergrad_metric_pages(txt) if chars_per_page >= 200 else "1-5,-10--1",
                    "needs_mineru": (chars_per_page < 200) or (m["dest_rate"] is None) or (m["total_graduates"] is None),
                    "metrics": m,
                    "extraction_mode": "edu_pdf_pdftotext" if chars_per_page >= 200 else "edu_pdf_scanned_pending_mineru",
                })
                return out

            r.encoding = r.apparent_encoding or "utf-8"
            html = r.text
            soup = BeautifulSoup(html, "html.parser")
            # Look for embedded PDF / download attachment URLs inside the official article
            pdf_candidates: list[str] = []
            for a in soup.find_all("a", href=True):
                h = a["href"].strip()
                t = a.get_text(" ", strip=True)
                if ".pdf" in h.lower() or "download.jsp" in h.lower() or "download" in h.lower() and "质量" in t:
                    pdf_candidates.append(urljoin(r.url, h))
            # Also scan iframes / pdfjs viewers / JS variables for .pdf paths
            for m_pdf in re.findall(
                r'(?:https?://[^\s"\'<>\\]+\.pdf|/__local/[^\s"\'<>\\]+\.pdf|/system/_content/download\.jsp[^\s"\'<>\\]+|/upload[^\s"\'<>\\]+\.pdf|/DFS/[^\s"\'<>\\]+\.pdf)',
                html,
                re.I,
            ):
                pdf_candidates.append(urljoin(r.url, m_pdf.replace("\\/", "/")))
            pdf_candidates = list(dict.fromkeys(pdf_candidates))

            for cand in pdf_candidates[:3]:
                uhash = hashlib.md5(cand.encode("utf-8")).hexdigest()[:8]
                dest = PDF_DIR / tier / nm / f"{nm}_{yr or 'unk'}_{uhash}.pdf"
                ok, sha, txt, sz, err = _download_pdf_and_pdftotext(s, cand, dest)
                if ok:
                    if yr is None:
                        yr = infer_cohort_year(txt[:2500], cand) or infer_cohort_year(soup.get_text(" ")[:2000], url)
                        out["cohort_year"] = yr
                    m = extract_undergrad_metrics(txt, cohort_year=yr)
                    n_pages = max(1, txt.count("\x0c"))
                    chars_per_page = len(txt.strip()) / n_pages
                    out.update({
                        "status": "ok",
                        "pdf_url": cand,
                        "local_pdf": str(dest.relative_to(ROOT)),
                        "sha256": sha,
                        "pdf_bytes": sz,
                        "text_len": len(txt),
                        "page_hint": _locate_undergrad_metric_pages(txt) if chars_per_page >= 200 else "1-5,-10--1",
                        "needs_mineru": (chars_per_page < 200) or (m["dest_rate"] is None) or (m["total_graduates"] is None),
                        "metrics": m,
                        "extraction_mode": "edu_pdf_pdftotext" if chars_per_page >= 200 else "edu_pdf_scanned_pending_mineru",
                    })
                    return out

            # Fallback: extract metrics directly from official .edu.cn HTML text
            body_txt = soup.get_text("\n", strip=True)
            if yr is None:
                yr = infer_cohort_year(body_txt[:2000], url)
                out["cohort_year"] = yr
            m = extract_undergrad_metrics(body_txt, cohort_year=yr)
            sha = hashlib.sha256(r.content).hexdigest()
            out.update({
                "status": "ok" if (m["dest_rate"] is not None or m["total_graduates"] is not None or len(body_txt) > 800) else "html_no_pdf",
                "sha256": sha,
                "text_len": len(body_txt),
                "metrics": m,
                "extraction_mode": "edu_html_official",
            })
            return out
        except Exception as e:
            out["error"] = str(e)[:90]
            return out

    if jobs:
        done = 0
        ok_pdf = 0
        ok_html = 0
        need_m = 0
        with FETCHED_JSONL.open("a", encoding="utf-8") as fh:
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                futs = [ex.submit(_process_one, j) for j in jobs]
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
                        print(f"  [fetch] {done}/{len(jobs)} | PDFs={ok_pdf} | HTML={ok_html} | MinerU_Queue={need_m}", flush=True)


def stage_mineru_submit(tier: str, batch_size: int = 40, max_batches: int = 12) -> None:
    """Submits all PDFs flagged `needs_mineru=True` to MinerU Official v4 Cloud Direct URL Batch API."""
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("MINERU_API_KEY is not set in environment!")

    targets = {u["uni_name_cn"] for u in load_targets(tier)}
    done_urls: set[str] = set()
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_urls.add(json.loads(ln)["pdf_url"])

    pending: dict[str, Any] = {}
    if MINERU_PENDING_JSON.exists():
        pending = json.loads(MINERU_PENDING_JSON.read_text(encoding="utf-8"))
    for b in pending.values():
        for it in b.get("items", []):
            done_urls.add(it["pdf_url"])

    queue: list[dict[str, Any]] = []
    seen_pdf: set[str] = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            if rec.get("uni_name_cn") not in targets:
                continue
            pdf_url = rec.get("pdf_url") or (rec.get("url") if str(rec.get("url", "")).lower().endswith(".pdf") else None)
            should_submit = (
                (rec.get("status") == "ok" and pdf_url and rec.get("needs_mineru"))
                or (rec.get("status") != "ok" and pdf_url and pdf_url.lower().endswith(".pdf"))
            )
            if should_submit and pdf_url and pdf_url not in done_urls and pdf_url not in seen_pdf:
                p_low = urlparse(pdf_url).path.lower()
                if p_low.endswith((".html", ".htm", ".php", ".aspx")) or "viewer.html" in p_low:
                    continue
                seen_pdf.add(pdf_url)
                rec_copy = dict(rec)
                rec_copy["pdf_url"] = pdf_url
                queue.append(rec_copy)

    # Prioritize post-ChatGPT cohorts (2025->2022) and PDFs missing dest_rate completely
    def _prio(r: dict[str, Any]) -> tuple[int, int, int]:
        has_dr = 1 if (r.get("metrics") or {}).get("dest_rate") is not None else 0
        yr = int(r.get("cohort_year") or 0)
        ok_flag = 0 if r.get("status") == "ok" else 1
        return (has_dr, -yr, ok_flag)

    queue.sort(key=_prio)
    print(f"[MinerU Submit] Tier={tier} | Queue={len(queue)} PDFs | batch_size={batch_size} (sorted by missing dest_rate & 2025->2018)", flush=True)
    if not queue:
        return

    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}",
    }

    submitted_batches = 0
    for start in range(0, len(queue), batch_size):
        if submitted_batches >= max_batches:
            break
        chunk = queue[start : start + batch_size]
        files_payload = []
        items_meta = []
        for idx, rec in enumerate(chunk):
            did = f"ug_{hashlib.md5(rec['pdf_url'].encode('utf-8')).hexdigest()[:12]}"
            files_payload.append({
                "url": rec["pdf_url"],
                "data_id": did,
                "page_ranges": rec.get("page_hint") or "1-5,-10--1",
            })
            items_meta.append({
                "data_id": did,
                "uni_name_cn": rec["uni_name_cn"],
                "cohort_year": rec.get("cohort_year"),
                "pdf_url": rec["pdf_url"],
                "url": rec["url"],
            })

        body = {
            "files": files_payload,
            "model_version": "vlm",
            "enable_table": True,
            "enable_formula": False,
        }
        for attempt in range(3):
            r = requests.post(MINERU_V4_BATCH_POST, headers=headers, json=body, timeout=30)
            if r.status_code == 429:
                print("  [MinerU] HTTP 429 rate-limit, backing off 30s...")
                time.sleep(30)
                continue
            js = r.json()
            if r.status_code == 200 and js.get("code") == 0:
                bid = js["data"]["batch_id"]
                pending[bid] = {
                    "batch_id": bid,
                    "tier": tier,
                    "submitted_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "items": items_meta,
                }
                MINERU_PENDING_JSON.write_text(json.dumps(pending, ensure_ascii=False, indent=2), encoding="utf-8")
                submitted_batches += 1
                print(f"  [MinerU] Submitted batch {submitted_batches}: batch_id={bid} ({len(chunk)} PDFs)")
                break
            else:
                print(f"  [MinerU ERR] HTTP {r.status_code}: {js}")
                time.sleep(10)
        if start + batch_size < len(queue) and submitted_batches < max_batches:
            print("  [MinerU] Pacing 65s to respect 50 files/min API limit...")
            time.sleep(65)


def stage_mineru_harvest(wait_seconds: int = 120) -> None:
    """Polls and incrementally harvests all completed MinerU v4 items, saving parsed metrics to JSONL."""
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("MINERU_API_KEY is not set in environment!")
    if not MINERU_PENDING_JSON.exists():
        print("[MinerU Harvest] No pending batches file.", flush=True)
        return
    pending = json.loads(MINERU_PENDING_JSON.read_text(encoding="utf-8"))
    if not pending:
        print("[MinerU Harvest] 0 pending batches.", flush=True)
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
                print(f"  [MinerU Harvest] batch {bid} query err: {js}", flush=True)
                still_open = True
                continue
            extract_list = js.get("data", {}).get("extract_result", [])
            states = defaultdict(int)
            for er in extract_list:
                states[er.get("state", "unknown")] += 1
            in_prog = sum(v for k, v in states.items() if k not in ("done", "failed"))

            ready = [
                er for er in extract_list
                if er.get("state") in ("done", "failed") and er.get("data_id") not in harvested_ids
            ]
            print(f"  [MinerU Harvest] batch {bid}: {dict(states)} | new_ready={len(ready)}", flush=True)

            if ready:
                def _fetch_md(er: dict[str, Any]) -> dict[str, Any]:
                    did = er.get("data_id", "")
                    meta = meta_by_id.get(did, {})
                    out = dict(meta)
                    out["mineru_state"] = er.get("state")
                    out["mineru_err"] = er.get("err_msg")
                    zurl = er.get("full_zip_url")
                    if er.get("state") == "done" and zurl:
                        try:
                            zr = requests.get(zurl, timeout=45)
                            zf = zipfile.ZipFile(io.BytesIO(zr.content))
                            md_name = next((n for n in zf.namelist() if n.endswith("full.md")), None)
                            md_txt = zf.read(md_name).decode("utf-8", "ignore") if md_name else ""
                            clean = mineru_md_to_clean_lines(md_txt)
                            yr = meta.get("cohort_year") or infer_cohort_year(clean[:2500], meta.get("pdf_url", ""))
                            out["cohort_year"] = yr
                            out["text_len"] = len(clean)
                            out["metrics"] = extract_undergrad_metrics(clean, cohort_year=yr)
                        except Exception as e:
                            out["mineru_err"] = str(e)[:80]
                            out["metrics"] = {}
                    else:
                        out["metrics"] = {}
                    return out

                with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
                    harvested = list(ex.map(_fetch_md, ready))

                with MINERU_RESULTS_JSONL.open("a", encoding="utf-8") as fh:
                    for hrec in harvested:
                        fh.write(json.dumps(hrec, ensure_ascii=False) + "\n")
                        if hrec.get("data_id"):
                            harvested_ids.add(hrec["data_id"])
                new_any = True
                ok_cnt = sum(1 for x in harvested if x.get("mineru_state") == "done")
                dest_cnt = sum(1 for x in harvested if (x.get("metrics") or {}).get("dest_rate") is not None)
                print(f"    -> Harvested {len(harvested)} items (done={ok_cnt}, dest_rate={dest_cnt})", flush=True)

            if in_prog == 0:
                del pending[bid]
                MINERU_PENDING_JSON.write_text(json.dumps(pending, ensure_ascii=False, indent=2), encoding="utf-8")
                print(f"  [MinerU Harvest] CLOSED batch {bid}", flush=True)
            else:
                still_open = True

        if not pending or not still_open or time.time() >= deadline:
            break
        time.sleep(15 if new_any else 20)


def stage_export(tier: str) -> None:
    """Combines pdftotext + MinerU v4 VLM + dxsbb fallback into clean Parquet/CSV & summary audit."""
    targets = load_targets(tier)
    t_map = {u["uni_name_cn"]: u for u in targets}

    mineru_by_pdf: dict[str, dict[str, Any]] = {}
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                rec = json.loads(ln)
                if rec.get("mineru_state") == "done":
                    mineru_by_pdf[rec["pdf_url"]] = rec

    # Best record per (uni, cohort_year)
    best: dict[tuple[str, int], dict[str, Any]] = {}

    def _score(rec: dict[str, Any]) -> tuple[int, int, int]:
        m = rec.get("metrics") or {}
        is_t1 = 2 if rec.get("pdf_url") else (1 if "edu_html" in (rec.get("extraction_mode") or "") else 0)
        has_dest = 1 if m.get("dest_rate") is not None else 0
        rich = sum(1 for k in ("total_graduates", "dest_rate", "ba_further_study_rate", "employer_satisfaction", "home_prov_emp_rate") if m.get(k) is not None)
        return (is_t1, has_dest, rich)

    # 1. Tier-1 Official fetched PDFs/HTMLs (enriched with MinerU VLM!)
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            nm = rec.get("uni_name_cn")
            pdf_url = rec.get("pdf_url") or (rec.get("url") if str(rec.get("url", "")).lower().endswith(".pdf") else None)
            if nm not in t_map or (rec.get("status") != "ok" and (not pdf_url or pdf_url not in mineru_by_pdf)):
                continue
            yr = rec.get("cohort_year")
            m = dict(rec.get("metrics") or {})
            mode = rec.get("extraction_mode") or "edu_pdf_pdftotext"
            if pdf_url and pdf_url in mineru_by_pdf:
                mrec = mineru_by_pdf[pdf_url]
                mm = mrec.get("metrics") or {}
                for k, v in mm.items():
                    if v is not None and (m.get(k) is None or "scanned" in mode):
                        m[k] = v
                if yr is None:
                    yr = mrec.get("cohort_year")
                mode = "edu_pdf_mineru_vlm"
            if not yr or not (2018 <= int(yr) <= 2026):
                continue
            yr = int(yr)
            cand = {
                "uni_name_cn": nm,
                "uni_tier": t_map[nm].get("uni_tier", ""),
                "province": t_map[nm].get("province", ""),
                "cohort_year": yr,
                "source_url": pdf_url or rec["url"],
                "article_url": rec["url"],
                "pdf_url": pdf_url,
                "local_pdf": rec.get("local_pdf"),
                "sha256": rec.get("sha256"),
                "extraction_mode": mode,
                "metrics": m,
            }
            key = (nm, yr)
            if key not in best or _score(cand) > _score(best[key]):
                best[key] = cand

    # 2. Tier-2 dxsbb verbatim excerpts (ONLY fill missing (uni, year) OR missing dest_rate while keeping Tier-1 source!)
    if DXSBB_PARSED_JSON.exists():
        dxsbb_cache = json.loads(DXSBB_PARSED_JSON.read_text(encoding="utf-8"))
        for nm, drec in dxsbb_cache.items():
            if nm not in t_map:
                continue
            for sec in drec.get("sections", []):
                yr = sec.get("cohort_year")
                if not yr or not (2018 <= int(yr) <= 2026):
                    continue
                yr = int(yr)
                sm = sec.get("metrics") or {}
                if sm.get("dest_rate") is None and sm.get("total_graduates") is None:
                    continue
                key = (nm, yr)
                if key in best:
                    # Backfill null metrics only, never overwrite Tier-1 values
                    for k, v in sm.items():
                        if v is not None and best[key]["metrics"].get(k) is None:
                            best[key]["metrics"][k] = v
                else:
                    cited_u = (sec.get("cited_urls") or [drec.get("dxsbb_url")])[0]
                    best[key] = {
                        "uni_name_cn": nm,
                        "uni_tier": t_map[nm].get("uni_tier", ""),
                        "province": t_map[nm].get("province", ""),
                        "cohort_year": yr,
                        "source_url": cited_u,
                        "article_url": drec.get("dxsbb_url"),
                        "pdf_url": None,
                        "local_pdf": None,
                        "sha256": None,
                        "extraction_mode": "dxsbb_verbatim_edu_citation",
                        "metrics": sm,
                    }

    rows = []
    for (nm, yr), r in sorted(best.items()):
        m = r["metrics"]
        rows.append({
            "uni_name_cn": nm,
            "uni_tier": r["uni_tier"],
            "province": r["province"],
            "cohort_year": yr,
            "total_graduates": m.get("total_graduates"),
            "dest_rate": m.get("dest_rate"),
            "ba_further_study_rate": m.get("ba_further_study_rate"),
            "domestic_grad_rate": m.get("domestic_grad_rate"),
            "abroad_rate": m.get("abroad_rate"),
            "home_prov_emp_rate": m.get("home_prov_emp_rate"),
            "employer_satisfaction": m.get("employer_satisfaction"),
            "grad_rate": m.get("grad_rate"),
            "degree_rate": m.get("degree_rate"),
            "major_added_count": m.get("major_added_count"),
            "major_revoked_count": m.get("major_revoked_count"),
            "ai_major_mentioned": bool(m.get("ai_major_mentioned")),
            "source_url": r["source_url"],
            "pdf_url": r["pdf_url"],
            "local_pdf": r["local_pdf"],
            "sha256": r["sha256"],
            "extraction_mode": r["extraction_mode"],
        })

    df = pd.DataFrame(rows)
    out_pq = OUT_DIR / f"undergrad_quality_{tier}_2018_2025.parquet"
    out_csv = OUT_DIR / f"undergrad_quality_{tier}_2018_2025.csv"
    df.to_parquet(out_pq, index=False)
    df.to_csv(out_csv, index=False, encoding="utf-8-sig")

    print(f"\n[Export | Tier={tier}] Total rows={len(df)} | Unique unis={df['uni_name_cn'].nunique() if len(df) else 0}/{len(t_map)}")
    if len(df):
        print("  By cohort_year (total | Tier1_PDF | has_dest_rate | has_further_study):")
        for yr, grp in df.groupby("cohort_year"):
            t1 = grp["pdf_url"].notna().sum()
            dr = grp["dest_rate"].notna().sum()
            fs = grp["ba_further_study_rate"].notna().sum()
            print(f"    {int(yr)}: {len(grp):4d} rows | {int(t1):4d} Tier1_PDF | {int(dr):4d} dest_rate | {int(fs):4d} further_study")


def stage_archive_gdrive(tier: str) -> None:
    """Bundles verified official PDFs into lossless ZIP_STORED archives and uploads to Google Drive."""
    tier_pdf_root = PDF_DIR / tier
    if not tier_pdf_root.exists():
        print(f"[Archive] No PDFs directory at {tier_pdf_root}")
        return
    pdfs = sorted(tier_pdf_root.rglob("*.pdf"))
    print(f"[Archive] Found {len(pdfs)} verified official PDFs under {tier_pdf_root}")
    if not pdfs:
        return

    zip_dir = OUT_DIR / "gdrive_zips"
    zip_dir.mkdir(parents=True, exist_ok=True)
    # Chunk into ~400 MB lossless ZIP_STORED bundles
    part = 1
    cur_size = 0
    cur_files: list[Path] = []
    bundles: list[Path] = []

    def _flush() -> None:
        nonlocal part, cur_size, cur_files
        if not cur_files:
            return
        zpath = zip_dir / f"Undergrad_Quality_{tier}_2018_2025_part{part:02d}.zip"
        with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_STORED) as zf:
            for p in cur_files:
                zf.write(p, arcname=str(p.relative_to(tier_pdf_root)))
        bundles.append(zpath)
        print(f"  [ZIP] Built {zpath.name} ({len(cur_files)} PDFs, {zpath.stat().st_size / 1e6:.1f} MB)")
        part += 1
        cur_size = 0
        cur_files = []

    for p in pdfs:
        sz = p.stat().st_size
        if cur_files and cur_size + sz > 450 * 1024 * 1024:
            _flush()
        cur_files.append(p)
        cur_size += sz
    _flush()

    for zp in bundles:
        cmd = ["gdrive", "mutate", "upload", str(zp), "--parent", GDRIVE_UNDERGRAD_FOLDER_ID]
        print(f"  [GDrive] Uploading {zp.name}...", flush=True)
        for att in range(3):
            res = subprocess.run(cmd)
            if res.returncode == 0:
                break
            time.sleep(8)
        else:
            raise RuntimeError(f"Failed to upload {zp.name} after 3 attempts")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tier", choices=["elite", "regular", "all"], default="elite")
    ap.add_argument(
        "--stage",
        choices=["discover", "fetch", "mineru-submit", "mineru-harvest", "export", "archive-gdrive"],
        required=True,
    )
    ap.add_argument("--workers", type=int, default=20)
    ap.add_argument("--batch-size", type=int, default=40)
    ap.add_argument("--max-batches", type=int, default=15)
    ap.add_argument("--wait-seconds", type=int, default=120)
    args = ap.parse_args()

    if args.stage == "discover":
        stage_discover(args.tier, workers_edu=args.workers)
    elif args.stage == "fetch":
        stage_fetch(args.tier, workers=args.workers)
    elif args.stage == "mineru-submit":
        stage_mineru_submit(args.tier, batch_size=args.batch_size, max_batches=args.max_batches)
    elif args.stage == "mineru-harvest":
        stage_mineru_harvest(wait_seconds=args.wait_seconds)
    elif args.stage == "export":
        stage_export(args.tier)
    elif args.stage == "archive-gdrive":
        stage_archive_gdrive(args.tier)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
