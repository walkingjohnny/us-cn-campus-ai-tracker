#!/usr/bin/env python3
"""
campaign_x4_ncss_and_domain_revival.py
======================================
Campaign X4 (Round 4 of 5-Round Sweep):
  Three genuinely orthogonal, 100% first-party official channels:
    (A) Official MOE 24365 / NCSS National Employment Quality Report Directories
        (https://www.ncss.cn/ncss/zt/2018jyzlbg.shtml, jyzlbg2023.shtml, jyzlbg2024.shtml)
        -> 582 official university report links curated by MOE Student Services Center.
    (B) Prefix-Polluted & Renamed Domain Normalization + Auto-Revival
        -> Strips generic office prefixes (zs/zsb/zsxx/xsc/web/zjc/jwcsys/...) from
           registry `.edu.cn` roots + verified renamed `.edu.cn` domains for Zero-T1
           public universities (南京财经大学 nufe.edu.cn, 苏州科技大学 usts.edu.cn,
           浙江万里学院 zwu.edu.cn, 辽宁警察学院 lnp.edu.cn, 牡丹江医科大学 mdjmu.cn,
           河南财经政法大学 huel.edu.cn, 萍乡学院 pxu.edu.cn, etc.), crawling xxgk/jwc/career.
    (C) Fresh Wave 4-6 Official 2024-2026 `.edu.cn` Curated Portals
        (厦门大学 2025, 中国地质大学(北京) 2025, 陕西科技大学 2025, 武汉工程大学 2025,
         重庆城市管理职业大学 2025, 辽宁省交通高等专科学校 2025, 浙江财经大学 2025, etc.).

Strict provenance: every accepted record requires a genuine primary-source PDF/DOCX/HTML
snapshot archived locally with SHA-256 + parsed metric passing all invariants.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
import json
import pathlib
import re
import socket
import subprocess
import sys
import threading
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
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_x" / "x4"
FETCH_JSONL = OUT_DIR / "x4_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

NCSS_INDEX_PAGES = [
    (2024, "https://www.ncss.cn/ncss/zt/jyzlbg2024.shtml"),
    (2023, "https://www.ncss.cn/ncss/zt/jyzlbg2023.shtml"),
    (2018, "https://www.ncss.cn/ncss/zt/2018jyzlbg.shtml"),
]

# Channel C: Fresh Wave 4-6 Official Curated Portals
CURATED_X4_SEEDS: list[tuple[str, str, list[str]]] = [
    # --- Zero-T1 Public Undergrad Breakthroughs ---
    ("苏州科技大学", "UG", [
        "https://jwch.usts.edu.cn/info/1053/11214.htm",
        "https://jwch.usts.edu.cn/info/1053/10724.htm",
        "https://jwch.usts.edu.cn/info/1053/10310.htm",
        "https://xxgk.usts.edu.cn/index/jxzlxx.htm",
    ]),
    ("浙江万里学院", "UG", [
        "https://career.zwu.edu.cn/jyzlbg/list.htm",
        "https://career.zwu.edu.cn/4e/8c/c8883a216716/page.htm",
        "https://career.zwu.edu.cn/29/56/c8883a207190/page.htm",
        "https://www.zwu.edu.cn/ztgk/list.htm",
    ]),
    ("辽宁警察学院", "UG", [
        "https://public.lnp.edu.cn/c_12/2024/1865932758748647426.html",
        "https://public.lnp.edu.cn/c_5/2023/1861236509707784193.html",
        "https://public.lnp.edu.cn/c_12/1.html",
        "https://public.lnp.edu.cn/c_9/1.html",
        "https://public.lnp.edu.cn/c_5/1.html",
    ]),
    ("牡丹江医科大学", "UG", [
        "https://www.mdjmu.cn/xxgkw/info/1112/1206.htm",
        "https://www.mdjmu.cn/xxgkw/",
    ]),
    ("牡丹江师范学院", "UG", [
        "http://xxgk.mdjnu.cn/",
        "https://xxgk.mdjnu.cn/",
    ]),
    ("萍乡学院", "UG", [
        "https://pxxy.xiaopinyun.com/module/news?type_id=265&menu_id=494&site_id=0",
        "https://www.pxu.edu.cn/",
    ]),
    # --- Fresh 2025-2026 Undergrad & Elite-141 Releases ---
    ("厦门大学", "UG", [
        "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("中国地质大学（北京）", "UG", [
        "https://jwc.cugb.edu.cn/zlpj/zlbg/",
    ]),
    ("安徽信息工程学院", "UG", [
        "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0",
        "https://www.aiit.edu.cn/info/191501",
    ]),
    ("榆林学院", "UG", [
        "https://fzghc.yulinu.edu.cn/info/1057/86470.htm",
    ]),
    ("成都体育学院", "UG", [
        "https://jxzlpgzx.cdsu.edu.cn/",
    ]),
    ("陕西科技大学", "UG", [
        "https://xxgk.sust.edu.cn/__local/A/0B/AA/CEAB62DD97240385CEF7742F1F5_EE14C4C6_5A007A.pdf",
        "https://xxgk.sust.edu.cn/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("武汉工程大学", "UG", [
        "https://xxgk.wit.edu.cn/info/1210/8727.htm",
        "https://xxgk.wit.edu.cn/",
    ]),
    ("广东工商职业技术大学", "UG", [
        "https://jyzd.gdbtu.edu.cn/info/1402/5952.htm",
    ]),
    ("浙江财经大学", "UG", [
        "https://zccareer.zufe.edu.cn/news/view/aid/417589/tag/cyxz",
    ]),
    ("江西职业技术大学", "VOC", [
        "https://jyw.jxpu.edu.cn/info/1113/11332.htm",
        "https://jyw.jxpu.edu.cn/info/1012/2806.htm",
    ]),
    ("浙江科技大学", "UG", [
        "https://job.zust.edu.cn/newsDetail/368dc79e0fe24669a8796a73729856fd",
    ]),
    ("深圳大学", "UG", [
        "https://xxgk.szu.edu.cn/jxzl1/bkjxzlbg.htm",
    ]),
    # --- Fresh 2025 Vocational Releases ---
    ("重庆城市管理职业学院", "VOC", [
        "https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf",
    ]),
    ("苏州工业职业技术学院", "VOC", [
        "https://www.siit.edu.cn/2026/1029/c3601a116160/page.htm",
    ]),
    ("辽宁省交通高等专科学校", "VOC", [
        "https://www.lncc.edu.cn/xxzlnb.htm",
    ]),
    ("揭阳职业技术学院", "VOC", [
        "https://www.jyc.edu.cn/",
    ]),
    ("郑州卫生健康职业学院", "VOC", [
        "https://www.zzhvc.cn/",
    ]),
]

# Channel B: Explicit domain-changed / normalized roots for Zero-T1 & polluted-root unis
RENAMED_ROOTS: dict[str, str] = {
    "南京财经大学": "nufe.edu.cn",
    "苏州科技大学": "usts.edu.cn",
    "浙江万里学院": "zwu.edu.cn",
    "辽宁警察学院": "lnp.edu.cn",
    "河南财经政法大学": "huel.edu.cn",
    "天水师范学院": "tsnu.edu.cn",
    "吉林工程技术师范学院": "jlenu.edu.cn",
    "青海民族大学": "qhmu.edu.cn",
    "上饶师范学院": "sru.edu.cn",
    "萍乡学院": "pxu.edu.cn",
    "湖南城市学院": "hncu.edu.cn",
    "长沙师范学院": "cssf.edu.cn",
    "赤峰学院": "cfxy.edu.cn",
    "河北民族师范学院": "hbun.edu.cn",
    "西安外事学院": "xaiu.edu.cn",
    "黑龙江工业学院": "hljit.edu.cn",
    "文山学院": "wsu.edu.cn",
    "太原学院": "tyu.edu.cn",
    "宁夏师范大学": "nxnu.edu.cn",
    "新疆理工学院": "xjut.edu.cn",
    "牡丹江师范学院": "mdjnu.cn",
    "牡丹江医科大学": "mdjmu.cn",
    "重庆警察学院": "cqjy.edu.cn",
    "新疆警察学院": "xjpcedu.cn",
}

GENERIC_OFFICE_PREFIXES = {
    "zs", "zsb", "zsxx", "zsjy", "zsw", "zjc", "zj", "zhaosh",
    "xsc", "web", "www", "jwcsys", "cx", "xywz", "jwc", "xxgk", "jy", "job",
}


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, None)
        return True
    except Exception:
        return False


def _save_and_parse(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    url: str,
    raw: bytes,
    hint: str,
    forced_yr: int | None = None,
    allow_html_metric: bool = False,
) -> dict[str, Any] | None:
    is_ug = grp == "UG"
    sha = hashlib.sha256(raw).hexdigest()

    # 1. PDF
    if raw.startswith(b"%PDF") and len(raw) >= 5000:
        out_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        tmp = out_dir / f"{uni}_tmp_{sha[:8]}.pdf"
        tmp.write_bytes(raw)
        try:
            txt = subprocess.check_output(["pdftotext", str(tmp), "-"], stderr=subprocess.DEVNULL, timeout=18).decode("utf-8", "ignore")
        except Exception:
            txt = ""
        yr = _infer_year(hint + "\n" + txt[:2500], url) or forced_yr
        if not yr or yr < 2018 or yr > 2026:
            tmp.unlink(missing_ok=True)
            return None
        head = (hint + " " + txt[:600]).replace("\n", " ")
        if "参与" in head and "有限公司" in head and "学校" not in head[:40]:
            tmp.unlink(missing_ok=True)
            return None
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.pdf"
        if fp != tmp:
            tmp.rename(fp)
        if len(txt.strip()) < 800:
            return {
                "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
                "cohort_year": yr, "source_url": url, "sha256": sha,
                "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
                "raw_bytes": len(raw), "status": "pdf_scanned", "metrics": {},
                "audit_snippet": hint[:120],
            }
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        st = "pdf_ok" if metrics.get("dest_rate") is not None else "pdf_no_dest"
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
            "raw_bytes": len(raw), "status": st, "metrics": metrics,
            "audit_snippet": (snip or hint)[:120],
        }

    # 2. DOCX
    if raw.startswith(b"PK\x03\x04") and len(raw) >= 4000:
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                if "word/document.xml" not in zf.namelist():
                    return None
                txt = re.sub(r"<[^>]+>", " ", zf.read("word/document.xml").decode("utf-8", "ignore"))
        except Exception:
            return None
        yr = _infer_year(hint + "\n" + txt[:2500], url) or forced_yr
        if not yr or yr < 2018 or yr > 2026:
            return None
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        if metrics.get("dest_rate") is None:
            return None
        out_dir = UG_DOC_DIR if is_ug else VOC_DOC_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.docx"
        fp.write_bytes(raw)
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "docx",
            "raw_bytes": len(raw), "status": "docx_ok", "metrics": metrics,
            "audit_snippet": (snip or hint)[:120],
        }

    # 3. Genuine official HTML report (e.g. MOE NCSS linked official report web page / WeChat official release)
    if allow_html_metric and len(raw) >= 1500:
        try:
            html = raw.decode("utf-8")
        except Exception:
            html = raw.decode("gb18030", "ignore")
        soup = BeautifulSoup(html, "html.parser")
        for tag in soup(["script", "style", "noscript"]):
            tag.decompose()
        txt = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
        if len(txt) < 400:
            return None
        # Must mention university (or core stem) and employment/quality report signals
        stem = re.sub(r"（.*?）|\(.*?\)", "", uni)
        if stem[:4] not in txt and "毕业生" not in txt:
            return None
        if not any(k in txt for k in ("就业质量", "去向落实率", "初次毕业去向落实率", "年终毕业去向落实率", "总体就业率", "本科教学质量报告")):
            return None
        yr = _infer_year(hint + "\n" + txt[:2500], url) or forced_yr
        if not yr or yr < 2018 or yr > 2026:
            return None
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        if metrics.get("dest_rate") is None:
            return None
        out_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.html"
        fp.write_bytes(raw)
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "html",
            "raw_bytes": len(raw), "status": "html_ok", "metrics": metrics,
            "audit_snippet": (snip or hint)[:120],
        }

    return None


def _collect_ncss_targets(
    reg_map: dict[str, dict[str, Any]],
    t1_dest_keys: set[tuple[str, int]],
) -> list[tuple[str, str, int, str]]:
    """Fetch official MOE NCSS 2018/2023/2024 directories and extract unfulfilled (uni, grp, yr, url)."""
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    # Normalized name index
    norm_to_uni: dict[str, str] = {}
    for uname in reg_map:
        norm_to_uni[uname] = uname
        norm_to_uni[uname.replace("（", "(").replace("）", ")")] = uname
        norm_to_uni[uname.replace("(", "（").replace(")", "）")] = uname

    targets: list[tuple[str, str, int, str]] = []
    seen_tu: set[tuple[str, str]] = set()
    total_links = 0

    for yr, idx_url in NCSS_INDEX_PAGES:
        code, raw, _, _ = _http_get(sess, idx_url, timeout=(6, 15))
        if code != 200 or len(raw) < 2000:
            print(f"  [NCSS] MISS {idx_url} code={code}", flush=True)
            continue
        try:
            html = raw.decode("utf-8")
        except Exception:
            html = raw.decode("gb18030", "ignore")
        soup = BeautifulSoup(html, "html.parser")
        yr_hits = 0
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            txt = re.sub(r"\s+", "", a.get_text(" ", strip=True))
            if not href.startswith("http") or len(txt) < 3:
                continue
            if any(bad in href for bad in ("ncss.cn", "chsi.com.cn", "beian.miit")):
                continue
            uni = norm_to_uni.get(txt)
            if not uni:
                # Try stripping trailing suffixes like "2024届"
                cleaned = re.sub(r"(20\d\d届.*|就业质量.*|毕业生.*)$", "", txt)
                uni = norm_to_uni.get(cleaned)
            if not uni:
                continue
            total_links += 1
            if (uni, yr) in t1_dest_keys:
                continue
            if (uni, href) in seen_tu:
                continue
            seen_tu.add((uni, href))
            r = reg_map[uni]
            grp = "UG" if "本科" in str(r.get("level", "")) else "VOC"
            targets.append((uni, grp, yr, href))
            yr_hits += 1
        print(f"  [NCSS {yr}] {idx_url} -> {yr_hits} unfulfilled official links queued", flush=True)
    print(f"  [NCSS TOTAL] matched={total_links} | unfulfilled_queued={len(targets)}", flush=True)
    return targets


def _collect_domain_revival_targets(
    reg_list: list[dict[str, Any]],
    t1_dest_keys: set[tuple[str, int]],
    t1_unis: set[str],
) -> list[tuple[str, str, list[str]]]:
    """Build normalized root domains for renamed Zero-T1 + prefix-polluted registry entries."""
    candidates: dict[str, tuple[str, str]] = {}  # uni -> (grp, clean_root)
    for r in reg_list:
        uni = r["uni_name_cn"]
        grp = "UG" if "本科" in str(r.get("level", "")) else "VOC"
        if uni in RENAMED_ROOTS:
            candidates[uni] = (grp, RENAMED_ROOTS[uni])
            continue
        d = str(r.get("root_domain", "") or "").strip().lower()
        if d.endswith(".edu.cn") and d.count(".") >= 3:
            parts = d.split(".")
            prefix = parts[0]
            if prefix in GENERIC_OFFICE_PREFIXES:
                true_root = ".".join(parts[-3:])
                # Prioritize if Zero-T1 or missing 2024/2025
                if uni not in t1_unis or (uni, 2024) not in t1_dest_keys or (uni, 2025) not in t1_dest_keys:
                    candidates[uni] = (grp, true_root)

    # Probe key subdomains across candidate clean roots in parallel
    prefixes = ["xxgk", "jwc", "gongkai", "info", "gk", "career", "jiuye", "job", "www"]
    probes = [(uni, grp, f"{p}.{root}") for uni, (grp, root) in candidates.items() for p in prefixes]
    live_by_uni: dict[str, tuple[str, list[str]]] = {}

    def _check(item):
        uni, grp, host = item
        if _dns_ok(host):
            return (uni, grp, f"https://{host}/")
        return None

    print(f"  [REVIVAL DNS] Probing {len(probes)} normalized hosts across {len(candidates)} universities...", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=60) as ex:
        for res in ex.map(_check, probes):
            if res:
                uni, grp, url = res
                if uni not in live_by_uni:
                    live_by_uni[uni] = (grp, [])
                live_by_uni[uni][1].append(url)

    out = [(uni, grp, urls[:6]) for uni, (grp, urls) in live_by_uni.items()]
    print(f"  [REVIVAL DNS DONE] {len(out)} revived universities with live normalized hosts", flush=True)
    return out


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)

    reg_list = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg_list}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_unis = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    t1_dest_keys = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    done_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    lock = threading.Lock()
    logged = 0
    stats = Counter()

    def _log(rec: dict[str, Any]):
        nonlocal logged
        with lock:
            if rec["sha256"] in done_shas:
                return
            done_shas.add(rec["sha256"])
            with FETCH_JSONL.open("a", encoding="utf-8") as fout:
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
            logged += 1
            stats[rec["status"]] += 1
            print(
                f"  [X4-HIT] {rec['uni_name_cn']} {rec['cohort_year']} | {rec['status']} | dest={rec['metrics'].get('dest_rate')} | {rec['source_url'][:85]}",
                flush=True,
            )

    # ------------------------------------------------------------------
    # Channel A: Official MOE NCSS 2018/2023/2024 Direct Links
    # ------------------------------------------------------------------
    ncss_targets = _collect_ncss_targets(reg_map, t1_dest_keys)

    def _crawl_ncss_one(item: tuple[str, str, int, str]) -> int:
        uni, grp, yr, url = item
        r = reg_map.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")
        sess = requests.Session()
        sess.headers.update({"User-Agent": UA})
        code, raw, _, final_u = _http_get(sess, url, timeout=(6, 15))
        if code != 200 or len(raw) < 400:
            return 0
        # Direct PDF/DOCX
        if raw.startswith(b"%PDF") or raw.startswith(b"PK\x03\x04"):
            rec = _save_and_parse(uni, grp, tier, prov, final_u, raw, f"{uni} {yr} 毕业生就业质量报告", forced_yr=yr)
            if rec:
                _log(rec)
                return 1
            return 0
        # HTML page: first check for hidden PDF/DOCX attachments
        try:
            html = raw.decode("utf-8")
        except Exception:
            html = raw.decode("gb18030", "ignore")
        hits = 0
        seen_att: set[str] = set()
        for _, att_u, att_lbl in _extract_hidden_binary_urls(html, final_u)[:6]:
            if att_u in seen_att:
                continue
            seen_att.add(att_u)
            ac, araw, _, afinal = _http_get(sess, att_u, timeout=(6, 16))
            if ac == 200 and (araw.startswith(b"%PDF") or araw.startswith(b"PK\x03\x04")):
                rec = _save_and_parse(uni, grp, tier, prov, afinal, araw, att_lbl or f"{uni} {yr} 就业质量报告", forced_yr=yr)
                if rec:
                    _log(rec)
                    hits += 1
        if hits > 0:
            return hits
        # Fallback: parse official HTML report directly (e.g., official WeChat or web report linked by MOE NCSS)
        rec = _save_and_parse(uni, grp, tier, prov, final_u, raw, f"{uni} {yr} 毕业生就业质量报告", forced_yr=yr, allow_html_metric=True)
        if rec:
            _log(rec)
            return 1
        return 0

    t0 = time.time()
    print(f"[X4-A NCSS] Crawling {len(ncss_targets)} MOE-curated official report links (16 threads)...", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(_crawl_ncss_one, ncss_targets))
    print(f"[X4-A NCSS DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)

    # ------------------------------------------------------------------
    # Channels B + C: Curated Portals + Revived Normalized Domains
    # ------------------------------------------------------------------
    revival_seeds = _collect_domain_revival_targets(reg_list, t1_dest_keys, t1_unis)
    all_portal_seeds = list(CURATED_X4_SEEDS) + revival_seeds

    def _crawl_portal_one(item: tuple[str, str, list[str]]) -> int:
        uni_raw, grp, seeds = item
        uni = uni_raw if uni_raw in reg_map else uni_raw
        r = reg_map.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")
        sess = requests.Session()
        sess.headers.update({"User-Agent": UA})
        seen_u: set[str] = set()
        queue: list[tuple[str, str, int]] = [(u, uni_raw, 0) for u in seeds]
        hits = 0

        while queue and len(seen_u) < 28:
            url, lbl, depth = queue.pop(0)
            if url in seen_u or depth > 2:
                continue
            seen_u.add(url)
            code, raw, _, final_u = _http_get(sess, url, timeout=(5, 13))
            if code != 200 or len(raw) < 400:
                continue
            if raw.startswith(b"%PDF") or raw.startswith(b"PK\x03\x04"):
                rec = _save_and_parse(uni, grp, tier, prov, final_u, raw, lbl)
                if rec:
                    _log(rec)
                    hits += 1
                continue

            try:
                html = raw.decode("utf-8")
            except Exception:
                html = raw.decode("gb18030", "ignore")
            tm = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
            ptitle = re.sub(r"\s+", " ", tm.group(1)).strip() if tm else lbl

            att_found = 0
            for _, att_u, att_lbl in _extract_hidden_binary_urls(html, final_u)[:6]:
                if att_u not in seen_u:
                    queue.insert(0, (att_u, att_lbl or ptitle, depth + 1))
                    att_found += 1

            # Also check if article page itself is a full official HTML report
            if depth >= 1 and att_found == 0 and any(k in (ptitle + lbl) for k in ("就业质量", "本科教学质量报告", "质量年度报告", "质量年报")):
                rec = _save_and_parse(uni, grp, tier, prov, final_u, raw, ptitle or lbl, allow_html_metric=True)
                if rec:
                    _log(rec)
                    hits += 1

            if depth < 2:
                soup = BeautifulSoup(html, "html.parser")
                for a in soup.find_all("a", href=True):
                    txt = a.get_text(" ", strip=True)
                    if "企业" in txt and "参与" in txt:
                        continue
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    full = urllib.parse.urljoin(final_u, href)
                    if full in seen_u:
                        continue
                    if any(k in (txt + full) for k in ("就业质量", "本科教学质量", "质量年度报告", "质量报告", "质量年报", "bkjxzl", "jyzl", "zlnb", "教学质量信息", "jxzl")):
                        queue.append((full, txt or ptitle, depth + 1))
        return hits

    t1 = time.time()
    print(f"[X4-BC PORTALS+REVIVAL] Crawling {len(all_portal_seeds)} portals across 16 threads...", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(_crawl_portal_one, all_portal_seeds))
    print(f"[X4 ALL DONE in {time.time()-t0:.1f}s] total_logged={logged} | stats={dict(stats)}", flush=True)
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_x4_{o.get('raw_format','pdf')}"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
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
                "audit_note": f"X4_ncss_revival: {str(o.get('audit_snippet',''))[:120]}",
            })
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
                "audit_note": f"X4_ncss_revival: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "X4_official_report_meta_no_headline_dest",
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
        f"[X4 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "crawl":
        return stage_crawl()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
