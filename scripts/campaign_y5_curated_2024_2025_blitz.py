#!/usr/bin/env python3
"""
campaign_y5_curated_2024_2025_blitz.py
======================================
Campaign Y5 (Round 5 of 10-Round Sweep):
  Curated freshly discovered 2024-2026 official `.edu.cn` / `.cn` portals across
  both Regular Undergrad (incl. Elite-141 985/211 + Zero-T1 joint/public UG) and
  Vocational colleges (2024-2025/2026 quality reports), strictly primary sources only.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import pathlib
import sys
import threading
import time
import urllib.parse
from collections import Counter
from typing import Any

import pandas as pd
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_y" / "y5"
FETCH_JSONL = OUT_DIR / "y5_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

CURATED_PORTALS: list[tuple[str, str, list[str]]] = [
    # --- Elite-141 & High-Priority Regular Undergrad 2024-2026 ---
    ("华东师范大学", "UG", [
        "https://xxgk.ecnu.edu.cn/11842/list.htm",
        "https://xxgk.ecnu.edu.cn/11889/list.htm",
    ]),
    ("中国地质大学（北京）", "UG", [
        "https://jwc.cugb.edu.cn/zlpj/zlbg/",
        "https://xxgk.cugb.edu.cn/",
    ]),
    ("北京理工大学", "UG", [
        "https://xxgk.bit.edu.cn/docs/2023-12/fc2ba3fae6214f03b13ce8ef0bc454c5.pdf",
        "https://xxgk.bit.edu.cn/",
    ]),
    ("香港中文大学（深圳）", "UG", [
        "https://career.cuhk.edu.cn/attachment/careercuhk/ueditor/file/20260228/3244_%E9%A6%99%E6%B8%AF%E4%B8%AD%E6%96%87%E5%A4%A7%E5%AD%A6%EF%BC%88%E6%B7%B1%E5%9C%B3%EF%BC%892025%E5%B1%8A%E5%9B%BD%E5%86%85%E7%BB%9F%E6%8B%9B%E6%9C%AC%E7%A7%91%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A.pdf",
        "https://career.cuhk.edu.cn/",
    ]),
    ("宁波诺丁汉大学", "UG", [
        "https://www.nottingham.edu.cn/cn/information-disclosure/documents/items/ug-teaching-quality-report/2023-2024-ug-teaching-quality-report.pdf",
        "https://www.nottingham.edu.cn/cn/information-disclosure/documents/items/ug-teaching-quality-report/2024-2025-ug-teaching-quality-report.pdf",
        "https://www.nottingham.edu.cn/cn/information-disclosure/documents/items/ug-teaching-quality-report/2022-2023-ug-teaching-quality-report.pdf",
        "https://www.nottingham.edu.cn/cn/information-disclosure/documents/items/ug-teaching-quality-report/2021-2022-ug-teaching-quality-report.pdf",
        "https://www.nottingham.edu.cn/cn/information-disclosure/annualreport/annual-report-24-25.aspx",
        "https://www.nottingham.edu.cn/cn/information-disclosure/index.aspx",
        "https://www.nottingham.edu.cn/cn/careers/2019-careers-report.aspx",
        "https://www.nottingham.edu.cn/cn/careers/2020-careers-report.aspx",
    ]),
    ("昆山杜克大学", "UG", [
        "https://careerservices.dukekunshan.edu.cn/zh-hans/%E9%9B%87%E4%B8%BB%E5%90%88%E4%BD%9C-%E6%AF%95%E4%B8%9A%E7%94%9F%E5%8D%87%E5%AD%A6%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A/",
        "https://ugstudies.dukekunshan.edu.cn/reports/",
        "https://news.dukekunshan.edu.cn/zh-hans/campus-news/class-of-2024-graduates-move-on-to-prestigious-careers-and-programs/",
        "https://news.dukekunshan.edu.cn/zh-hans/campus-news/duke-kunshan-university-undergradaute-career-report-2024/",
        "https://news.dukekunshan.edu.cn/zh-hans/campus-news/what-duke-kunshans-first-undergraduate-class-did-next/",
    ]),
    ("深圳北理莫斯科大学", "UG", [
        "https://www.smbu.edu.cn/rcpy/jyjx/jxzlypg/zlnb.htm",
        "https://www.smbu.edu.cn/info/1416/105381.htm",
        "https://gradadmissions.smbu.edu.cn/szjy/jyzlbg.htm",
    ]),
    ("温州肯恩大学", "UG", [
        "https://www.wku.edu.cn/sites/main.prod.dpmgr.wku.edu.cn/files/2024-03/0319-wenzhoukenendaxue2021-2022xuenianbenkejiaoxuezhiliangbaogao.pdf",
        "https://www.wku.edu.cn/zh-hans/xin-xi-gong-kai",
    ]),
    ("山西师范大学", "UG", [
        "https://xxgk.sxnu.edu.cn/jbxx/jxykyxx.htm",
        "https://jyzlpg.sxnu.edu.cn/info/1541/1811.htm",
    ]),
    ("福建理工大学", "UG", [
        "https://xxgk.fjut.edu.cn/",
    ]),
    ("山东中医药大学", "UG", [
        "https://xxgk.sdutcm.edu.cn/flgg/jxzl1.htm",
        "https://xxgk.sdutcm.edu.cn/",
    ]),
    ("山东交通学院", "UG", [
        "https://xxgk.sdjtu.edu.cn/xxgklm/jxzlxx.htm",
        "https://zlglbgs.sdjtu.edu.cn/zljk/jxzlpj.htm",
    ]),
    ("新乡医学院", "UG", [
        "https://www.hamu.edu.cn/__local/2/52/06/60DA00714B5D0A8769DB9362388_CEC115EC_D8B28.pdf?e=.pdf",
        "https://xxgk.hamu.edu.cn/",
        "https://www.hamu.edu.cn/xxgk.htm",
        "https://jwc.hamu.edu.cn/",
    ]),
    ("成都医学院", "UG", [
        "https://jwc.cmc.edu.cn/content.jsp?urltype=news.NewsContentUrl&wbtreeid=2026&wbnewsid=6530",
        "https://xxgk.cmc.edu.cn/",
        "https://jwc.cmc.edu.cn/",
    ]),
    ("西华大学", "UG", [
        "http://zb.xhu.edu.cn/e3/2a/c7891a189226/page.htm",
        "https://xxgk.xhu.edu.cn/",
        "https://jwc.xhu.edu.cn/",
    ]),
    ("昌吉学院", "UG", [
        "https://www.cjc.edu.cn/xxgk.htm",
    ]),
    ("贵州商学院", "UG", [
        "https://www.gzcc.edu.cn/jypgzx/",
    ]),
    ("福建江夏学院", "UG", [
        "https://dzb.fjjxu.edu.cn/xxgk/list.htm",
        "https://xxgk.fjjxu.edu.cn/",
    ]),
    ("山东工商学院", "UG", [
        "https://xxgk.sdtbu.edu.cn/info/1017/2933.htm",
        "https://xxgk.sdtbu.edu.cn/",
    ]),
    ("上海海洋大学", "UG", [
        "https://xxgk.shou.edu.cn/2026/0220/c8041a350507/page.htm",
        "https://xxgk.shou.edu.cn/8041/list.htm",
    ]),
    ("湖北科技学院", "UG", [
        "https://xxgkw.hbust.edu.cn/info/1179/2839.htm",
        "https://xxgkw.hbust.edu.cn/",
    ]),
    ("新乡工程学院", "UG", [
        "https://www.xxgc.edu.cn/xxgk/bysjyzlbg.htm",
        "https://www.xxgc.edu.cn/xxgk.htm",
    ]),
    ("安庆师范大学", "UG", [
        "https://jy.aqnu.edu.cn/xxgk.htm",
        "https://xxgk.aqnu.edu.cn/",
    ]),
    ("湖北汽车工业学院", "UG", [
        "https://xxgk.huat.edu.cn/info/1052/2303.htm",
        "https://xxgk.huat.edu.cn/",
    ]),
    ("武汉科技大学", "UG", [
        "https://xxgk.wust.edu.cn/kjfw/jxzlxx/bkjxzlbg/bkjxzlbg.htm",
    ]),
    ("青岛科技大学", "UG", [
        "https://xxgk.qust.edu.cn/gksx/jxzl/bkjxzlbg.htm",
    ]),
    ("安徽信息工程学院", "UG", [
        "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0",
        "https://xxgk.aiit.edu.cn/",
    ]),
    ("榆林学院", "UG", [
        "https://fzghc.yulinu.edu.cn/info/1057/86470.htm",
        "https://fzghc.yulinu.edu.cn/",
    ]),
    ("成都体育学院", "UG", [
        "https://jxzlpgzx.cdsu.edu.cn/",
        "https://xxgk.cdsu.edu.cn/",
    ]),
    ("深圳大学", "UG", [
        "https://xxgk.szu.edu.cn/jxzl1/bkjxzlbg.htm",
    ]),
    ("白城师范学院", "UG", [
        "https://zpzx.bcnu.edu.cn/zlpj.htm",
        "https://xxgk.bcnu.edu.cn/",
    ]),
    ("山西电子科技学院", "UG", [
        "https://www.sxdzkj.edu.cn/xxgkw/",
    ]),
    ("昆明理工大学", "UG", [
        "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf",
    ]),
    # --- Vocational 2024-2026 Quality & Employment Reports ---
    ("焦作大学", "VOC", [
        "https://zlfzc.jzu.edu.cn/info/1163/1679.htm",
        "https://zlfzc.jzu.edu.cn/",
    ]),
    ("山东胜利职业学院", "VOC", [
        "http://www.sdslvc.edu.cn/ztzl/jsgcsbwz/ndzlbg.htm",
    ]),
    ("邯郸科技职业学院", "VOC", [
        "https://www.hdkz.edu.cn/news/xxgk/",
    ]),
    ("湖北职业技术学院", "VOC", [
        "https://www.hbvtc.edu.cn/rcpy/zlndbg.htm",
    ]),
    ("河北轨道运输职业技术学院", "VOC", [
        "https://www.hbgdys.cn/xxgk1/zlnb/index.htm",
    ]),
    ("渤海船舶职业学院", "VOC", [
        "https://www.bhsvc.edu.cn/xwdt/xygg.htm",
    ]),
    ("辽宁职业学院", "VOC", [
        "https://www.lnvc.edu.cn/news-list-niandubaogao.html",
    ]),
    ("云南国土资源职业学院", "VOC", [
        "https://fzgh.yngtxy.edu.cn/info/1092/1278.htm",
        "https://fzgh.yngtxy.edu.cn/",
    ]),
    ("昆明冶金高等专科学校", "VOC", [
        "https://www.kmyz.edu.cn/nbzlbzzx/kunmingyejingaodengzhuankexuexiao2025nianduzhiyejiaoyuzhiliangbaogao.pdf",
        "https://www.kmyz.edu.cn/",
    ]),
    ("南宁职业技术学院", "VOC", [
        "https://www.nnvtu.edu.cn/xwzx/xxgk2.htm",
    ]),
    ("苏州工业园区职业技术学院", "VOC", [
        "https://www.ivt.edu.cn/xinxigongkai/ndbg.htm",
    ]),
    ("江西职业技术大学", "VOC", [
        "https://jyw.jxpu.edu.cn/info/1113/11332.htm",
        "https://jyw.jxpu.edu.cn/info/1012/2806.htm",
    ]),
    ("兰州资源环境职业技术大学", "VOC", [
        "https://www.lzre.edu.cn/jyjx/zlnb.htm",
    ]),
    ("唐山幼儿师范高等专科学校", "VOC", [
        "https://www.tsyzh.edu.cn/zlnb.htm",
    ]),
    ("苏州市职业大学", "VOC", [
        "https://www.jssvc.edu.cn/xxgg/",
    ]),
    ("辽宁轻工职业学院", "VOC", [
        "https://www.lnli.edu.cn/index/tzgg.htm",
    ]),
    ("广州城建职业学院", "VOC", [
        "https://jypd.gzccc.edu.cn/__local/E/E9/7D/8CFFB09C9F27EB57EA73FB4522B_40A3F2F6_123065.pdf",
    ]),
]

REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "年度报告",
    "质量年度报告", "职业教育质量", "去向落实", "就业报告",
    "careers-report", "quality-report", "employment", "毕业生升学就业",
)
NAV_KW = (
    "信息公开", "教学质量", "质量报告", "就业质量", "质量年报", "年度报告",
    "质量保障", "教学评估", "教育教学", "人才培养", "本科教学", "学生事务",
    "公开目录", "招生就业", "reports", "information-disclosure", "教学与科研",
)


UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


def _crawl_one(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    seed_urls: list[str],
    t1_dest_keys: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    import requests
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    is_ug = grp == "UG"

    def _try_file(furl: str, hint: str, pre_raw: bytes | None = None) -> None:
        if furl in seen_files:
            return
        seen_files.add(furl)
        raw = pre_raw
        final_url = furl
        if raw is None:
            code, raw, _, final_url = _http_get(sess, furl, timeout=(8, 20))
            if code != 200 or not raw:
                return
        res = y1mod._save_and_parse_missing(uni, grp, tier, prov, final_url, raw, hint, t1_dest_keys)
        if res:
            hits.append(res)
            if res.get("status") in ("pdf_ok", "docx_ok") and res.get("metrics", {}).get("dest_rate") is not None:
                t1_dest_keys.add((uni, int(res["cohort_year"])))

    def _visit(url: str, depth: int) -> None:
        if url in seen_pages or depth > 3:
            return
        seen_pages.add(url)
        low_u = url.lower()
        if any(ext in low_u for ext in (".pdf", ".docx", ".doc", "infofile_download", "downloadattach", "downfile.jsp")):
            _try_file(url, url)
            return

        code, raw, ct, final_url = _http_get(sess, url, timeout=(8, 15))
        if code != 200 or not raw:
            return
        ct = (ct or "").lower()
        if raw[:5] == b"%PDF-" or raw[:4] == b"PK\x03\x04" or "pdf" in ct or "word" in ct:
            _try_file(final_url, final_url, pre_raw=raw)
            return

        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:160]

        for _item in _extract_hidden_binary_urls(html, final_url):
            hurl = _item[1] if isinstance(_item, tuple) else _item
            hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
            if not y1mod._is_bad_link(hurl, f"{title} {hhint}"):
                _try_file(hurl, f"{title} {hhint} {hurl}")

        next_pages: list[tuple[int, str]] = []
        base_host = urllib.parse.urlparse(final_url).netloc.lower()
        base_root = ".".join(base_host.split(".")[-3:]) if base_host.endswith(".edu.cn") else ".".join(base_host.split(".")[-2:])

        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
                continue
            txt = a.get_text(" ", strip=True)
            full = urllib.parse.urljoin(final_url, href)
            if y1mod._is_bad_link(full, txt):
                continue
            low_f = full.lower()
            is_bin = any(k in low_f for k in (".pdf", ".docx", ".doc", "downloadattach", "virtual_attach", "downfile", "download.jsp", "infofile_download"))
            if is_bin:
                if y1mod._is_good_report_hint(txt, full) or any(k in title for k in REPORT_KW) or depth >= 1:
                    _try_file(full, f"{title} {txt}")
            elif depth < 3:
                fhost = urllib.parse.urlparse(full).netloc.lower()
                if base_root and not fhost.endswith(base_root):
                    continue
                if any(k in txt for k in REPORT_KW) or any(k in low_f for k in ("zlbg", "zlnb", "jyzl", "bkjxzl", "careers-report", "quality-report")):
                    next_pages.append((0, full))
                elif depth == 0 and any(k in txt for k in NAV_KW):
                    next_pages.append((1, full))

        # Official HTML summary report fallback (DKU / UNNC / XHU / etc.)
        if any(k in (title + " " + final_url) for k in REPORT_KW):
            page_txt = soup.get_text("\n", strip=True)
            if len(page_txt) >= 350 and any(k in page_txt for k in ("就业率", "落实率", "去向落实", "就业质量", "升学")):
                yr = _infer_year(title + "\n" + page_txt[:1500], final_url)
                if yr and 2018 <= yr <= 2026 and (uni, yr) not in t1_dest_keys:
                    metrics, snip = parse_text_upgraded(page_txt, yr, is_ug)
                    m = _norm_metrics(metrics)
                    if m.get("dest_rate") is not None:
                        UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
                        sha = hashlib.sha256(raw).hexdigest()
                        fp = UG_HTML_DIR / f"{uni}_{yr}_{sha[:8]}.html"
                        fp.write_bytes(raw)
                        hits.append({
                            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
                            "cohort_year": yr, "source_url": final_url, "sha256": sha,
                            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "html",
                            "raw_bytes": len(raw), "status": "html_ok", "metrics": m,
                            "audit_snippet": (snip or title)[:120],
                        })
                        t1_dest_keys.add((uni, yr))

        next_pages.sort(key=lambda x: x[0])
        for _, nu in next_pages[:20]:
            _visit(nu, depth + 1)

    for su in seed_urls:
        try:
            _visit(su, 0)
        except Exception:
            continue
    return hits


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR, UG_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)

    # Point y1mod dirs strictly to Y5 dirs
    y1mod.UG_PDF_DIR = UG_PDF_DIR
    y1mod.VOC_PDF_DIR = VOC_PDF_DIR
    y1mod.UG_DOC_DIR = UG_DOC_DIR
    y1mod.VOC_DOC_DIR = VOC_DOC_DIR

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    t1_dest_keys: set[tuple[str, int]] = set()
    for r in panel:
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None:
            t1_dest_keys.add((r["uni_name_cn"], int(r["cohort_year"])))

    print(f"[Y5 CURATED BLITZ] Crawling {len(CURATED_PORTALS)} verified official 2024-2026 portals (16 threads)...", flush=True)
    t0 = time.time()
    stats = Counter()
    all_rows: list[dict[str, Any]] = []
    seen_shas: set[str] = set()
    lock = threading.Lock()

    def _run_one(item: tuple[str, str, list[str]]) -> list[dict[str, Any]]:
        uni, grp, urls = item
        info = reg.get(uni, {})
        tier = info.get("uni_tier", "普通本科" if grp == "UG" else "高职专科")
        prov = info.get("province", "")
        return _crawl_one(uni, grp, tier, prov, urls, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        futs = {ex.submit(_run_one, it): it for it in CURATED_PORTALS}
        for fut in concurrent.futures.as_completed(futs):
            uni, grp, _ = futs[fut]
            try:
                rows = fut.result()
            except Exception as e:
                print(f"  [Y5-ERR] {uni}: {e}", flush=True)
                continue
            with lock:
                for row in rows:
                    sha = row.get("sha256", "")
                    if sha and sha in seen_shas:
                        continue
                    seen_shas.add(sha)
                    all_rows.append(row)
                    stats[row.get("status", "other")] += 1
                    dr = (row.get("metrics") or {}).get("dest_rate")
                    print(
                        f"  [Y5-HIT] {row['uni_name_cn']} ({row['group']}) {row['cohort_year']} | "
                        f"{row['status']} | dest={dr} | {row['source_url'][:95]}",
                        flush=True,
                    )

    with FETCH_JSONL.open("w", encoding="utf-8") as f:
        for row in all_rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

    print(f"[Y5 CRAWL DONE in {time.time()-t0:.1f}s] artifacts={len(all_rows)} stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Y5 MERGE] Missing y5_fetched.jsonl", flush=True)
        return 1

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    t1_unis_before = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}

    voc_df = pd.read_parquet(VOC_PQ)
    voc_keys = {(str(r["uni_name_cn"]), int(r["cohort_year"])) for _, r in voc_df.iterrows()}

    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    new_t1_unis: set[str] = set()
    by_gy = Counter()
    new_voc_rows: list[dict[str, Any]] = []

    for ln in FETCH_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "html_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_y5_{o.get('raw_format','pdf')}"

        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                    by_gy[(o["group"], yr)] += 1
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
                "audit_note": f"Y5_curated_2425: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
            if uni not in t1_unis_before:
                new_t1_unis.add(uni)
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
                "audit_note": f"Y5_curated_2425: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Y5_official_report_meta_no_headline_dest",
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
            if uni not in t1_unis_before:
                new_t1_unis.add(uni)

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
        f"[Y5 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | "
        f"new_voc_2425={len(new_voc_rows)} | new_t1_unis={len(new_t1_unis)} ({sorted(new_t1_unis)}) | "
        f"by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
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
