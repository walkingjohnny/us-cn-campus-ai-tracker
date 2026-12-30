#!/usr/bin/env python3
"""
campaign_z4_curated_2024_2026_google_blitz.py
=============================================
Campaign Z4 (Round 4 of Z-series 10-Round Sweep):
  55+ verified freshly discovered 2024-2026 official `.edu.cn` & `.gov.cn` portals
  across Elite-141 (西安交通大学 2025, 广西大学 2025, 华东理工大学 2025),
  Regular Undergrad (山东科技大学 2025, 山东财经大学 2025, 湖北工程学院 2025,
  陕西科技大学 2025, 武汉工程大学 2025, 上海电力大学 2025, 浙江财经大学 2025,
  浙江万里学院 2025, 浙江科技大学 2025, 东北石油大学 2025, 青岛农业大学 2025,
  北师香港浸会大学 2025, 青岛电影学院 2024, etc.), AND Vocational 2024-2025
  (深圳职业技术大学 2025, 顺德职业技术大学 2025, 深圳信息职业技术大学 2025,
  重庆城市管理职业大学 2025, 青岛职业技术学院 2025, 长春职业技术大学 2025,
  珠海城市职业技术学院 2024/2025, 泰州职业技术学院 2024/2025, 南京城市职业学院 2024,
  四川商务职业学院 2024, 长江工程职业技术学院 2024, 茂名职业技术学院 2024, etc.).

  Full support for PDF, DOCX, legacy .doc (antiword), .zip bundles, AND VSB
  multi-page JPEG-gallery -> lossless PDF assembly for MinerU VLM!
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
from campaign_v1_elite_and_zerot1_breakthrough import _http_get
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

OUT_DIR = ROOT / "data" / "campaign_z" / "z4"
FETCH_JSONL = OUT_DIR / "z4_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

CURATED_Z4: list[tuple[str, str, list[str]]] = [
    # --- Elite-141 & Regular Undergrad 2024-2026 ---
    ("西安交通大学", "UG", ["http://xxgk.xjtu.edu.cn/info/1059/9535.htm"]),
    ("广西大学", "UG", ["https://dwxwgk.gxu.edu.cn/info/1110/8890.htm"]),
    ("华东理工大学", "UG", ["https://shpg.ecust.edu.cn/2026/0813/c13989a192727/page.htm"]),
    ("山东科技大学", "UG", [
        "https://xxgk.sdust.edu.cn/info/1065/2006.htm",
        "https://xxgk.sdust.edu.cn/jxzl/bkjxzlbg.htm",
    ]),
    ("山东财经大学", "UG", ["http://xxgk.sdufe.edu.cn/info/1176/2771.htm"]),
    ("山东财经大学燕山学院", "UG", ["https://ysbgs.sdufe.edu.cn/info/1138/4469.htm"]),
    ("湖北工程学院", "UG", ["https://xxgk.hbeu.edu.cn/info/2405/24743.htm"]),
    ("青岛电影学院", "UG", ["http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=c9ee028591cc41a998c75bc5e6d359c3.pdf"]),
    ("陕西科技大学", "UG", ["https://xxgk.sust.edu.cn/__local/A/0B/AA/CEAB62DD97240385CEF7742F1F5_EE14C4C6_5A007A.pdf"]),
    ("武汉工程大学", "UG", ["https://xxgk.wit.edu.cn/info/1210/8727.htm"]),
    ("浙江万里学院", "UG", [
        "https://career.zwu.edu.cn/4e/8c/c8883a216716/page.htm",
        "https://career.zwu.edu.cn/jyzlbg/list.htm",
    ]),
    ("广东工商职业技术大学", "UG", ["https://jyzd.gdbtu.edu.cn/info/1402/5952.htm"]),
    ("浙江财经大学", "UG", ["https://zccareer.zufe.edu.cn/news/view/aid/417589/tag/cyxz"]),
    ("浙江科技大学", "UG", ["https://job.zust.edu.cn/newsDetail/368dc79e0fe24669a8796a73729856fd"]),
    ("上海电力大学", "UG", ["https://xxgk.shiep.edu.cn/30/13/c6185a274451/page.htm"]),
    ("北京师范大学-香港浸会大学联合国际学院", "UG", [
        "https://www.bnbu.edu.cn/virtual_attach_file.vsb?afc=6nl7_8M4Q2U8LPMFNMkMRvZMmLZMz99DnlW7M467MN7Dn7C0gihFp2hmCIa0UYyDLYy8LYyZolQ7L8WRUlUaM8LDU4CiU49iMz-DLzLDMNVFUllDnmrRUzQFLzMRM8CPgjfNQmOeLmGYMk8YLR-ibqDtbpt8bXYObE_nbXIQbqDtEgSwEC_ubw/TbQ2HgjfNQmOe6ITmCDZ0qIbtpYyPLz7sg47YLzUagtA8pUAcc&oid=1678407622&tid=1117&nid=12140&e=.pdf",
        "https://www.bnbu.edu.cn/xxgk.htm",
    ]),
    ("东北石油大学", "UG", ["https://jxzlzx.nepu.edu.cn/info/1067/3418.htm"]),
    ("青岛农业大学", "UG", ["https://jw.qau.edu.cn/content/glpg/6d7b0a8a5675451aa4f51b068e7225d5"]),
    ("安徽文达信息工程学院", "UG", [
        "https://www.wenda.edu.cn/jy/upload/file/20250218/20250218104513_80043.pdf",
        "https://www.wenda.edu.cn/bgs/m/info_104106.html",
    ]),
    ("成都体育学院", "UG", ["https://jxzlpgzx.cdsu.edu.cn/"]),
    ("湖北科技学院", "UG", ["https://xxgkw.hbust.edu.cn/info/1179/2839.htm"]),
    ("山东工商学院", "UG", ["https://xxgk.sdtbu.edu.cn/info/1017/2933.htm"]),
    ("安徽新华学院", "UG", ["https://pjb.axhu.edu.cn/"]),
    # --- Vocational 2024-2025 Official Reports ---
    ("苏州工业职业技术学院", "VOC", ["https://www.siit.edu.cn/2026/1029/c3601a116160/page.htm"]),
    ("深圳职业技术大学", "VOC", ["https://www.szpu.edu.cn/info/1157/22790.htm"]),
    ("顺德职业技术大学", "VOC", ["https://www.sdpt.edu.cn/index/zlnb_2025n.htm"]),
    ("上海出版印刷高等专科学校", "VOC", [
        "https://www.sppc.edu.cn/_t171/2025/1218/c2773a79214/page.htm",
        "https://www.sppc.edu.cn/xxgk/2026/1201/c2526a88632/page.htm",
    ]),
    ("广东省外语艺术职业学院", "VOC", ["https://www.gtcfla.edu.cn/info/1537/65724.htm"]),
    ("深圳信息职业技术大学", "VOC", ["https://www.suit-sz.edu.cn/info/1171/17996.htm"]),
    ("海南科技职业大学", "UG", [
        "https://www.hvust.edu.cn/news/newsDetail/28941",
        "https://www.hvust.edu.cn/news/newsDetail/22392",
    ]),
    ("重庆城市管理职业大学", "VOC", ["https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf"]),
    ("江西职业技术大学", "VOC", [
        "https://xxgk.jxpu.edu.cn/info/1161/1727.htm",
        "https://jyw.jxpu.edu.cn/info/1113/11332.htm",
    ]),
    ("青岛职业技术学院", "VOC", ["https://www.qtc.edu.cn/info/1162/46441.htm"]),
    ("浙江工商职业技术学院", "VOC", ["https://www.zjbti.net.cn/2026/0112/c1728a54526/page.htm"]),
    ("长春职业技术大学", "VOC", [
        "https://www.cvit.edu.cn/info/1212/2135.htm",
        "http://dddc.cvit.edu.cn/",
    ]),
    ("广西机电职业技术学院", "VOC", ["https://www.gxcme.edu.cn/zlglc/info/1147/1244.htm"]),
    ("珠海城市职业技术学院", "VOC", [
        "https://www.zhcpt.edu.cn/info/2058/86788.htm",
        "https://www.zhcpt.edu.cn/xygl/zlnb.htm",
    ]),
    ("安徽汽车职业技术学院", "VOC", ["https://www.ahavtc.edu.cn/virtual_attach_file.vsb?afc=bnzNEboRLPnR-sMe7-iMlUYU4nVM4UyPoRNsoRAknz-8LR-0gihFp2hmCIa0LSyYnSyZMSyZUNUZL4-bnzN8nRr2nmAfUl7DLRlbUNlYL46FMRQkM8UYnz6FM8L4UzNJv2nto4OYLmCsCD7bM4CsQ2UiCzlDMSbaQ2CeosXEgDTJQty0LzGYMYyPL4C4LSbw62h8c&oid=2028444086&tid=1027&nid=13631&e=.pdf"]),
    ("浙江经贸职业技术学院", "VOC", ["https://jy.zjiet.edu.cn/attachment/zjiet/ueditor/file/20250425/7800_%E6%B5%99%E6%B1%9F%E7%BB%8F%E8%B4%B8%E8%81%8C%E4%B8%9A%E6%8A%80%E6%9C%AF%E5%AD%A6%E9%99%A22024%E5%B1%8A%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E5%B9%B4%E5%BA%A6%E6%8A%A5%E5%91%8A.pdf"]),
    ("南京城市职业学院", "VOC", [
        "https://www.ncc.edu.cn/2025/1110/c5115a57715/page.htm",
        "https://zlgl.ncc.edu.cn/3682/list.htm",
    ]),
    ("山东商业职业技术学院", "VOC", ["https://www.sict.edu.cn/jg_bgs/jxzl/ndbg/2025/0522/56691.html"]),
    ("茂名职业技术学院", "VOC", ["https://www.mmpt.edu.cn/nbzlzdygj/info/1002/1153.htm"]),
    ("苏州市职业大学", "VOC", [
        "https://www.jssvc.edu.cn/xxgg/202412/P020250117458070516587.pdf",
        "https://www.jssvc.edu.cn/xxgg/",
    ]),
    ("四川商务职业学院", "VOC", ["https://www.scsw.edu.cn/ddb/info/1052/1844.htm"]),
    ("长江工程职业技术学院", "VOC", ["https://zlglc.cjit.edu.cn/info/1107/2458.htm"]),
    ("上海东海职业技术学院", "VOC", ["https://kf.esu.edu.cn/2025/0117/c5930a74182/page.htm"]),
    ("泰州职业技术学院", "VOC", ["https://www.tzpc.edu.cn/51/list.htm"]),
    ("浙江安防职业技术学院", "VOC", ["https://www.zjcst.edu.cn/UploadFile/202501/202501060042493088.pdf"]),
    ("云南机电职业技术学院", "VOC", ["https://www.ynmec.edu.cn/jwc"]),
    ("湛江幼儿师范专科学校", "VOC", ["https://www.zhjpec.edu.cn/contentList?id=zhjpec_news-382"]),
    ("江苏财经职业技术学院", "VOC", ["https://dds.jscj.edu.cn/1106/list.htm"]),
    ("广州城建职业学院", "VOC", ["https://www.gzccc.edu.cn/zlnb/zlnb2025/gzcjzyxygdzyjyzlbg_2025nd_.htm"]),
]

REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "质量年度报告",
    "本科教学质量", "就业报告", "职业教育质量",
)
NAV_KW = ("质量报告", "质量年报", "年度报告", "就业质量", "信息公开", "教学质量")


def _crawl_curated(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    seeds: list[str],
    t1_dest_keys: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

    def _try_file(furl: str, hint: str, pre_raw: bytes | None = None) -> None:
        if furl in seen_files:
            return
        seen_files.add(furl)
        raw = pre_raw
        final_url = furl
        if raw is None:
            code, raw, _, final_url = _http_get(sess, furl, timeout=(8, 22))
            if code != 200 or not raw:
                return
        res = save_and_parse_extended(
            uni, grp, tier, prov, final_url, raw, hint,
            t1_dest_keys, pdf_dir, doc_dir,
        )
        if res:
            hits.append(res)
            if res.get("status") in ("pdf_ok", "docx_ok", "doc_ok") and (res.get("metrics") or {}).get("dest_rate") is not None:
                t1_dest_keys.add((uni, int(res["cohort_year"])))

    def _visit(url: str, depth: int) -> None:
        if url in seen_pages or depth > 2:
            return
        seen_pages.add(url)
        low_u = url.lower()
        if any(ext in low_u for ext in (".pdf", ".docx", ".doc", ".zip", "downfile.jsp", "infofile_download", "virtual_attach_file.vsb")):
            _try_file(url, url)
            return

        code, raw, ct, final_url = _http_get(sess, url, timeout=(8, 16))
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
        soup = BeautifulSoup(html, "html.parser")
        title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:160]

        found_bin = False
        for _item in _extract_hidden_binary_urls(html, final_url):
            hurl = _item[1] if isinstance(_item, tuple) else _item
            hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
            if not y1mod._is_bad_link(hurl, f"{title} {hhint}"):
                _try_file(hurl, f"{title} {hhint} {hurl}")
                found_bin = True

        base_host = urllib.parse.urlparse(final_url).netloc.lower()
        base_root = ".".join(base_host.split(".")[-3:]) if base_host.endswith(".edu.cn") else ".".join(base_host.split(".")[-2:])
        next_pages: list[tuple[int, str]] = []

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
                if any(k in txt for k in REPORT_KW) or any(k in low_f for k in ("zlbg", "zlnb", "jyzl", "bkjxzl")):
                    next_pages.append((0, full))
                elif depth == 0 and any(k in txt for k in NAV_KW):
                    next_pages.append((1, full))

        if not found_bin:
            ig = try_assemble_vsb_imggallery(sess, html, final_url, title, uni, grp, tier, prov, t1_dest_keys, pdf_dir)
            if ig:
                hits.append(ig)

        next_pages.sort(key=lambda x: x[0])
        for _, nu in next_pages[:15]:
            _visit(nu, depth + 1)

    for su in seeds:
        try:
            _visit(su, 0)
        except Exception:
            continue
    return hits


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    t1_dest_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    print(f"[Z4 CURATED GOOGLE BLITZ] Crawling {len(CURATED_Z4)} verified 2024-2026 official portals (20 threads)...", flush=True)
    t0 = time.time()
    stats = Counter()
    all_rows: list[dict[str, Any]] = []
    seen_shas: set[str] = set()
    lock = threading.Lock()

    def _run_one(it: tuple[str, str, list[str]]) -> list[dict[str, Any]]:
        uni, grp, urls = it
        info = reg.get(uni, {})
        tier = info.get("uni_tier", "普通本科" if grp == "UG" else "高职专科")
        prov = info.get("province", "")
        return _crawl_curated(uni, grp, tier, prov, urls, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        futs = {ex.submit(_run_one, it): it for it in CURATED_Z4}
        for fut in concurrent.futures.as_completed(futs):
            try:
                rows = fut.result()
            except Exception:
                continue
            with lock:
                for row in rows:
                    sha = row.get("sha256", "")
                    if sha and sha in seen_shas:
                        continue
                    seen_shas.add(sha)
                    all_rows.append(row)
                    stats[row.get("status", "other")] += 1
                    print(
                        f"  [Z4-HIT] {row['uni_name_cn']} ({row['group']}) {row['cohort_year']} | "
                        f"{row['status']} | dest={(row.get('metrics') or {}).get('dest_rate')} | {row['source_url'][:85]}",
                        flush=True,
                    )

    with FETCH_JSONL.open("w", encoding="utf-8") as f:
        for row in all_rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"[Z4 CRAWL DONE in {time.time()-t0:.1f}s] artifacts={len(all_rows)} stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Z4 MERGE] Missing z4_fetched.jsonl", flush=True)
        return 1
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    t1_unis_before = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    voc_df = pd.read_parquet(VOC_PQ)
    voc_keys = {(str(r["uni_name_cn"]), int(r["cohort_year"])) for _, r in voc_df.iterrows()}

    added_dest = upgraded_t2 = upgraded_t1 = added_meta = 0
    new_t1_unis: set[str] = set()
    by_gy = Counter()
    new_voc_rows: list[dict[str, Any]] = []

    for ln in FETCH_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "doc_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_z4_{o.get('raw_format','pdf')}"

        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1 += 1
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
                "audit_note": f"Z4_curated_google_2426: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"Z4_curated_google_2426: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Z4_official_report_meta_no_headline_dest",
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
        f"[Z4 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1} | added_meta_T1={added_meta} | "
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
