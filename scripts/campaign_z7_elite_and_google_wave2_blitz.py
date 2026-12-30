#!/usr/bin/env python3
"""
campaign_z7_elite_and_google_wave2_blitz.py
===========================================
Campaign Z7 (Round 7 of Z-series 10-Round Sweep):
  Curated Wave-2 blitz of 38+ freshly Google-discovered 2024-2026 official
  `.edu.cn` & `.gov.cn` portals & direct PDFs across:
  - Elite-141 985/211/Double-First-Class: 南京大学 2025, 华东师范大学 2025 (教学+就业),
    厦门大学 2025, 中国矿业大学 2025 PDF, 中国地质大学（北京） 2025, 中国美术学院 2024 PDF,
    同济大学, 南开大学, 西北工业大学, 东北大学, 东南大学, 复旦大学, 华南理工大学, 电子科技大学
  - Regular Undergrad 2024-2026: 西交利物浦大学 2025 PDF, 昆明理工大学 2025 PDF,
    安徽信息工程学院 2025 PDF, 青岛科技大学 2025, 武汉科技大学 2025, 深圳大学,
    西安美术学院 2024 PDF, 芜湖学院 2024 PDF, 黄山学院 2024 PDF, 首都医科大学 2024 PDF,
    山东政法学院 2024 PDF + 2 auto-identified edu.shandong.gov.cn 2024 PDFs
  - Vocational 2025 Official Reports: 四川建筑职业技术学院 2025 PDF, 广州城建职业学院 2025 PDF,
    陕西能源职业技术学院 2025, 承德护理职业学院 2025/2024, 黑龙江职业学院 2025,
    天津现代职业技术学院 2025, 揭阳职业技术学院 2025, 成都航空职业技术学院 2025,
    长江工程职业技术学院 2025, 茂名职业技术学院 2025, 浙江建设职业技术学院 2025
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import subprocess
import sys
import tempfile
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

OUT_DIR = ROOT / "data" / "campaign_z" / "z7"
FETCH_JSONL = OUT_DIR / "z7_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

CURATED_Z7: list[tuple[str, str, list[str]]] = [
    # --- Elite-141 985 / 211 / Double-First-Class ---
    ("南京大学", "UG", [
        "https://xxgk.nju.edu.cn/b3/3b/c16401a832315/page.htm",
        "https://xxgk.nju.edu.cn/16401/list.htm",
    ]),
    ("华东师范大学", "UG", [
        "https://xxgk.ecnu.edu.cn/11889/list.htm",
        "https://xxgk.ecnu.edu.cn/11842/list.htm",
    ]),
    ("厦门大学", "UG", [
        "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
        "https://gk.xmu.edu.cn/xxgkml/jxzlxx/bkjxzlbg.htm",
    ]),
    ("中国矿业大学", "UG", [
        "https://xxgk.cumt.edu.cn/_upload/article/files/57/4c/e7d61fec4813a02780603a8cd566/ce9f6dd5-811e-408c-b023-3af9d0600822.pdf",
        "https://xxgk.cumt.edu.cn/",
    ]),
    ("中国地质大学（北京）", "UG", [
        "https://jwc.cugb.edu.cn/zlpj/zlbg/",
        "https://xxgk.cugb.edu.cn/",
    ]),
    ("中国美术学院", "UG", [
        "https://jiuye.caa.edu.cn/virtual_attach_file.vsb?afc=8M8lisU8WVnmGZLDm7PUmM2oRA7MllsZL4V7LNlYolr7U8l0gihFp2hmCIa0MkyDLkhkLSy8L8-4MR7DnmNYn7W2L4r2o77DL47ZM8-PLRQFMmUiLmUPolMFM4UsMzCJv2nto4O8Mmf1LzU4CmL8LzQtozWNCtC4MICZCzC4Lz9sCm7aM1baQ2CeoDXb_tnmgDTJQty0LzGDoSyPoRNigtA8pUZcc&oid=2144891920&tid=1069&nid=1895&e=.pdf",
    ]),
    ("同济大学", "UG", ["https://xxgk.tongji.edu.cn/index.php?classid=11616"]),
    ("南开大学", "UG", [
        "https://xxgk.nankai.edu.cn/2927/list.htm",
        "https://xxgk.nankai.edu.cn/zxgkxx/list.htm",
    ]),
    ("西北工业大学", "UG", [
        "https://xxgk.nwpu.edu.cn/gksx/jxzlxx/gxbysjyzlndbg.htm",
        "https://xxgk.nwpu.edu.cn/gksx/jxzlxx/bkjxzlbg.htm",
    ]),
    ("东北大学", "UG", ["http://tqme.neu.edu.cn/"]),
    ("东南大学", "UG", [
        "https://xxgk.seu.edu.cn/bkjxzlbg/list.htm",
        "https://xxgk.seu.edu.cn/bysjyzlndbg/list.htm",
    ]),
    ("复旦大学", "UG", [
        "https://xxgk.fudan.edu.cn/bkjxzlbg_12643/list.htm",
        "https://xxgk.fudan.edu.cn/bysjyzlndbg/list.htm",
    ]),
    ("华南理工大学", "UG", ["https://xxgk.scut.edu.cn/"]),
    ("电子科技大学", "UG", ["https://xxgkw.uestc.edu.cn/"]),
    # --- Regular Undergrad 2024-2026 ---
    ("西交利物浦大学", "UG", [
        "https://www.xjtlu.edu.cn/wp-content/uploads/2026/04/69e9d64f22e59831b438a568d71a46c1.pdf",
    ]),
    ("昆明理工大学", "UG", [
        "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf",
    ]),
    ("安徽信息工程学院", "UG", [
        "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0",
    ]),
    ("青岛科技大学", "UG", ["https://xxgk.qust.edu.cn/gksx/jxzl/bkjxzlbg.htm"]),
    ("武汉科技大学", "UG", ["https://xxgk.wust.edu.cn/kjfw/jxzlxx/bkjxzlbg/bkjxzlbg.htm"]),
    ("深圳大学", "UG", ["https://xxgk.szu.edu.cn/jxzl1/bkjxzlbg.htm"]),
    ("西安美术学院", "UG", [
        "https://xxgk.xafa.edu.cn/__local/9/03/E2/6BC981FAA1C08556C57135BCD0C_41BA61CD_E5CD3.pdf",
    ]),
    ("芜湖学院", "UG", [
        "https://www.uwh.edu.cn/jyw/uploads/article/20250211/5c955d0706f8202654df6b7e6e384af1.pdf",
        "https://www.uwh.edu.cn/jyw/uploads/article/20250103/976def7ed6d24a46e4fce182f961e735.pdf",
    ]),
    ("黄山学院", "UG", [
        "https://xs.hsu.edu.cn/_upload/article/files/7b/99/9ca98769450fbbbc43f210094fcd/5c003544-87db-4403-9f73-14544fc39721.pdf",
    ]),
    ("首都医科大学", "UG", [
        "https://www.ccmu.edu.cn/docs/2025-07/01dcbfc0d1834092b2a1f25e9087ce88.pdf",
    ]),
    ("山东政法学院", "UG", [
        "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=6b68e86851af4cee826a37a1fa55b149.pdf",
    ]),
    # --- Vocational 2024-2025 Official Reports ---
    ("四川建筑职业技术学院", "VOC", ["https://www.scac.edu.cn/zlbg-year2025.pdf"]),
    ("广州城建职业学院", "VOC", [
        "https://jypd.gzccc.edu.cn/__local/E/E9/7D/8CFFB09C9F27EB57EA73FB4522B_40A3F2F6_123065.pdf",
    ]),
    ("陕西能源职业技术学院", "VOC", ["http://www.snein.edu.cn/jxzlkzzx_new/jxzl/zlnb.htm"]),
    ("承德护理职业学院", "VOC", ["https://www.cdnvc.edu.cn/xxgk2/dwzwgk.htm"]),
    ("黑龙江职业学院", "VOC", ["https://hljp.edu.cn/info/1131/18736.htm"]),
    ("天津现代职业技术学院", "VOC", ["https://jw.tjmvtc.edu.cn/info/1059/1279.htm"]),
    ("揭阳职业技术学院", "VOC", ["https://www.jyc.edu.cn/"]),
    ("成都航空职业技术学院", "VOC", ["https://www.cap.edu.cn/jxzl/info/1040/3016.htm"]),
    ("长江工程职业技术学院", "VOC", ["https://zlglc.cjit.edu.cn/info/1107/2628.htm"]),
    ("茂名职业技术学院", "VOC", ["https://www.mmpt.edu.cn/nbzlzdygj/info/1002/1163.htm"]),
    ("浙江建设职业技术学院", "VOC", ["https://www.zjjs.edu.cn/content.jsp?id=ff808081963b8a65019b6bf5dc103483"]),
]

SHANDONG_AUTO_PDFS = [
    "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=37d9877125264a7b8d7f957288db9be1.pdf",
    "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=dbe126928c5f424197197b2a733e8f57.pdf",
]

REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "质量年度报告",
    "本科教学质量", "就业报告", "职业教育质量",
)
NAV_KW = ("质量报告", "质量年报", "年度报告", "就业质量", "信息公开", "教学质量")


def _auto_identify_shandong_pdf(
    url: str,
    reg_names: list[str],
    reg_map: dict[str, dict[str, Any]],
    t1_dest_keys: set[tuple[str, int]],
) -> dict[str, Any] | None:
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    code, raw, _, final_url = _http_get(sess, url, timeout=(8, 25))
    if code != 200 or not raw or raw[:5] != b"%PDF-":
        return None
    with tempfile.NamedTemporaryFile(suffix=".pdf") as tf:
        tf.write(raw)
        tf.flush()
        try:
            head = subprocess.check_output(
                ["pdftotext", "-l", "3", tf.name, "-"],
                stderr=subprocess.DEVNULL, timeout=10,
            ).decode("utf-8", "ignore")
        except Exception:
            head = ""
    head_clean = head.replace(" ", "").replace("\n", "")
    matched = None
    for name in sorted(reg_names, key=len, reverse=True):
        if len(name) >= 4 and name in head_clean:
            matched = name
            break
    if not matched:
        return None
    rinfo = reg_map[matched]
    tier = rinfo.get("uni_tier", "普通本科")
    grp = "VOC" if "高职" in tier or "专科" in tier else "UG"
    prov = rinfo.get("province", "山东省")
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR
    return save_and_parse_extended(
        matched, grp, tier, prov, final_url, raw,
        f"{matched} 2023-2024学年本科教学质量报告 {head_clean[:120]}",
        t1_dest_keys, pdf_dir, doc_dir,
    )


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
            code, raw, _, final_url = _http_get(sess, furl, timeout=(8, 25))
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
            _try_file(url, f"{uni} {url}")
            return

        code, raw, ct, final_url = _http_get(sess, url, timeout=(8, 16))
        if code != 200 or not raw:
            return
        ct = (ct or "").lower()
        if raw[:5] == b"%PDF-" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0") or "pdf" in ct or "word" in ct:
            _try_file(final_url, f"{uni} {final_url}", pre_raw=raw)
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
            gal = try_assemble_vsb_imggallery(sess, html, final_url, title, uni, grp, tier, prov, t1_dest_keys, pdf_dir)
            if gal:
                hits.append(gal)

        next_pages.sort(key=lambda x: x[0])
        seen_n: set[str] = set()
        for _, nu in next_pages:
            if nu in seen_n or nu in seen_pages:
                continue
            seen_n.add(nu)
            if len(seen_n) > 12:
                break
            _visit(nu, depth + 1)

    for s in seeds:
        _visit(s, 0)
    return hits


def stage_crawl() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for d in (UG_PDF_DIR, UG_DOC_DIR, VOC_PDF_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest_keys = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    reg_names = list(reg_map.keys())

    # Alias map for upgraded colleges whose canonical MOE registry name still has old name
    aliases = {
        "四川建筑职业技术大学": "四川建筑职业技术学院",
        "成都航空职业技术大学": "成都航空职业技术学院",
        "深圳职业技术大学": "深圳职业技术学院",
        "顺德职业技术大学": "顺德职业技术学院",
        "深圳信息职业技术大学": "深圳信息职业技术学院",
        "重庆城市管理职业大学": "重庆城市管理职业学院",
        "江西职业技术大学": "九江职业技术学院",
        "长春职业技术大学": "长春职业技术学院",
    }

    print(f"[Z7 WAVE-2 BLITZ] Crawling {len(CURATED_Z7)} curated portals + {len(SHANDONG_AUTO_PDFS)} Shandong gov PDFs...", flush=True)
    t0 = time.time()
    lock = threading.Lock()
    stats = Counter()

    def _run_one(item: tuple[str, str, list[str]]) -> list[dict[str, Any]]:
        uni_raw, grp, seeds = item
        uni = uni_raw if uni_raw in reg_map else aliases.get(uni_raw, uni_raw)
        rinfo = reg_map.get(uni, {})
        tier = rinfo.get("uni_tier", "普通本科" if grp == "UG" else "高职（专科）")
        prov = rinfo.get("province", "")
        return _crawl_curated(uni, grp, tier, prov, seeds, set(t1_dest_keys))

    with FETCH_JSONL.open("w", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
            futs = [ex.submit(_run_one, it) for it in CURATED_Z7]
            futs_sd = [ex.submit(_auto_identify_shandong_pdf, u, reg_names, reg_map, set(t1_dest_keys)) for u in SHANDONG_AUTO_PDFS]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    hits = fut.result()
                except Exception as exc:
                    print(f"  [Z7-ERR] {exc}", flush=True)
                    continue
                with lock:
                    for h in hits:
                        fout.write(json.dumps(h, ensure_ascii=False) + "\n")
                        fout.flush()
                        stats[h["status"]] += 1
                        print(f"  [Z7-HIT] {h['uni_name_cn']} ({h['group']}) {h['cohort_year']} | {h['status']} | dest={(h.get('metrics') or {}).get('dest_rate')} | {h['source_url'][:85]}", flush=True)
            for fut in concurrent.futures.as_completed(futs_sd):
                try:
                    h = fut.result()
                except Exception as exc:
                    print(f"  [Z7-SD-ERR] {exc}", flush=True)
                    continue
                if h:
                    with lock:
                        fout.write(json.dumps(h, ensure_ascii=False) + "\n")
                        fout.flush()
                        stats[h["status"]] += 1
                        print(f"  [Z7-SD-HIT] {h['uni_name_cn']} ({h['group']}) {h['cohort_year']} | {h['status']} | dest={(h.get('metrics') or {}).get('dest_rate')} | {h['source_url'][:85]}", flush=True)

    print(f"[Z7 DONE] Elapsed={time.time()-t0:.1f}s | stats={dict(stats)}", flush=True)


def stage_merge() -> None:
    if not FETCH_JSONL.exists():
        print("[Z7 MERGE] Missing fetch jsonl.", flush=True)
        return
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    t1_unis_before = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()

    best: dict[tuple[str, int], dict[str, Any]] = {}
    for line in FETCH_JSONL.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        rec = json.loads(line)
        if rec.get("status") not in ("pdf_ok", "docx_ok", "doc_ok", "pdf_no_dest"):
            continue
        m = _norm_metrics(rec.get("metrics") or {})
        rec["metrics"] = m
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
        prev = best.get(k)
        has_d = m.get("dest_rate") is not None
        prev_d = prev is not None and (prev.get("metrics") or {}).get("dest_rate") is not None
        if prev is None or (has_d and not prev_d) or (has_d == prev_d and rec.get("raw_format") == "pdf" and prev.get("raw_format") != "pdf"):
            best[k] = rec

    added_dest = added_meta = upgraded_t2 = upgraded_t1 = 0
    new_voc_rows: list[dict[str, Any]] = []
    new_t1_unis: set[str] = set()
    by_gy = Counter()
    for (uni, yr), o in sorted(best.items()):
        is_ug = o["group"] == "UG"
        m = o["metrics"]
        has_dest = m.get("dest_rate") is not None
        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_z7_{o.get('raw_format','pdf')}"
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
                "extraction_method": method, "source_url": o["source_url"],
                "sha256": o["sha256"], "local_archive": o["local_archive"],
                "raw_format": o.get("raw_format", "pdf"), "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Z7_wave2_blitz: {str(o.get('audit_snippet',''))[:120]}",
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
                "uni_name_cn": uni, "uni_tier": o.get("uni_tier", ""), "province": o.get("province", ""),
                "cohort_year": yr, "source_url": o["source_url"], "sha256": o["sha256"],
                "local_archive": o["local_archive"], "extraction_method": method,
                "raw_format": o.get("raw_format", "pdf"), "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Z7_wave2_blitz: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Z7_official_report_meta_no_headline_dest",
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
                "uni_name_cn": uni, "province": o.get("province", ""), "cohort_year": yr,
                "dest_rate": m.get("dest_rate"), "total_graduates": m.get("total_graduates"),
                "monthly_income_rmb": m.get("monthly_income_rmb"), "major_match_rate": m.get("major_match_rate"),
                "employer_satisfaction": m.get("employer_satisfaction"), "source_url": o["source_url"],
                "sha256": o["sha256"], "local_archive": o["local_archive"], "extraction_method": method,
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
        f"[Z7 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1} | added_meta_T1={added_meta} | "
        f"new_voc_2425={len(new_voc_rows)} | new_t1_unis={len(new_t1_unis)} ({sorted(new_t1_unis)}) | "
        f"by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "crawl":
        stage_crawl()
    else:
        stage_merge()
