#!/usr/bin/env python3
"""
campaign_z5_renamed_unis_and_zerot1_blitz.py
============================================
Campaign Z5 (Round 5 of Z-series 10-Round Sweep):
  Comprehensive 2020-2026 China University Rename / Upgrade Domain Resolver
  (`学院 -> 大学`, `高职 -> 职业技术大学`, `医学院 -> 医科大学`, `独立学院转设`)
  mapping 75+ renamed/upgraded universities to their new official `.edu.cn`
  domains & newly discovered subdomains (`disclosure`, `pjb`, `dwxwgk`, `zjzx`,
  `zlglc`, `nbzlzdygj`, `dddc`, `jyzd`, `zccareer`, `career`, `xxgk`, `jwc`, `www`)!

  Targets ANY missing 2018-2026 Tier-1 `dest_rate` cells (especially 2024-2026
  published ONLY under the new university name/domain!).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import socket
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

OUT_DIR = ROOT / "data" / "campaign_z" / "z5"
FETCH_JSONL = OUT_DIR / "z5_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# Registry canonical name -> (group, new/upgraded domains 2020-2026)
RENAMED_UNI_DOMAINS: list[tuple[str, str, list[str]]] = [
    # --- Major 2020-2026 Undergrad Renames (`学院 -> 大学`, `医学院 -> 医科大学`) ---
    ("新乡医学院", "UG", ["hamu.edu.cn"]),                      # 河南医药大学
    ("滨州医学院", "UG", ["sdmpu.edu.cn"]),                     # 山东医药大学
    ("潍坊医学院", "UG", ["sdsmu.edu.cn"]),                     # 山东第二医科大学
    ("滨州学院", "UG", ["sdua.edu.cn"]),                        # 山东航空学院
    ("蚌埠医学院", "UG", ["bbmu.edu.cn"]),                      # 蚌埠医科大学
    ("赣南医学院", "UG", ["gmu.edu.cn"]),                       # 赣南医科大学
    ("桂林医学院", "UG", ["glmu.edu.cn"]),                      # 桂林医科大学
    ("海南医学院", "UG", ["muha.edu.cn"]),                      # 海南医科大学
    ("牡丹江医学院", "UG", ["mdjmu.edu.cn"]),                   # 牡丹江医科大学
    ("河北中医学院", "UG", ["hebcm.edu.cn"]),                   # 河北中医药大学
    ("合肥学院", "UG", ["hfuu.edu.cn"]),                        # 合肥大学
    ("嘉兴学院", "UG", ["zjxu.edu.cn"]),                        # 嘉兴大学
    ("浙江科技学院", "UG", ["zust.edu.cn"]),                    # 浙江科技大学
    ("佛山科学技术学院", "UG", ["fosu.edu.cn"]),                # 佛山大学
    ("肇庆学院", "UG", ["zqu.edu.cn"]),
    ("福建工程学院", "UG", ["fjut.edu.cn"]),                    # 福建理工大学
    ("重庆科技学院", "UG", ["cqust.edu.cn"]),                   # 重庆科技大学
    ("信阳师范学院", "UG", ["xynu.edu.cn"]),                    # 信阳师范大学
    ("上海体育学院", "UG", ["sus.edu.cn"]),                     # 上海体育大学
    ("山西大同大学", "UG", ["sxdtdx.edu.cn"]),
    ("内蒙古科技大学包头医学院", "UG", ["btmc.edu.cn"]),
    ("北京师范大学-香港浸会大学联合国际学院", "UG", ["bnbu.edu.cn"]), # 北师香港浸会大学
    ("宁波诺丁汉大学", "UG", ["nottingham.edu.cn"]),
    ("温州肯恩大学", "UG", ["wku.edu.cn"]),
    ("昆山杜克大学", "UG", ["dukekunshan.edu.cn"]),
    ("深圳北理莫斯科大学", "UG", ["smbu.edu.cn"]),
    ("香港中文大学（深圳）", "UG", ["cuhk.edu.cn"]),
    ("广东以色列理工学院", "UG", ["gtiit.edu.cn"]),
    ("上海纽约大学", "UG", ["nyu.edu"]),
    ("康复大学", "UG", ["uor.edu.cn"]),
    ("深圳理工大学", "UG", ["suat-sz.edu.cn"]),
    ("大湾区大学", "UG", ["gbu.edu.cn"]),
    ("福建福耀科技大学", "UG", ["fyust.edu.cn"]),
    ("宁波东方理工大学", "UG", ["eitech.edu.cn"]),
    ("桂林航天工业学院", "UG", ["guat.edu.cn"]),
    ("桂林旅游学院", "UG", ["gltu.edu.cn"]),
    ("贺州学院", "UG", ["hzxy.edu.cn"]),
    ("河池学院", "UG", ["hcnu.edu.cn"]),
    ("百色学院", "UG", ["bsuc.edu.cn"]),
    ("玉林师范学院", "UG", ["ylu.edu.cn"]),
    ("南宁师范大学", "UG", ["nnnu.edu.cn"]),
    ("北部湾大学", "UG", ["bbgu.edu.cn"]),
    ("赣东学院", "UG", ["gdu.edu.cn"]),
    ("江西应用科技学院", "UG", ["jxuas.edu.cn"]),
    ("南昌交通学院", "UG", ["ncjti.edu.cn"]),
    ("无锡学院", "UG", ["cwxu.edu.cn"]),
    ("苏州城市学院", "UG", ["szcu.edu.cn"]),
    ("南通理工学院", "UG", ["ntit.edu.cn"]),
    ("浙大城市学院", "UG", ["hzcu.edu.cn"]),
    ("浙大宁波理工学院", "UG", ["nbt.edu.cn"]),
    ("温州理工学院", "UG", ["wzut.edu.cn"]),
    ("湖州学院", "UG", ["zjhzu.edu.cn"]),
    ("嘉兴南湖学院", "UG", ["jxnhu.edu.cn"]),
    ("新疆理工学院", "UG", ["x理工", "xjist.edu.cn"]),
    ("新疆科技学院", "UG", ["xjust.edu.cn"]),
    ("新疆政法学院", "UG", ["xjzf.edu.cn"]),
    ("新疆第二医学院", "UG", ["xjsmu.edu.cn"]),
    ("和田师范专科学校", "UG", ["xjhtnu.edu.cn"]),             # 新疆和田学院
    # --- Major 2023-2026 Vocational -> Vocational University Upgrades ---
    ("深圳职业技术学院", "VOC", ["szpu.edu.cn"]),               # 深圳职业技术大学
    ("深圳信息职业技术学院", "VOC", ["suit-sz.edu.cn", "sziit.edu.cn"]),
    ("顺德职业技术学院", "VOC", ["sdpt.edu.cn"]),               # 顺德职业技术大学
    ("金华职业技术学院", "VOC", ["jhc.edu.cn"]),                # 金华职业技术大学
    ("宁波职业技术学院", "VOC", ["nbpt.edu.cn"]),               # 宁波职业技术大学
    ("杭州职业技术学院", "VOC", ["hzvtc.edu.cn"]),              # 杭州职业技术大学
    ("无锡职业技术学院", "VOC", ["wxit.edu.cn"]),               # 无锡职业技术大学
    ("苏州市职业大学", "VOC", ["jssvc.edu.cn"]),                # 苏州职业技术大学
    ("芜湖职业技术学院", "VOC", ["whit.edu.cn"]),               # 芜湖职业技术大学
    ("安徽职业技术学院", "VOC", ["uta.edu.cn"]),                # 安徽职业技术大学
    ("九江职业技术学院", "VOC", ["jxpu.edu.cn", "jvtc.jx.cn"]), # 江西职业技术大学
    ("长春职业技术学院", "VOC", ["cvit.edu.cn"]),               # 长春职业技术大学
    ("重庆城市管理职业学院", "VOC", ["cqc.edu.cn"]),            # 重庆城市管理职业大学
    ("重庆工业职业技术学院", "VOC", ["cqipc.edu.cn"]),          # 重庆工业职业技术大学
    ("成都航空职业技术学院", "VOC", ["cap.edu.cn"]),            # 成都航空职业技术大学
    ("陕西工业职业技术学院", "VOC", ["sxpi.edu.cn"]),           # 陕西工业职业技术大学
    ("杨凌职业技术学院", "VOC", ["ylvtc.edu.cn", "ylu.edu.cn"]),# 陕西农林职业技术大学
    ("黄河水利职业技术学院", "VOC", ["yrcti.edu.cn"]),          # 黄河水利职业技术大学
    ("天津职业大学", "VOC", ["tjtc.edu.cn"]),
    ("北京电子科技职业学院", "VOC", ["bpi.edu.cn"]),            # 北京科技职业大学
    ("黎明职业大学", "VOC", ["lmu.edu.cn"]),
    ("福建船政交通职业学院", "VOC", ["fjcpc.edu.cn"]),
    ("广东轻工职业技术学院", "VOC", ["gdqy.edu.cn"]),           # 广东轻工职业技术大学
    ("番禺职业技术学院", "VOC", ["gzpyp.edu.cn"]),              # 广州职业技术大学
    ("广西职业技术学院", "VOC", ["gxzjy.edu.cn"]),
    ("南宁职业技术学院", "VOC", ["nnvtu.edu.cn"]),              # 南宁职业技术大学
    ("云南交通职业技术学院", "VOC", ["ynjtzy.edu.cn"]),
    ("兰州石化职业技术学院", "VOC", ["lzpcc.edu.cn"]),          # 兰州石化职业技术大学
    ("新疆农业职业技术学院", "VOC", ["xjnzy.edu.cn"]),          # 新疆农业职业技术大学
]

SUBS = [
    "xxgk", "disclosure", "dwxwgk", "xxgkw",
    "jwc", "pjb", "zjzx", "shpg", "zlglc", "zlgl", "jxzlzx", "dddc", "dds", "ddb",
    "career", "job", "jy", "jyw", "jyzd", "zsjy", "www",
]
REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "质量年度报告",
    "本科教学质量", "职业教育质量", "去向落实",
)
NAV_KW = ("信息公开", "教学质量", "质量报告", "质量年报", "就业质量", "教学评估", "教育教学")


def _dns(h: str) -> bool:
    try:
        socket.gethostbyname(h)
        return True
    except Exception:
        return False


def _crawl_renamed_one(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    doms: list[str],
    t1_dest_keys: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    live: list[str] = []
    for d in doms:
        d = d.strip().lower()
        if not d or not all(ord(c) < 128 for c in d):
            continue
        if not (_dns(f"www.{d}") or _dns(d)):
            continue
        for s in SUBS:
            h = f"{s}.{d}"
            if _dns(h) and h not in live:
                live.append(h)
                if len(live) >= 10:
                    break

    if not live:
        return []

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    t_start = time.time()
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

    def _try_file(furl: str, hint: str, pre_raw: bytes | None = None) -> None:
        if furl in seen_files or time.time() - t_start > 50:
            return
        seen_files.add(furl)
        raw = pre_raw
        final_url = furl
        if raw is None:
            code, raw, _, final_url = _http_get(sess, furl, timeout=(6, 16))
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

    def _visit(url: str, depth: int, base_root: str) -> None:
        if url in seen_pages or depth > 2 or time.time() - t_start > 50:
            return
        seen_pages.add(url)
        code, raw, ct, final_url = _http_get(sess, url, timeout=(6, 12))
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

        if not found_bin and depth >= 1:
            ig = try_assemble_vsb_imggallery(sess, html, final_url, title, uni, grp, tier, prov, t1_dest_keys, pdf_dir)
            if ig:
                hits.append(ig)

        next_pages.sort(key=lambda x: x[0])
        for _, nu in next_pages[:12]:
            _visit(nu, depth + 1, base_root)

    for h in live:
        if time.time() - t_start > 50:
            break
        parts = h.split(".")
        base_root = ".".join(parts[-3:]) if h.endswith(".edu.cn") else ".".join(parts[-2:])
        _visit(f"https://{h}/", 0, base_root)
    return hits


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    t1_dest_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    print(f"[Z5 RENAMED UNIS] Crawling {len(RENAMED_UNI_DOMAINS)} 2020-2026 renamed/upgraded university domains (24 threads)...", flush=True)
    t0 = time.time()
    stats = Counter()
    all_rows: list[dict[str, Any]] = []
    seen_shas: set[str] = set()
    lock = threading.Lock()

    def _run_one(it: tuple[str, str, list[str]]) -> list[dict[str, Any]]:
        uni, grp, doms = it
        info = reg.get(uni, {})
        tier = info.get("uni_tier", "普通本科" if grp == "UG" else "高职专科")
        prov = info.get("province", "")
        return _crawl_renamed_one(uni, grp, tier, prov, doms, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        futs = {ex.submit(_run_one, it): it for it in RENAMED_UNI_DOMAINS}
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
                        f"  [Z5-HIT] {row['uni_name_cn']} ({row['group']}) {row['cohort_year']} | "
                        f"{row['status']} | dest={(row.get('metrics') or {}).get('dest_rate')} | {row['source_url'][:85]}",
                        flush=True,
                    )

    with FETCH_JSONL.open("w", encoding="utf-8") as f:
        for row in all_rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"[Z5 CRAWL DONE in {time.time()-t0:.1f}s] artifacts={len(all_rows)} stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Z5 MERGE] Missing z5_fetched.jsonl", flush=True)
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_z5_{o.get('raw_format','pdf')}"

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
                "audit_note": f"Z5_renamed_uni: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"Z5_renamed_uni: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Z5_official_report_meta_no_headline_dest",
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
        f"[Z5 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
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
