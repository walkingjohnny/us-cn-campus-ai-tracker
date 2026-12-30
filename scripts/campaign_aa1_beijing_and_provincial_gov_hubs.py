#!/usr/bin/env python3
"""
campaign_aa1_beijing_and_provincial_gov_hubs.py
===============================================
Campaign AA1: Official Provincial/Municipal `.gov.cn` Unified Quality Report Hub Harvester.
  - Beijing Municipal Education Commission (`jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/`):
    hosts ALL Beijing higher vocational colleges' official 2024 & 2025 annual quality PDFs
    on unified `.gov.cn` index pages!
  - Jinan Municipal Gov (`qsy.jinan.gov.cn/col/col8843/index.html`): 济南职业学院 2024 & 2025
  - Shandong Education Dept (`edu.shandong.gov.cn`): auto-identified 2023-2024 UG PDFs
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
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
from campaign_y1_proven_portals_2025_2026_refresh import _infer_year
from campaign_z2_ug_xxgk_deep_pagination import save_and_parse_extended
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_aa" / "aa1"
FETCH_JSONL = OUT_DIR / "aa1_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

BEIJING_PAGES = [
    (2025, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202605/t20260507_4639748.html"),
    (2024, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202503/t20250319_4038943.html"),
    (0, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/"),
]

# Aliases for upgraded/short-named Beijing colleges in MOE registry
BJ_ALIASES = {
    "北京科技职业大学": "北京电子科技职业学院",
    "北京科技经管理学院": "北京科技经营管理学院",
    "北京科技经管学院": "北京科技经营管理学院",
    "北京北大方正软件技术学院": "北京北大方正软件职业技术学院",
    "民政职业大学": "北京社会管理职业学院",
    "北京北大方正软件职业技术学院": "北京北大方正软件职业技术学院",
    "首钢工学院": "首钢工学院",
    "北京交通职业技术学院": "北京交通职业技术学院",
    "北京经济管理职业学院": "北京经济管理职业学院",
    "北京财贸职业学院": "北京财贸职业学院",
    "北京工业职业技术学院": "北京工业职业技术学院",
    "北京汇佳职业学院": "北京汇佳职业学院",
    "北京京北职业技术学院": "北京京北职业技术学院",
    "北京交通运输职业学院": "北京交通运输职业学院",
    "北京金融科技学院": "北京金融科技学院",
}

SHANDONG_AUTO_PDFS = [
    "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=37d9877125264a7b8d7f957288db9be1.pdf",
    "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=dbe126928c5f424197197b2a733e8f57.pdf",
]


def _match_uni_name(text: str, reg_names: list[str], reg_map: dict[str, dict]) -> str | None:
    clean = re.sub(r"[\s（）()《》【】\[\]\d\.\-_]+", "", text)
    # Reject provincial/city-wide summary reports and enterprise participation reports
    if any(k in clean for k in ("北京市高等职业教育质量", "北京市中等职业教育", "北京市职业教育质量", "企业参与", "企业年报", "有限公司", "股份公司", "参与")):
        return None
    for alias, canon in BJ_ALIASES.items():
        if alias in clean:
            return canon if canon in reg_map else alias
    for nm in reg_names:
        if len(nm) >= 4 and nm in clean:
            return nm
    return None


def stage_crawl() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for d in (UG_PDF_DIR, UG_DOC_DIR, VOC_PDF_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    reg_names = sorted(reg_map.keys(), key=len, reverse=True)

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    # 1. Discover all PDF links on jw.beijing.gov.cn 2019-2025 + index
    tasks: list[tuple[str, str, int, str, str]] = []  # (uni, grp, yr, pdf_url, hint)
    seen_pdf_urls: set[str] = set()
    visited_pages: set[str] = set()

    def _scan_bj_page(default_yr: int, page_url: str, depth: int = 0) -> None:
        if page_url in visited_pages or depth > 1:
            return
        visited_pages.add(page_url)
        code, raw, _, final_url = _http_get(sess, page_url, timeout=(8, 15))
        if code != 200 or not raw:
            print(f"  [AA1-BJ-ERR] HTTP={code} {page_url}", flush=True)
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            txt = a.get_text(" ", strip=True)
            if not href or href.startswith(("#", "javascript:")):
                continue
            full = urllib.parse.urljoin(final_url, href)
            low = full.lower()
            if low.endswith((".pdf", ".docx", ".doc")):
                if full in seen_pdf_urls:
                    continue
                yr = _infer_year(txt, full) or default_yr
                if not yr or not (2018 <= yr <= 2026):
                    continue
                uni = _match_uni_name(txt, reg_names, reg_map)
                if not uni:
                    continue
                if (uni, yr) in t1_dest:
                    continue
                seen_pdf_urls.add(full)
                rinfo = reg_map.get(uni, {})
                tier = str(rinfo.get("uni_tier", ""))
                grp = "UG" if rinfo.get("level") == "本科" else "VOC"
                tasks.append((uni, grp, yr, full, f"{uni} {yr} {txt}"))
            elif depth == 0 and ("高等职业教育质量" in txt or "质量年度报告" in txt) and "jw.beijing.gov.cn" in low:
                yr_sub = _infer_year(txt, full) or 0
                if 2019 <= yr_sub <= 2026:
                    _scan_bj_page(yr_sub, full, depth + 1)

    for yr, u in BEIJING_PAGES:
        _scan_bj_page(yr, u, 0)

    # 2. Jinan gov page for 济南职业学院 2024 & 2025
    code, raw, _, fu = _http_get(sess, "http://qsy.jinan.gov.cn/col/col8843/index.html", timeout=(8, 15))
    if code == 200 and raw:
        html = raw.decode("utf-8", errors="ignore")
        for m in re.finditer(r'href="([^"]+(?:art_|/col/|\.pdf)[^"]*)"[^>]*>([^<]*质量[^<]*)<', html):
            link = urllib.parse.urljoin(fu, m.group(1))
            txt = m.group(2).strip()
            yr = _infer_year(txt, link)
            if yr in (2024, 2025) and ("济南职业学院", yr) not in t1_dest:
                c2, r2, _, fu2 = _http_get(sess, link, timeout=(8, 15))
                if c2 == 200 and r2:
                    if r2[:4] == b"%PDF":
                        tasks.append(("济南职业学院", "VOC", yr, fu2, f"济南职业学院 {yr} {txt}"))
                    else:
                        h2 = r2.decode("utf-8", errors="ignore")
                        for mp in re.finditer(r'href="([^"]+\.(?:pdf|docx?))"', h2, re.I):
                            pu = urllib.parse.urljoin(fu2, mp.group(1))
                            if pu not in seen_pdf_urls:
                                seen_pdf_urls.add(pu)
                                tasks.append(("济南职业学院", "VOC", yr, pu, f"济南职业学院 {yr} {txt}"))

    print(f"[AA1 GOV HUBS] Discovered {len(tasks)} missing official gov.cn PDFs + {len(SHANDONG_AUTO_PDFS)} Shandong PDFs...", flush=True)
    t0 = time.time()
    lock = threading.Lock()
    stats = Counter()

    def _download_one(item: tuple[str, str, int, str, str]) -> dict[str, Any] | None:
        uni, grp, yr, purl, hint = item
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        c, raw, _, fu = _http_get(s, purl, timeout=(8, 25))
        if c != 200 or not raw:
            return None
        rinfo = reg_map.get(uni, {})
        tier = rinfo.get("uni_tier", "Vocational_College_Public" if grp == "VOC" else "Regional_Applied_Public")
        prov = rinfo.get("province", "北京市" if "beijing" in purl else "山东省")
        pdir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
        ddir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR
        return save_and_parse_extended(uni, grp, tier, prov, fu, raw, hint, set(t1_dest), pdir, ddir)

    def _download_sd(url: str) -> dict[str, Any] | None:
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        c, raw, _, fu = _http_get(s, url, timeout=(8, 25))
        if c != 200 or not raw or raw[:4] != b"%PDF":
            return None
        with tempfile.NamedTemporaryFile(suffix=".pdf") as tf:
            tf.write(raw)
            tf.flush()
            try:
                head = subprocess.check_output(["pdftotext", "-l", "3", tf.name, "-"], stderr=subprocess.DEVNULL, timeout=10).decode("utf-8", "ignore")
            except Exception:
                head = ""
        hc = re.sub(r"\s+", "", head)
        uni = None
        for nm in reg_names:
            if len(nm) >= 4 and nm in hc:
                uni = nm
                break
        if not uni:
            return None
        rinfo = reg_map[uni]
        tier = str(rinfo.get("uni_tier", "Regional_Applied_Public"))
        grp = "VOC" if "Vocational_College" in tier else "UG"
        pdir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
        ddir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR
        return save_and_parse_extended(uni, grp, tier, rinfo.get("province", "山东省"), fu, raw, f"{uni} 2023-2024学年本科教学质量报告 {hc[:100]}", set(t1_dest), pdir, ddir)

    with FETCH_JSONL.open("w", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
            futs = [ex.submit(_download_one, it) for it in tasks]
            futs_sd = [ex.submit(_download_sd, u) for u in SHANDONG_AUTO_PDFS]
            for fut in concurrent.futures.as_completed(futs + futs_sd):
                try:
                    h = fut.result()
                except Exception as exc:
                    print(f"  [AA1-ERR] {exc}", flush=True)
                    continue
                if h:
                    with lock:
                        fout.write(json.dumps(h, ensure_ascii=False) + "\n")
                        fout.flush()
                        stats[h["status"]] += 1
                        print(f"  [AA1-HIT] {h['uni_name_cn']} ({h['group']}) {h['cohort_year']} | {h['status']} | dest={(h.get('metrics') or {}).get('dest_rate')} | {h['source_url'][-55:]}", flush=True)

    print(f"[AA1 DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)


def stage_merge() -> None:
    if not FETCH_JSONL.exists():
        print("[AA1 MERGE] Missing fetch jsonl.", flush=True)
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
        if prev is None or (has_d and not prev_d):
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_aa1_gov_{o.get('raw_format','pdf')}"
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
                "audit_note": f"AA1_gov_hub: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"AA1_gov_hub: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "AA1_gov_official_report_meta_no_headline_dest",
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
        f"[AA1 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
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
