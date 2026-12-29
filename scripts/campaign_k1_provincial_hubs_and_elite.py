#!/usr/bin/env python3
"""
Campaign K-1: Provincial .gov.cn Official 2024-2025 Quality Report Hubs + Zero-Tier-1 Elite-141
& Newly Discovered Direct 2024-2026 .edu.cn Official Reports Harvester.

Every harvested record is backed by an immutable original PDF/DOCX/HTML file saved to disk
with exact SHA-256 digest (ready for Drive ZIP archival and MinerU VLM if scanned/no-dest).
"""
from __future__ import annotations

import concurrent.futures
import hashlib
import html as html_lib
import json
import pathlib
import re
import sys
import time
from collections import Counter
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf
from campaign_h2_historical_url_rescue import fast_get_html, parse_pdf_upgraded, parse_text_upgraded
from campaign_i2_scorecard_2col_rescue import parse_scorecard_2col
from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier, safe_name, save_html_snapshot
from campaign_j1b_cms_and_imggallery_rescue import (
    extract_broad_docx,
    extract_broad_pdfs,
    extract_docx_text,
    extract_gallery_images,
    stitch_gallery_to_pdf,
)
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_k" / "k1"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
RES_JSONL = OUT_DIR / "k1_fetched.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"

# Curated official provincial .gov.cn hubs & newly discovered 2024-2026 direct .edu.cn portals
PROVINCIAL_HUBS = [
    ("https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202605/t20260507_4639748.html", 2025, "VOC", "bj_gov_2025"),
    ("https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202503/t20250319_4038943.html", 2024, "VOC", "bj_gov_2024"),
    ("http://qsy.jinan.gov.cn/col/col8843/index.html", 0, "VOC", "jinan_gov_hub"),
]

# Direct curated official .edu.cn targets (Zero-Tier-1 Elite-141 + newly discovered 2025/2026 portals)
CURATED_DIRECT = [
    # Zero-Tier-1 Elite-141
    ("四川大学", 2024, "https://xxgk.scu.edu.cn/info/1115/6503.htm", "UG", "elite_scu"),
    ("四川大学", 2023, "https://xxgk.scu.edu.cn/info/1115/6133.htm", "UG", "elite_scu"),
    ("四川大学", 2021, "https://xxgk.scu.edu.cn/info/1115/5441.htm", "UG", "elite_scu"),
    ("重庆大学", 2024, "https://gongkai.cqu.edu.cn/info/1239/4784.htm", "UG", "elite_cqu"),
    ("上海体育大学", 2024, "https://xwgk.sus.edu.cn/info/1046/15045.htm", "UG", "elite_sus"),
    ("上海体育大学", 2023, "https://xwgk.sus.edu.cn/info/1046/14727.htm", "UG", "elite_sus"),
    # Newly spotted 2024-2026 direct official PDFs/articles
    ("安徽信息工程学院", 2025, "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0", "UG", "k1_direct"),
    ("北京师范大学-香港浸会大学联合国际学院", 2025, "https://www.bnbu.edu.cn/virtual_attach_file.vsb?afc=6nl7_8M4Q2U8LPMFNMkMRvZMmLZMz99DnlW7M467MN7Dn7C0gihFp2hmCIa0UYyDLYy8LYyZolQ7L8WRUlUaM8LDU4CiU49iMz-DLzLDMNVFUllDnmrRUzQFLzMRM8CPgjfNQmOeLmGYMk8YLR-ibqDtbpt8bXYObE_nbXIQbqDtEgSwEC_ubw/TbQ2HgjfNQmOe6ITmCDZ0qIbtpYyPLz7sg47YLzUagtA8pUAcc&oid=1678407622&tid=1117&nid=12140&e=.pdf", "UG", "k1_direct"),
    ("昆明理工大学", 2025, "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf", "UG", "k1_direct"),
    ("榆林学院", 2025, "https://fzghc.yulinu.edu.cn/info/1057/86470.htm", "UG", "k1_direct"),
    ("绍兴理工学院", 2025, "https://www.zsit.edu.cn/info/1042/17677.htm", "UG", "k1_direct"),
    ("广东石油化工学院", 2024, "https://site.gdupt.edu.cn/zpzx/guangdongshiyouhuagongxueyuan2023-2024xuenianbenkejiaoxuezhiliangbaogao.pdf", "UG", "k1_direct"),
    ("重庆城市管理职业学院", 2025, "https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf", "VOC", "k1_direct"),
    ("四川建筑职业技术学院", 2025, "https://www.scac.edu.cn/zlbg-year2025.pdf", "VOC", "k1_direct"),
    ("云南轻纺职业学院", 2025, "https://ynqfzyxy.cn/temp/1767513747977.pdf", "VOC", "k1_direct"),
]

# List pages to scan for 2018-2026 links
CURATED_LIST_PAGES = [
    ("华东师范大学", "https://xxgk.ecnu.edu.cn/11842/list.htm", "UG"),
    ("中国地质大学（北京）", "https://jwc.cugb.edu.cn/zlpj/zlbg/", "UG"),
    ("青岛科技大学", "https://xxgk.qust.edu.cn/gksx/jxzl/bkjxzlbg.htm", "UG"),
    ("成都体育学院", "https://jxzlpgzx.cdsu.edu.cn/", "UG"),
    ("四川大学", "https://xxgk.scu.edu.cn/index/xsgl/jxzlxx/", "UG"),
    ("石河子大学", "https://www.shzu.edu.cn/3/list.htm", "UG"),
    ("浙江育英职业技术学院", "https://www.zjyyc.com/article/category/ndbg", "VOC"),
    ("山西信息职业技术学院", "https://www.vcit.cn/", "VOC"),
]


def detect_report_year_v2(title: str, href: str, is_ug: bool) -> int | None:
    s = f"{title} {href}"
    if any(b in title for b in ("编制工作", "编制通知", "启动会", "部署会", "招标", "采购", "中标", "招聘", "中等职业", "中职", "继续教育", "成人教育", "研究生教育质量", "研究生就业质量", "艺术教育", "体育工作", "美育", "信息公开工作年度报告", "财务", "决算", "预算", "审计", "党建", "法治", "企业年报", "市域产教")):
        return None
    if is_ug:
        has_kw = any(k in title for k in ("本科教学质量", "教学质量报告", "教学质量年度报告", "就业质量", "毕业生就业", "质量年度报告", "质量报告"))
    else:
        has_kw = any(k in title for k in ("高等职业教育质量", "职业教育质量", "教育质量年度报告", "质量年度报告", "质量年报", "质量报告", "就业质量", "毕业生就业"))
    if not has_kw:
        return None
    # Academic year with OR without 学年: 2024-2025 / 2024～2025 / 2024—2025 -> 2025
    m_ay = re.search(r"(201[7-9]|202[0-5])\s*[-—–～~至/_]\s*(201[8-9]|202[0-6])", s)
    if m_ay and int(m_ay.group(2)) == int(m_ay.group(1)) + 1:
        return int(m_ay.group(2))
    # Explicit year: 2025届 / 2025年度 / 2025年 + report keyword
    m_yr = re.search(r"(201[8-9]|202[0-6])\s*(?:届|年度|年)?\s*(?:毕业生|高等职业|职业教育|教育质量|本科|就业质量|质量年|质量报告)", s)
    if m_yr:
        return int(m_yr.group(1))
    m_par = re.search(r"[（(]\s*(201[8-9]|202[0-6])\s*(?:年度|年)?\s*[）)]", s)
    if m_par:
        return int(m_par.group(1))
    m_end = re.search(r"(?:质量年度报告|质量年报|质量报告|就业报告)[^\d]{0,6}(201[8-9]|202[0-6])", s)
    if m_end:
        return int(m_end.group(1))
    return None


def fetch_upgraded_one(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    grp = job["group"]
    is_ug = grp == "UG"
    pdf_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    html_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
    url = html_lib.unescape(job["url"].strip())

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    rec = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "cohort_year": yr,
        "source_url": url,
        "via": job["via"],
        "status": "init",
        "sha256": "",
        "local_archive": "",
        "raw_format": "",
        "raw_bytes": 0,
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }

    is_direct_pdf = ".pdf" in url.lower() or "infofiles" in url.lower() or "infofile_download" in url.lower() or "virtual_attach_file" in url.lower() or "download.jsp" in url.lower()
    html_text = ""
    fu = url
    pdf_urls: list[str] = [url] if is_direct_pdf else []

    if not pdf_urls:
        code, fu, h = fast_get_html(sess, url)
        if code == 499:
            rec["status"] = "skipped_captcha"
            return rec
        if h == "__RAW_PDF__":
            pdf_urls = [fu]
        elif code == 200 and h:
            html_text = h
            pdf_urls = extract_broad_pdfs(h, fu)
        else:
            rec["status"] = f"html_http_{code}"
            return rec

    for pu in pdf_urls[:2]:
        st, out_p, sha = _stream_download_pdf(sess, pu, fu, pdf_dir, uni, yr, timeout_s=75)
        if st == "ok" and out_p is not None and out_p.exists():
            m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
            if m.get("dest_rate") is None and tlen >= 300 and not is_ug:
                try:
                    sc = parse_scorecard_2col(out_p, yr)
                    if sc and sc.get("dest_rate") is not None:
                        m["dest_rate"] = sc["dest_rate"]
                        snip = sc.get("snip", snip)
                except Exception:
                    pass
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

    if html_text:
        soup = BeautifulSoup(html_text, "html.parser")
        # DOCX check
        for du in extract_broad_docx(html_text, fu)[:1]:
            try:
                dr = sess.get(du, headers={"Referer": fu}, timeout=(8, 40), verify=False)
                if dr.status_code == 200 and dr.content[:2] == b"PK":
                    dtxt = extract_docx_text(dr.content)
                    if len(dtxt) >= 500:
                        m, snip = parse_text_upgraded(dtxt, yr, is_ug)
                        if m.get("dest_rate") is not None:
                            sha = hashlib.sha256(dr.content).hexdigest()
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
        # VSB image gallery check
        g_imgs = extract_gallery_images(soup, fu)
        if len(g_imgs) >= 5:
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
        # Official HTML text fallback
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


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    VOC_HTML_DIR.mkdir(parents=True, exist_ok=True)

    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    reg_names_sorted = sorted(reg_map.keys(), key=len, reverse=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_t1_dest = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    jobs: list[dict[str, Any]] = []
    seen = set()

    def add_job(uni: str, yr: int, url: str, grp: str, via: str):
        if (uni, yr) in have_t1_dest or (uni, yr) in seen:
            return
        rm = reg_map.get(uni)
        if not rm:
            return
        seen.add((uni, yr))
        jobs.append({
            "uni_name_cn": uni,
            "uni_tier": rm.get("uni_tier", "Regional_Applied_Public"),
            "province": rm.get("province", ""),
            "cohort_year": yr,
            "url": url,
            "group": "UG" if is_ug_tier(rm.get("uni_tier", "")) else "VOC",
            "via": via,
        })

    # 1. Provincial .gov.cn hubs
    for hub_u, default_yr, grp, via in PROVINCIAL_HUBS:
        code, fu, h = fast_get_html(sess, hub_u)
        if code != 200 or not h:
            print(f"[K-1 HUB MISS] {hub_u} code={code}", flush=True)
            continue
        soup = BeautifulSoup(h, "html.parser")
        matched = 0
        for a in soup.find_all("a", href=True):
            href = html_lib.unescape((a.get("href") or "").strip())
            if not href or href.startswith(("javascript:", "#")):
                continue
            txt = f"{a.get_text(' ', strip=True)} {a.get('title') or ''}".strip()
            full_u = urljoin(fu, href)
            # Match university name
            uni = None
            for u in reg_names_sorted:
                if u in txt:
                    uni = u
                    break
            # Handle Beijing renamed colleges (e.g., 北京科技职业大学 -> 北京电子科技职业学院, 民政职业大学 -> 北京社会管理职业学院)
            if not uni:
                if "北京科技职业大学" in txt:
                    uni = "北京电子科技职业学院"
                elif "民政职业大学" in txt:
                    uni = "北京社会管理职业学院"
                elif "北京科技经管理学院" in txt or "北京科技经营管理学院" in txt:
                    uni = "北京科技经营管理学院"
            if not uni:
                continue
            yr = default_yr if default_yr else (detect_report_year_v2(txt, href, False) or 0)
            if yr in range(2018, 2027):
                add_job(uni, yr, full_u, grp, via)
                matched += 1
        print(f"[K-1 HUB] {via}: matched={matched} school links", flush=True)

    # 2. Direct curated URLs
    for uni, yr, url, grp, via in CURATED_DIRECT:
        add_job(uni, yr, url, grp, via)

    # 3. Curated list pages
    for uni, list_u, grp in CURATED_LIST_PAGES:
        code, fu, h = fast_get_html(sess, list_u)
        if code != 200 or not h:
            continue
        soup = BeautifulSoup(h, "html.parser")
        is_ug = grp == "UG"
        for a in soup.find_all("a", href=True):
            href = html_lib.unescape((a.get("href") or "").strip())
            if not href or href.startswith(("javascript:", "#")):
                continue
            txt = f"{a.get_text(' ', strip=True)} {a.get('title') or ''}".strip()
            yr = detect_report_year_v2(txt, href, is_ug)
            if yr and 2018 <= yr <= 2026:
                add_job(uni, yr, urljoin(fu, href), grp, "k1_list")

    print(f"[K-1] Total curated/hub jobs to fetch: {len(jobs)}", flush=True)
    stats = Counter()
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        for res in ex.map(fetch_upgraded_one, jobs):
            results.append(res)
            stats[res["status"]] += 1
            if res["status"] in ("pdf_ok", "docx_ok", "html_ok", "pdf_scanned", "pdf_no_dest", "pdf_imggallery"):
                print(f"  [K-1] {res['uni_name_cn']} {res['cohort_year']} -> {res['status']} (dr={res['metrics'].get('dest_rate')})", flush=True)

    RES_JSONL.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in results) + "\n", encoding="utf-8")
    print(f"[K-1 FETCH DONE] {dict(stats)}", flush=True)

    # Merge into Master Panel
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    added = upgraded = enriched = 0
    for o in results:
        if o["status"] not in ("pdf_ok", "docx_ok", "html_ok"):
            continue
        m = o.get("metrics") or {}
        dr = m.get("dest_rate")
        if dr is None:
            continue
        fv = float(dr) / 100.0 if float(dr) > 1.0 else float(dr)
        if not (0.55 <= fv < 0.998):
            continue
        uni = o["uni_name_cn"].strip()
        yr = int(o["cohort_year"])
        mth = f"{'undergrad' if o['group']=='UG' else 'vocational'}_campaign_k1_{o['raw_format'] or 'pdf'}"
        clean_m = {}
        for k, v in m.items():
            if v is None:
                continue
            if k in RATE_COLS:
                rv = float(v) / 100.0 if float(v) > 1.0 else float(v)
                if 0.0 <= rv <= 1.0:
                    clean_m[k] = round(rv, 4)
            else:
                clean_m[k] = v
        clean_m["dest_rate"] = round(fv, 4)
        ex_row = by_key.get((uni, yr))
        if ex_row is not None:
            if is_t1(ex_row.get("extraction_method", "")) and ex_row.get("dest_rate") is not None:
                continue
            was_t2 = not is_t1(ex_row.get("extraction_method", ""))
            for k, v in clean_m.items():
                if k == "dest_rate" or ex_row.get(k) is None or was_t2:
                    ex_row[k] = v
            ex_row["source_url"] = o["source_url"]
            ex_row["sha256"] = o["sha256"]
            ex_row["local_archive"] = o["local_archive"]
            ex_row["raw_format"] = o["raw_format"]
            ex_row["raw_bytes"] = o["raw_bytes"]
            ex_row["extraction_method"] = mth
            ex_row["audit_note"] = f"campaign_k1 | {o['via']}"
            if was_t2:
                upgraded += 1
            else:
                enriched += 1
        else:
            by_key[(uni, yr)] = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": o["raw_format"],
                "raw_bytes": o["raw_bytes"],
                "extraction_method": mth,
                "audit_note": f"campaign_k1_new | {o['via']}",
                **clean_m,
            }
            added += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")
    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[K-1 MERGE DONE] added={added} | upgraded_T2={upgraded} | enriched_T1={enriched} | Master={len(df)} | VOC_2425={len(voc_df)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
