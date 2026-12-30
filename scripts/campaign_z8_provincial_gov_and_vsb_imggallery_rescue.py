#!/usr/bin/env python3
"""
campaign_z8_provincial_gov_and_vsb_imggallery_rescue.py
=======================================================
Campaign Z8 (Round 8 of Z-series 10-Round Sweep):
  Two high-precision, genuinely orthogonal harvest vectors:
  1. Supercharged VSB / CMS Multi-Page Image-Gallery -> Lossless PDF Assembly
     Handles `/__local/...jpg`, `virtual_attach_file.vsb?...&e=.jpg`,
     `/_upload/article/images/...jpg`, AND `vsb_pdf_image_data` / `data-src`
     across 25+ known 2024-2026 image-rendered official report portals
     (山东科技大学 2025, 湖北工程学院 2025, 东北石油大学 2025, 青岛职业技术学院 2025,
     长春职业技术大学 2025, 珠海城市职业技术学院 2025, 深圳信息职业技术大学 2025,
     武汉工程大学 2025, 上海电力大学 2025, 浙江万里学院 2025, 山东财经大学 2025,
     青岛农业大学 2025, 山东工商学院 2025, 南京大学 2025, 华东师范大学 2025, etc.)
     for MinerU VLM extraction in Z9!
  2. Accessible Provincial `.gov.cn` Quality Report Sweep (`edu.shandong.gov.cn`,
     `jw.beijing.gov.cn`) — crawling official provincial education department
     index/listing pages & auto-matching every PDF against the MOE registry!
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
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
from PIL import Image

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from campaign_y1_proven_portals_2025_2026_refresh import _infer_year
from campaign_z2_ug_xxgk_deep_pagination import (
    STRICT_BAD_HEAD,
    STRICT_GOOD_HEAD,
    save_and_parse_extended,
)
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_z" / "z8"
FETCH_JSONL = OUT_DIR / "z8_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

IMGGALLERY_TARGETS: list[tuple[str, str, int, str]] = [
    ("山东科技大学", "UG", 2025, "https://xxgk.sdust.edu.cn/info/1065/2006.htm"),
    ("山东财经大学", "UG", 2025, "http://xxgk.sdufe.edu.cn/info/1176/2771.htm"),
    ("山东财经大学燕山学院", "UG", 2025, "https://ysbgs.sdufe.edu.cn/info/1138/4469.htm"),
    ("湖北工程学院", "UG", 2025, "https://xxgk.hbeu.edu.cn/info/2405/24743.htm"),
    ("东北石油大学", "UG", 2025, "https://jxzlzx.nepu.edu.cn/info/1067/3418.htm"),
    ("青岛农业大学", "UG", 2025, "https://jw.qau.edu.cn/content/glpg/6d7b0a8a5675451aa4f51b068e7225d5"),
    ("山东工商学院", "UG", 2025, "https://xxgk.sdtbu.edu.cn/info/1017/2933.htm"),
    ("武汉工程大学", "UG", 2025, "https://xxgk.wit.edu.cn/info/1210/8727.htm"),
    ("上海电力大学", "UG", 2025, "https://xxgk.shiep.edu.cn/30/13/c6185a274451/page.htm"),
    ("浙江万里学院", "UG", 2025, "https://career.zwu.edu.cn/4e/8c/c8883a216716/page.htm"),
    ("南京大学", "UG", 2025, "https://xxgk.nju.edu.cn/b3/3b/c16401a832315/page.htm"),
    ("湖北科技学院", "UG", 2025, "https://xxgkw.hbust.edu.cn/info/1179/2839.htm"),
    ("苏州工业职业技术学院", "VOC", 2025, "https://www.siit.edu.cn/2026/1029/c3601a116160/page.htm"),
    ("青岛职业技术学院", "VOC", 2025, "https://www.qtc.edu.cn/info/1162/46441.htm"),
    ("长春职业技术学院", "VOC", 2025, "https://www.cvit.edu.cn/info/1212/2135.htm"),
    ("珠海城市职业技术学院", "VOC", 2025, "https://www.zhcpt.edu.cn/info/2058/86788.htm"),
    ("广东省外语艺术职业学院", "VOC", 2025, "https://www.gtcfla.edu.cn/info/1537/65724.htm"),
    ("深圳信息职业技术学院", "VOC", 2025, "https://www.suit-sz.edu.cn/info/1171/17996.htm"),
    ("广西机电职业技术学院", "VOC", 2025, "https://www.gxcme.edu.cn/zlglc/info/1147/1244.htm"),
    ("浙江工商职业技术学院", "VOC", 2025, "https://www.zjbti.net.cn/2026/0112/c1728a54526/page.htm"),
    ("四川商务职业学院", "VOC", 2024, "https://www.scsw.edu.cn/ddb/info/1052/1844.htm"),
    ("长江工程职业技术学院", "VOC", 2025, "https://zlglc.cjit.edu.cn/info/1107/2628.htm"),
    ("茂名职业技术学院", "VOC", 2025, "https://www.mmpt.edu.cn/nbzlzdygj/info/1002/1163.htm"),
    ("上海东海职业技术学院", "VOC", 2024, "https://kf.esu.edu.cn/2025/0117/c5930a74182/page.htm"),
]

PROVINCIAL_GOV_SEEDS: list[tuple[str, str]] = [
    ("山东省", "http://edu.shandong.gov.cn/col/col11980/index.html"),
    ("山东省", "http://edu.shandong.gov.cn/col/col11982/index.html"),
    ("山东省", "http://edu.shandong.gov.cn/col/col11969/index.html"),
    ("北京市", "https://jw.beijing.gov.cn/xxgk/"),
    ("北京市", "https://jw.beijing.gov.cn/xxgk/2024zcwj/"),
]


def _extract_all_gallery_img_urls(html: str, page_url: str) -> list[str]:
    found: list[str] = []
    # Pattern 1: /__local/...jpg|jpeg|png
    for m in re.findall(r"(/__local/[A-Za-z0-9_/.-]+\.(?:jpg|jpeg|png))", html, re.I):
        found.append(urllib.parse.urljoin(page_url, m))
    # Pattern 2: virtual_attach_file.vsb?...&e=.jpg|jpeg|png
    for m in re.findall(r"([^\"'\s<>]*virtual_attach_file\.vsb\?[^\"'\s<>]+?e=\.(?:jpg|jpeg|png))", html, re.I):
        found.append(urllib.parse.urljoin(page_url, m.replace("&amp;", "&")))
    # Pattern 3: /_upload/article/images/...jpg|jpeg|png
    for m in re.findall(r"(/_upload/article/images/[A-Za-z0-9_/.-]+\.(?:jpg|jpeg|png))", html, re.I):
        found.append(urllib.parse.urljoin(page_url, m))
    # Pattern 4: vsb_pdf_image_data / pdfpage / upload images inside <img> tags
    soup = BeautifulSoup(html, "html.parser")
    for img in soup.find_all("img"):
        for attr in ("src", "orisrc", "vurl", "data-src", "data-original"):
            val = (img.get(attr) or "").strip()
            if not val or val.startswith("data:"):
                continue
            low = val.lower()
            if any(k in low for k in ("logo", "banner", "icon", "qrcode", "ewm", "wx", "weibo", "footer", "head")):
                continue
            if any(ext in low for ext in (".jpg", ".jpeg", ".png", "virtual_attach_file.vsb")):
                found.append(urllib.parse.urljoin(page_url, val.replace("&amp;", "&")))
    return list(dict.fromkeys(found))


def _rescue_imggallery_one(
    uni: str,
    grp: str,
    expected_yr: int,
    url: str,
    tier: str,
    prov: str,
    t1_dest_keys: set[tuple[str, int]],
) -> dict[str, Any] | None:
    if (uni, expected_yr) in t1_dest_keys:
        return None
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    code, raw, ct, final_url = _http_get(sess, url, timeout=(8, 18))
    if code != 200 or not raw:
        return None
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

    if raw[:5] == b"%PDF-" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
        return save_and_parse_extended(uni, grp, tier, prov, final_url, raw, f"{uni} {expected_yr}", t1_dest_keys, pdf_dir, doc_dir)

    try:
        html = raw.decode("utf-8")
    except UnicodeDecodeError:
        html = raw.decode("gb18030", errors="ignore")
    soup = BeautifulSoup(html, "html.parser")
    title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:160]
    yr = _infer_year(title, final_url) or expected_yr
    if (uni, yr) in t1_dest_keys:
        return None

    # First check hidden PDF/DOCX/DOC attachments (including pdf.js iframe / showVsbpdfIframe!)
    for _item in _extract_hidden_binary_urls(html, final_url):
        hurl = _item[1] if isinstance(_item, tuple) else _item
        hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
        if y1mod._is_bad_link(hurl, f"{title} {hhint}"):
            continue
        c2, r2, _, fu2 = _http_get(sess, hurl, timeout=(8, 25))
        if c2 == 200 and r2:
            res = save_and_parse_extended(uni, grp, tier, prov, fu2, r2, f"{uni} {yr} {title} {hhint}", t1_dest_keys, pdf_dir, doc_dir)
            if res:
                return res

    # Second: check multi-page image gallery
    img_urls = _extract_all_gallery_img_urls(html, final_url)
    if len(img_urls) < 3:
        return None
    pil_pages: list[Image.Image] = []
    for iu in img_urls[:55]:
        c2, r2, _, _ = _http_get(sess, iu, timeout=(6, 12))
        if c2 == 200 and len(r2) > 8000:
            try:
                im = Image.open(io.BytesIO(r2)).convert("RGB")
                # Filter out small banners/icons; keep document page proportions
                if im.width >= 450 and im.height >= 450:
                    pil_pages.append(im)
            except Exception:
                continue
    if len(pil_pages) < 3:
        return None
    buf = io.BytesIO()
    pil_pages[0].save(buf, format="PDF", save_all=True, append_images=pil_pages[1:], resolution=120.0)
    pdf_bytes = buf.getvalue()
    sha = hashlib.sha256(pdf_bytes).hexdigest()
    pdf_dir.mkdir(parents=True, exist_ok=True)
    fp = pdf_dir / f"{uni}_{yr}_imggal_{sha[:8]}.pdf"
    fp.write_bytes(pdf_bytes)
    return {
        "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
        "cohort_year": yr, "source_url": final_url, "sha256": sha,
        "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
        "raw_bytes": len(pdf_bytes), "status": "pdf_imggallery", "metrics": {},
        "audit_snippet": f"vsb_imggallery_v2({len(pil_pages)}p): {title[:90]}",
    }


def _crawl_provincial_gov(
    prov: str,
    seed_url: str,
    reg_names: list[str],
    reg_map: dict[str, dict[str, Any]],
    t1_dest_keys: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen: set[str] = set()
    code, raw, _, final_url = _http_get(sess, seed_url, timeout=(8, 15))
    if code != 200 or not raw:
        return hits
    try:
        html = raw.decode("utf-8")
    except UnicodeDecodeError:
        html = raw.decode("gb18030", errors="ignore")
    soup = BeautifulSoup(html, "html.parser")
    cand_articles: list[tuple[str, str]] = []
    for a in soup.find_all("a", href=True):
        txt = a.get_text(" ", strip=True)
        href = (a.get("href") or "").strip()
        if not href or href.startswith(("#", "javascript:")):
            continue
        if any(k in txt for k in ("本科教学质量报告", "高等职业教育质量", "就业质量", "质量年度报告")):
            cand_articles.append((txt, urllib.parse.urljoin(final_url, href)))

    for txt, aurl in cand_articles[:40]:
        if aurl in seen:
            continue
        seen.add(aurl)
        c2, r2, _, fu2 = _http_get(sess, aurl, timeout=(8, 15))
        if c2 != 200 or not r2:
            continue
        try:
            h2 = r2.decode("utf-8")
        except UnicodeDecodeError:
            h2 = r2.decode("gb18030", errors="ignore")
        s2 = BeautifulSoup(h2, "html.parser")
        for a2 in s2.find_all("a", href=True):
            t2 = a2.get_text(" ", strip=True)
            hr2 = (a2.get("href") or "").strip()
            full2 = urllib.parse.urljoin(fu2, hr2)
            if not any(k in full2.lower() for k in (".pdf", ".docx", ".doc", "downfile.jsp")):
                continue
            c3, r3, _, fu3 = _http_get(sess, full2, timeout=(8, 22))
            if c3 != 200 or not r3:
                continue
            # Identify uni name from link text or PDF cover
            matched = None
            for nm in sorted(reg_names, key=len, reverse=True):
                if len(nm) >= 4 and (nm in t2 or nm in txt):
                    matched = nm
                    break
            if not matched and r3[:5] == b"%PDF-":
                with tempfile.NamedTemporaryFile(suffix=".pdf") as tf:
                    tf.write(r3)
                    tf.flush()
                    try:
                        hd = subprocess.check_output(["pdftotext", "-l", "2", tf.name, "-"], stderr=subprocess.DEVNULL, timeout=8).decode("utf-8", "ignore").replace(" ", "").replace("\n", "")
                    except Exception:
                        hd = ""
                for nm in sorted(reg_names, key=len, reverse=True):
                    if len(nm) >= 4 and nm in hd:
                        matched = nm
                        break
            if not matched:
                continue
            rinfo = reg_map[matched]
            tier = rinfo.get("uni_tier", "普通本科")
            grp = "VOC" if ("高职" in tier or "专科" in tier) else "UG"
            pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
            doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR
            res = save_and_parse_extended(
                matched, grp, tier, rinfo.get("province", prov),
                fu3, r3, f"{matched} {txt} {t2}", t1_dest_keys, pdf_dir, doc_dir,
            )
            if res:
                hits.append(res)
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

    print(f"[Z8 IMGGALLERY + GOV] Checking {len(IMGGALLERY_TARGETS)} gallery portals + {len(PROVINCIAL_GOV_SEEDS)} provincial gov hubs...", flush=True)
    t0 = time.time()
    lock = threading.Lock()
    stats = Counter()

    with FETCH_JSONL.open("w", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
            futs_g = []
            for uni, grp, yr, url in IMGGALLERY_TARGETS:
                rinfo = reg_map.get(uni, {})
                tier = rinfo.get("uni_tier", "普通本科" if grp == "UG" else "高职（专科）")
                prov = rinfo.get("province", "")
                futs_g.append(ex.submit(_rescue_imggallery_one, uni, grp, yr, url, tier, prov, set(t1_dest_keys)))
            futs_p = [
                ex.submit(_crawl_provincial_gov, prov, url, reg_names, reg_map, set(t1_dest_keys))
                for prov, url in PROVINCIAL_GOV_SEEDS
            ]
            for fut in concurrent.futures.as_completed(futs_g):
                try:
                    h = fut.result()
                except Exception as exc:
                    print(f"  [Z8-GAL-ERR] {exc}", flush=True)
                    continue
                if h:
                    with lock:
                        fout.write(json.dumps(h, ensure_ascii=False) + "\n")
                        fout.flush()
                        stats[h["status"]] += 1
                        print(f"  [Z8-GAL-HIT] {h['uni_name_cn']} ({h['group']}) {h['cohort_year']} | {h['status']} | {h.get('audit_snippet', '')[:85]}", flush=True)
            for fut in concurrent.futures.as_completed(futs_p):
                try:
                    hs = fut.result()
                except Exception as exc:
                    print(f"  [Z8-GOV-ERR] {exc}", flush=True)
                    continue
                for h in hs:
                    with lock:
                        fout.write(json.dumps(h, ensure_ascii=False) + "\n")
                        fout.flush()
                        stats[h["status"]] += 1
                        print(f"  [Z8-GOV-HIT] {h['uni_name_cn']} ({h['group']}) {h['cohort_year']} | {h['status']} | dest={(h.get('metrics') or {}).get('dest_rate')}", flush=True)

    print(f"[Z8 DONE] Elapsed={time.time()-t0:.1f}s | stats={dict(stats)}", flush=True)


def stage_merge() -> None:
    if not FETCH_JSONL.exists():
        print("[Z8 MERGE] Missing fetch jsonl.", flush=True)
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_z8_{o.get('raw_format','pdf')}"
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
                "audit_note": f"Z8_imggal_gov: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"Z8_imggal_gov: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Z8_official_report_meta_no_headline_dest",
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
        f"[Z8 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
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
