#!/usr/bin/env python3
"""
campaign_z2_ug_xxgk_deep_pagination.py
======================================
Campaign Z2 (Round 2 of Z-series 10-Round Sweep):
  Deep Longitudinal Pagination Harvester on ALL Proven Regular Undergrad `.edu.cn`
  `xxgk`/`jwc`/`job` Portals (targeting missing 2018-2025 UG longitudinal cells!).

  Why this is genuinely orthogonal:
    - Prior crawlers only scanned page 1 of `xxgk` / `bkjxzlbg` list pages, which
      often only show the latest 1-2 years while 2018-2023 reports sit on page 2..6
      (`下页`/`下一页`, `list2.htm`, `bkjxzlbg/1.htm`, `?page=2`, etc.)!
    - Also adds native legacy `.doc` (OLE2 via `/usr/bin/antiword`), `.zip` archive
      unpacking, AND VSB `vsb_pdf_image_data` JPEG-gallery -> lossless PDF assembly
      for MinerU VLM!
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

OUT_DIR = ROOT / "data" / "campaign_z" / "z2"
FETCH_JSONL = OUT_DIR / "z2_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "z2_done_unis.txt"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SKIP_WAF_DOMAINS = {"cqu.edu.cn", "scu.edu.cn", "hit.edu.cn", "xzu.edu.cn", "ppsuc.edu.cn"}

STRICT_BAD_HEAD = (
    "信息公开工作年度报告", "信息公开年度报告", "信息公开办法", "信息公开实施办法",
    "评价办法", "实施条例", "建设指南", "信息摘要", "评估实施方案", "合格评估办法",
    "巡查情况通报", "工作简报", "高教动态", "申报书", "部门预算", "部门决算",
    "单位预算", "单位决算", "招生章程", "中外合作办学", "年度工作计划", "审计报告", "校历",
)
STRICT_GOOD_HEAD = (
    "本科教学质量报告", "毕业生就业质量", "就业质量年度报告", "就业质量报告",
    "高等职业教育质量年度报告", "高等职业教育质量报告", "职业教育质量年度报告",
    "职业教育质量报告", "升学就业质量报告", "本科教育质量报告", "质量年度报告",
    "教学质量年度报告",
)

REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "质量年度报告",
    "本科教学质量", "就业报告", "去向落实",
)
NAV_KW = (
    "教学质量", "本科教学质量报告", "毕业生就业质量", "就业质量报告",
    "质量报告", "质量年报", "信息公开", "教学评估", "学生事务",
)
NEXT_PAGE_KW = ("下页", "下一页", "next", "»")


def save_and_parse_extended(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    url: str,
    raw: bytes,
    hint: str,
    t1_dest_keys: set[tuple[str, int]],
    pdf_dir: pathlib.Path,
    doc_dir: pathlib.Path,
) -> dict[str, Any] | None:
    """Extended parser supporting PDF, DOCX, legacy OLE2 .doc (via antiword), and .zip bundles."""
    if y1mod._is_bad_link(hint, url):
        return None
    is_ug = grp == "UG"
    sha = hashlib.sha256(raw).hexdigest()

    # 1. Legacy .doc (OLE2 compound file: D0 CF 11 E0) -> antiword!
    if raw[:4] == b"\xd0\xcf\x11\xe0" and len(raw) >= 6000:
        with tempfile.NamedTemporaryFile(suffix=".doc", delete=True) as tf:
            tf.write(raw)
            tf.flush()
            try:
                txt = subprocess.check_output(["antiword", tf.name], stderr=subprocess.DEVNULL, timeout=14).decode("utf-8", "ignore")
            except Exception:
                txt = ""
        if len(txt.strip()) < 400:
            return None
        head = txt[:600].replace("\n", " ")
        if any(b in head for b in STRICT_BAD_HEAD) and not any(g in head for g in STRICT_GOOD_HEAD):
            return None
        if not any(g in txt[:3000] for g in STRICT_GOOD_HEAD):
            return None
        yr = _infer_year(hint + "\n" + txt[:2500], url)
        if not yr or not (2018 <= yr <= 2026) or (uni, yr) in t1_dest_keys:
            return None
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        m = _norm_metrics(metrics or {})
        if m.get("dest_rate") is None:
            return None
        doc_dir.mkdir(parents=True, exist_ok=True)
        fp = doc_dir / f"{uni}_{yr}_{sha[:8]}.doc"
        fp.write_bytes(raw)
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "doc",
            "raw_bytes": len(raw), "status": "doc_ok", "metrics": m,
            "audit_snippet": (snip or hint)[:120],
        }

    # 2. ZIP bundle containing PDF or DOCX/DOC!
    if raw[:4] == b"PK\x03\x04" and len(raw) >= 5000:
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                names = zf.namelist()
                if "word/document.xml" not in names:
                    for nm in names:
                        low_n = nm.lower()
                        if low_n.endswith((".pdf", ".docx", ".doc")) and not nm.startswith("__MACOSX"):
                            inner = zf.read(nm)
                            if len(inner) >= 5000:
                                res = save_and_parse_extended(
                                    uni, grp, tier, prov, url, inner,
                                    f"{hint} {nm}", t1_dest_keys, pdf_dir, doc_dir,
                                )
                                if res:
                                    return res
                    return None
        except Exception:
            pass

    # 3. Standard PDF or DOCX via y1mod (with extra strict head check)
    y1mod.UG_PDF_DIR = pdf_dir if is_ug else y1mod.UG_PDF_DIR
    y1mod.VOC_PDF_DIR = pdf_dir if not is_ug else y1mod.VOC_PDF_DIR
    y1mod.UG_DOC_DIR = doc_dir if is_ug else y1mod.UG_DOC_DIR
    y1mod.VOC_DOC_DIR = doc_dir if not is_ug else y1mod.VOC_DOC_DIR
    res = y1mod._save_and_parse_missing(uni, grp, tier, prov, url, raw, hint, t1_dest_keys)
    if res and res.get("raw_format") == "pdf" and res.get("status") != "pdf_scanned":
        fp = ROOT / res["local_archive"]
        if fp.exists():
            try:
                head = subprocess.check_output(["pdftotext", "-l", "2", str(fp), "-"], stderr=subprocess.DEVNULL, timeout=8).decode("utf-8", "ignore")[:500].replace("\n", " ")
            except Exception:
                head = ""
            if head and any(b in head for b in STRICT_BAD_HEAD) and not any(g in head for g in STRICT_GOOD_HEAD):
                fp.unlink(missing_ok=True)
                return None
    return res


def try_assemble_vsb_imggallery(
    sess: requests.Session,
    html: str,
    page_url: str,
    title: str,
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    t1_dest_keys: set[tuple[str, int]],
    pdf_dir: pathlib.Path,
) -> dict[str, Any] | None:
    """If an official report article renders PDF pages as JPEGs via vsb_pdf_image_data, assemble into lossless PDF for MinerU VLM."""
    if not any(g in title for g in STRICT_GOOD_HEAD):
        return None
    if any(b in title for b in STRICT_BAD_HEAD):
        return None
    yr = _infer_year(title, page_url)
    if not yr or not (2018 <= yr <= 2026) or (uni, yr) in t1_dest_keys:
        return None

    m_imgs = re.findall(r"(/__local/[A-Za-z0-9_/.-]+\.(?:jpg|jpeg|png))", html, re.I)
    if len(m_imgs) < 3:
        return None
    m_imgs = list(dict.fromkeys(m_imgs))[:45]
    from PIL import Image
    pil_pages = []
    for rel in m_imgs:
        iu = urllib.parse.urljoin(page_url, rel)
        code, raw, _, _ = _http_get(sess, iu, timeout=(6, 12))
        if code == 200 and len(raw) > 5000:
            try:
                im = Image.open(io.BytesIO(raw)).convert("RGB")
                if im.width >= 400 and im.height >= 400:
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
        "cohort_year": yr, "source_url": page_url, "sha256": sha,
        "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
        "raw_bytes": len(pdf_bytes), "status": "pdf_imggallery", "metrics": {},
        "audit_snippet": f"vsb_imggallery({len(pil_pages)}p): {title[:90]}",
    }


def _crawl_paginated_uni(
    uni: str,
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
    t_start = time.time()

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
            uni, "UG", tier, prov, final_url, raw, hint,
            t1_dest_keys, UG_PDF_DIR, UG_DOC_DIR,
        )
        if res:
            hits.append(res)
            if res.get("status") in ("pdf_ok", "docx_ok", "doc_ok") and (res.get("metrics") or {}).get("dest_rate") is not None:
                t1_dest_keys.add((uni, int(res["cohort_year"])))

    def _visit_list_and_articles(url: str, depth: int, base_root: str, page_hops: int = 0) -> None:
        if url in seen_pages or depth > 2 or page_hops > 5 or time.time() - t_start > 50:
            return
        seen_pages.add(url)
        code, raw, ct, final_url = _http_get(sess, url, timeout=(6, 12))
        if code != 200 or not raw:
            return
        ct = (ct or "").lower()
        if raw[:5] == b"%PDF-" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0") or "pdf" in ct or "word" in ct or "msword" in ct:
            _try_file(final_url, final_url, pre_raw=raw)
            return

        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:160]

        found_bin_here = False
        for _item in _extract_hidden_binary_urls(html, final_url):
            hurl = _item[1] if isinstance(_item, tuple) else _item
            hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
            if not y1mod._is_bad_link(hurl, f"{title} {hhint}"):
                _try_file(hurl, f"{title} {hhint} {hurl}")
                found_bin_here = True

        # Follow links: binaries, report articles, nav categories, AND pagination links!
        report_articles: list[str] = []
        nav_pages: list[str] = []
        next_list_pages: list[str] = []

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
                    found_bin_here = True
            else:
                fhost = urllib.parse.urlparse(full).netloc.lower()
                if base_root and not fhost.endswith(base_root):
                    continue
                low_t = txt.lower()
                # Pagination link detection (下页 / 下一页 / list2.htm / ?page=2)
                if depth <= 1 and page_hops < 4 and (
                    any(nk == low_t or nk in low_t for nk in NEXT_PAGE_KW)
                    or re.search(r"list[2-6]\.(?:htm|psp)$|/bkjxzlbg/[1-5]\.htm$|[?&]page=[2-5]\b", low_f)
                ):
                    if full not in seen_pages:
                        next_list_pages.append(full)
                elif depth < 2 and (any(k in txt for k in REPORT_KW) or any(k in low_f for k in ("bkjxzl", "jyzl", "zlbg", "zlnb"))):
                    # Skip if we ALREADY have this exact year in t1_dest_keys
                    yr_guess = _infer_year(txt, full)
                    if yr_guess and (uni, yr_guess) in t1_dest_keys and any(x in low_f for x in ("/info/", "/page.htm", "content.jsp", "article")):
                        continue
                    report_articles.append(full)
                elif depth == 0 and any(k in txt for k in NAV_KW):
                    nav_pages.append(full)

        # If this is an official report article with NO binary PDF, check VSB image gallery!
        if not found_bin_here and depth >= 1:
            ig = try_assemble_vsb_imggallery(sess, html, final_url, title, uni, "UG", tier, prov, t1_dest_keys, UG_PDF_DIR)
            if ig:
                hits.append(ig)

        for au in report_articles[:16]:
            _visit_list_and_articles(au, depth + 1, base_root, page_hops)
        for npu in next_list_pages[:3]:
            _visit_list_and_articles(npu, depth, base_root, page_hops + 1)
        for nu in nav_pages[:5]:
            _visit_list_and_articles(nu, depth + 1, base_root, page_hops)

    for su in seeds:
        if time.time() - t_start > 50:
            break
        host = urllib.parse.urlparse(su).netloc.lower()
        if any(host.endswith(w) for w in SKIP_WAF_DOMAINS):
            continue
        parts = host.split(".")
        base_root = ".".join(parts[-3:]) if host.endswith(".edu.cn") else ".".join(parts[-2:])
        _visit_list_and_articles(su, 0, base_root, 0)
    return hits


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    t1_dest_keys: set[tuple[str, int]] = set()
    ug_urls: dict[str, list[tuple[int, str]]] = {}
    for r in panel:
        if not is_t1(r.get("extraction_method", "")):
            continue
        u = r["uni_name_cn"]
        yr = int(r["cohort_year"])
        if r.get("dest_rate") is not None:
            t1_dest_keys.add((u, yr))
        info = reg.get(u, {})
        if info.get("level") != "本科":
            continue
        src = str(r.get("source_url", "") or "")
        if ".edu.cn" in src and src.startswith("http"):
            ug_urls.setdefault(u, []).append((yr, src))

    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}
    seen_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    seen_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    # Target ALL Regular UG unis with proven .edu.cn portals missing >= 2 years in 2018-2025!
    targets: list[tuple[str, str, str, list[str]]] = []
    for u, url_list in ug_urls.items():
        if u in done_unis:
            continue
        miss_cnt = sum(1 for y in range(2018, 2026) if (u, y) not in t1_dest_keys)
        if miss_cnt < 2:
            continue
        info = reg.get(u, {})
        seeds = y1mod._derive_seed_urls(url_list)
        if seeds:
            targets.append((u, info.get("uni_tier", "普通本科"), info.get("province", ""), seeds))

    # Prioritize universities with the most missing longitudinal cells first
    targets.sort(key=lambda x: -sum(1 for y in range(2018, 2026) if (x[0], y) not in t1_dest_keys))
    print(f"[Z2 UG PAGINATION] Deep-paginating {len(targets)} proven UG .edu.cn portals (32 threads)...", flush=True)

    t0 = time.time()
    stats = Counter()
    lock = threading.Lock()
    done = 0

    def _run_one(it: tuple[str, str, str, list[str]]) -> tuple[str, list[dict[str, Any]]]:
        u, tier, prov, seeds = it
        return u, _crawl_paginated_uni(u, tier, prov, seeds, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        futs = {ex.submit(_run_one, it): it for it in targets}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                u, rows = fut.result()
            except Exception:
                continue
            with lock:
                with DONE_UNIS_TXT.open("a", encoding="utf-8") as df:
                    df.write(u + "\n")
                for row in rows:
                    sha = row.get("sha256", "")
                    if sha and sha in seen_shas:
                        continue
                    seen_shas.add(sha)
                    with FETCH_JSONL.open("a", encoding="utf-8") as jf:
                        jf.write(json.dumps(row, ensure_ascii=False) + "\n")
                    stats[row.get("status", "other")] += 1
                    print(
                        f"  [Z2-HIT] {row['uni_name_cn']} {row['cohort_year']} | "
                        f"{row['status']} | dest={(row.get('metrics') or {}).get('dest_rate')} | {row['source_url'][:85]}",
                        flush=True,
                    )
                if done % 60 == 0 or done == len(targets):
                    print(f"  [Z2 {done}/{len(targets)} in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)

    print(f"[Z2 CRAWL DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Z2 MERGE] Missing z2_fetched.jsonl", flush=True)
        return 1
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    added_dest = upgraded_t2 = upgraded_t1 = added_meta = 0
    by_yr = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "doc_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        key = (uni, yr)
        method = f"undergrad_campaign_z2_{o.get('raw_format','pdf')}"

        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1 += 1
                    by_yr[yr] += 1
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
                "audit_note": f"Z2_ug_pagination: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_yr[yr] += 1
        else:
            if not has_dest and o.get("status") == "pdf_no_dest":
                # Only add meta_T1 if genuinely verified report
                fp = ROOT / o["local_archive"]
                if not fp.exists():
                    continue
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
                "audit_note": f"Z2_ug_pagination: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Z2_official_report_meta_no_headline_dest",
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
            by_yr[yr] += 1

    if added_dest + upgraded_t2 + upgraded_t1 + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)

    print(
        f"[Z2 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1} | added_meta_T1={added_meta} | "
        f"by_yr={dict(sorted(by_yr.items()))} | Master={len(panel)}",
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
