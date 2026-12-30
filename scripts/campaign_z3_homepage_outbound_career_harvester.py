#!/usr/bin/env python3
"""
campaign_z3_homepage_outbound_career_harvester.py
=================================================
Campaign Z3 (Round 3 of Z-series 10-Round Sweep):
  Official `.edu.cn` Homepage Outbound `就业网` / `信息公开` Career-Portal Harvester!

  Why this is genuinely orthogonal:
    - Over 600+ Chinese universities host their official campus employment website
      on standardized university SaaS career domains (`*.bysjy.com.cn`, `*.jysd.com`,
      `*.91job.org.cn`, `*.sdbys.com`, `*.hnbys.haedu.gov.cn`, `*.ahbys.com`,
      `*.gxbys.com`, `*.scbys.com`, `*.sjbys.cn`, `*.jiuye.net`, `*.job9151.com`)
      or custom subdomains (`career.*`, `disclosure.*`, `pjb.*`, `zjzx.*`) linked
      directly from their official `.edu.cn` homepage!
    - Prior `.edu.cn`-restricted crawlers dropped all cross-domain outbound links!
    - Here, we visit the official `.edu.cn` homepage ONLY, follow ONLY links whose
      anchor text explicitly says `就业网`/`就业信息网`/`就业指导`/`招生就业`/`信息公开`
      into official career portals, and crawl those verified career sites for
      2018-2026 employment quality reports (PDF / DOCX / legacy DOC / ZIP / VSB img)!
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
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from campaign_z2_ug_xxgk_deep_pagination import (
    STRICT_BAD_HEAD,
    STRICT_GOOD_HEAD,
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

OUT_DIR = ROOT / "data" / "campaign_z" / "z3"
FETCH_JSONL = OUT_DIR / "z3_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "z3_done_unis.txt"
CAREER_MAP_JSON = OUT_DIR / "z3_discovered_career_urls.json"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SKIP_WAF_DOMAINS = {"cqu.edu.cn", "scu.edu.cn", "hit.edu.cn", "xzu.edu.cn", "ppsuc.edu.cn"}

OFFICIAL_CAREER_SAAS = (
    "bysjy.com.cn", "jysd.com", "91job.org.cn", "sdbys.com", "hnbys.haedu.gov.cn",
    "ahbys.com", "gxbys.com", "scbys.com", "sjbys.cn", "job9151.com",
    "jiuye.net", "ncss.cn", "bys.ln.gov.cn", "hljbys.org.cn", "jybys.net.cn",
    "cqbys.com", "ynbys.cn", "fjbys.com", "jsbys.com", "zjbys.com", "hbbys.cn",
)
OUTBOUND_ANCHOR_KW = (
    "就业网", "就业信息", "就业指导", "就业服务", "就业创业", "毕业生就业",
    "招生就业", "信息公开", "质量报告", "质量年报", "本科教学质量", "career",
)
REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "质量年度报告",
    "毕业生就业质量", "本科教学质量", "去向落实", "就业报告",
)
CAREER_NAV_KW = (
    "质量报告", "就业质量", "年度报告", "通知公告", "新闻动态", "信息公开",
    "资料下载", "下载中心", "政策法规", "就业工作", "质量年报", "毕业去向",
)


def _crawl_outbound_career(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    root_domain: str,
    t1_dest_keys: set[tuple[str, int]],
) -> tuple[list[str], list[dict[str, Any]]]:
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    discovered_careers: list[str] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    t_start = time.time()
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

    # Step 1: Fetch official homepage to discover outbound career / disclosure portals
    home_html = ""
    home_final = ""
    for prefix in ("https://www.", "http://www.", "https://"):
        u0 = f"{prefix}{root_domain}/"
        code, raw, _, fu = _http_get(sess, u0, timeout=(6, 10))
        if code == 200 and raw and len(raw) > 800:
            try:
                home_html = raw.decode("utf-8")
            except UnicodeDecodeError:
                home_html = raw.decode("gb18030", errors="ignore")
            home_final = fu
            break

    if not home_html:
        return [], []

    soup = BeautifulSoup(home_html, "html.parser")
    career_seeds: list[tuple[int, str]] = []
    seen_s: set[str] = set()

    for a in soup.find_all("a", href=True):
        href = (a.get("href") or "").strip()
        if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
            continue
        txt = a.get_text(" ", strip=True)
        full = urllib.parse.urljoin(home_final, href)
        p = urllib.parse.urlparse(full)
        host = p.netloc.lower()
        if not host or not p.scheme.startswith("http"):
            continue
        # Must be either an official career SaaS host OR a different subdomain on same root_domain with career/xxgk anchor
        is_saas = any(host.endswith(sd) or f".{sd}" in host for sd in OFFICIAL_CAREER_SAAS)
        is_same_sub = host.endswith(root_domain) and host != urllib.parse.urlparse(home_final).netloc.lower()
        if is_saas and full not in seen_s:
            seen_s.add(full)
            career_seeds.append((0, full))
            discovered_careers.append(full)
        elif is_same_sub and any(k in txt.lower() for k in OUTBOUND_ANCHOR_KW):
            if any(k in host for k in ("career", "job", "jiuye", "jy", "zsjy", "disclosure", "xxgk", "pjb", "zjzx", "pgzx", "zl")):
                if full not in seen_s:
                    seen_s.add(full)
                    career_seeds.append((1, full))
                    discovered_careers.append(full)

    if not career_seeds:
        return [], []

    career_seeds.sort(key=lambda x: x[0])

    def _try_file(furl: str, hint: str, pre_raw: bytes | None = None) -> None:
        if furl in seen_files or time.time() - t_start > 45:
            return
        seen_files.add(furl)
        raw = pre_raw
        final_url = furl
        if raw is None:
            code, raw, _, final_url = _http_get(sess, furl, timeout=(6, 15))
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

    def _visit(url: str, depth: int, allow_host: str) -> None:
        if url in seen_pages or depth > 2 or time.time() - t_start > 45:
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
        sp = BeautifulSoup(html, "html.parser")
        title = (sp.title.get_text(" ", strip=True) if sp.title else "")[:160]

        found_bin = False
        for _item in _extract_hidden_binary_urls(html, final_url):
            hurl = _item[1] if isinstance(_item, tuple) else _item
            hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
            if not y1mod._is_bad_link(hurl, f"{title} {hhint}"):
                _try_file(hurl, f"{title} {hhint} {hurl}")
                found_bin = True

        next_links: list[tuple[int, str]] = []
        for a in sp.find_all("a", href=True):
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
                if fhost != allow_host and not fhost.endswith("." + allow_host):
                    continue
                if any(k in txt for k in REPORT_KW) or any(k in low_f for k in ("zlbg", "zlnb", "jyzl", "bkjxzl", "report")):
                    next_links.append((0, full))
                elif depth == 0 and any(k in txt for k in CAREER_NAV_KW):
                    next_links.append((1, full))

        if not found_bin and depth >= 1:
            ig = try_assemble_vsb_imggallery(sess, html, final_url, title, uni, grp, tier, prov, t1_dest_keys, pdf_dir)
            if ig:
                hits.append(ig)

        next_links.sort(key=lambda x: x[0])
        for _, nu in next_links[:12]:
            _visit(nu, depth + 1, allow_host)

    for _, su in career_seeds[:4]:
        if time.time() - t_start > 45:
            break
        ah = urllib.parse.urlparse(su).netloc.lower()
        _visit(su, 0, ah)
    return discovered_careers, hits


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    t1_unis = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    t1_dest_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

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

    # Target ALL UG unis missing 2024 or 2025 (or Zero-T1) + Zero-T1 VOC with root_domain
    targets = []
    for r in reg:
        u = r["uni_name_cn"]
        rd = (r.get("root_domain") or "").strip().lower()
        if not rd or u in done_unis or rd in SKIP_WAF_DOMAINS:
            continue
        grp = "UG" if r.get("level") == "本科" else "VOC"
        is_zero = u not in t1_unis
        miss_2425 = ((u, 2024) not in t1_dest_keys) or ((u, 2025) not in t1_dest_keys)
        if is_zero or (grp == "UG" and miss_2425):
            targets.append((0 if is_zero else 1, u, grp, r.get("uni_tier", ""), r.get("province", ""), rd))
    targets.sort(key=lambda x: x[0])

    print(f"[Z3 OUTBOUND CAREER] Following homepage outbound career/disclosure links for {len(targets)} unis (32 threads)...", flush=True)
    t0 = time.time()
    stats = Counter()
    career_map: dict[str, list[str]] = {}
    lock = threading.Lock()
    done = 0

    def _run_one(it):
        _, u, grp, tier, prov, rd = it
        return u, _crawl_outbound_career(u, grp, tier, prov, rd, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        futs = {ex.submit(_run_one, it): it for it in targets}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                u, (c_urls, rows) = fut.result()
            except Exception:
                continue
            with lock:
                with DONE_UNIS_TXT.open("a", encoding="utf-8") as df:
                    df.write(u + "\n")
                if c_urls:
                    career_map[u] = c_urls
                for row in rows:
                    sha = row.get("sha256", "")
                    if sha and sha in seen_shas:
                        continue
                    seen_shas.add(sha)
                    with FETCH_JSONL.open("a", encoding="utf-8") as jf:
                        jf.write(json.dumps(row, ensure_ascii=False) + "\n")
                    stats[row.get("status", "other")] += 1
                    print(
                        f"  [Z3-HIT] {row['uni_name_cn']} ({row['group']}) {row['cohort_year']} | "
                        f"{row['status']} | dest={(row.get('metrics') or {}).get('dest_rate')} | {row['source_url'][:85]}",
                        flush=True,
                    )
                if done % 80 == 0 or done == len(targets):
                    print(f"  [Z3 {done}/{len(targets)} in {time.time()-t0:.1f}s] career_links={len(career_map)} stats={dict(stats)}", flush=True)

    CAREER_MAP_JSON.write_text(json.dumps(career_map, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Z3 CRAWL DONE in {time.time()-t0:.1f}s] career_links={len(career_map)} stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Z3 MERGE] Missing z3_fetched.jsonl", flush=True)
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_z3_{o.get('raw_format','pdf')}"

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
                "audit_note": f"Z3_outbound_career: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"Z3_outbound_career: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Z3_official_report_meta_no_headline_dest",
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
        f"[Z3 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1} | added_meta_T1={added_meta} | "
        f"new_voc_2425={len(new_voc_rows)} | new_t1_unis={len(new_t1_unis)} ({sorted(new_t1_unis)[:15]}) | "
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
