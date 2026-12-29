#!/usr/bin/env python3
"""
Campaign K-2: Full 1,228-College Vocational 2024-2025 Official Portal & Subdirectory Blitz
+ Campaign K-3: Full 1,095-University Undergrad 2024-2026 Verified-Portal Return Blitz!

Unifies BOTH massive 2024-2025-2026 sweeps into one super-clean, resumable multi-stage engine
using our FULLY UPGRADED v2 machinery:
  - `detect_report_year_v2()` (matches 2024-2025 / 2024～2025 / 2024—2025 with or without 学年,
    2025年度质量报告, 2025年质量年报, 2025-2026学年, AND inspects both link text & `title=` attribute!)
  - Re-visits EVERY university's ALREADY-VERIFIED official report parent directories & live hosts
    from Master Panel + prior state JSONLs (813 UG + 181 VOC known-live report directories!)
  - Probes ALL live DNS subdomains (from H-3 & I-1) + 8 brand-new UG quality subdomains
    (`bksy`, `bkjy`, `fzghc`, `jxzlpgzx`, `zljk`, `jxpj`, `pgb`, `zlpgzx`) + `www.<dom>` home &
    department subdirectories (`/xxgk/`, `/zlnb/`, `/zlbg/`, `/jwc/`, `/jy/`, `/zsjy/`, `/jxzl/`,
    `/xwgk/`, `/bkjxzlbg/`, `/ndbg/`)!
  - Full upgraded fetcher: 8-pattern + broad JS relative `.pdf` regex + `.docx` + VSB page-by-page
    JPG image-gallery stitcher + 2-col scorecard + immutable `.html` snapshot with SHA-256!

Stages:
  --stage dns_new        Fast DNS probe for 8 brand-new undergrad quality subdomains (30s)
  --stage discover_ug    2-hop return blitz across ALL UG universities missing 2024/2025/2026 Tier-1
  --stage discover_voc   2-hop blitz across ALL 1,228 Vocational colleges missing 2024/2025 Tier-1
  --stage fetch          Multi-threaded upgraded PDF/DOCX/ImgGallery/HTML fetcher with SHA-256
  --stage merge          Clean merge into Master Panel & Vocational 2024-2025 export table
"""
from __future__ import annotations

import argparse
import concurrent.futures
import html as html_lib
import json
import pathlib
import re
import sys
import time
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h3_dns_subdomain_blitz import BAD_TITLE_KWS, NAV_KWS, _check_host_dns, _fast_html
from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier
from campaign_k1_provincial_hubs_and_elite import detect_report_year_v2, fetch_upgraded_one
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_k" / "k23"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
NEW_DNS_JSON = OUT_DIR / "k_new_subdomains.json"
DISC_UG_JSONL = OUT_DIR / "k3_ug_discovered.jsonl"
DISC_VOC_JSONL = OUT_DIR / "k2_voc_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "k23_fetched.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"

NEW_UG_SUBS = ("bksy", "bkjy", "fzghc", "jxzlpgzx", "zljk", "jxpj", "pgb", "zlpgzx", "jwc", "xxgk")
VOC_SUBDIRS = ("/", "/xxgk/", "/zlnb/", "/zlbg/", "/jwc/", "/jy/", "/zsjy/", "/jxzl/", "/xwgk/", "/ndbg/")
UG_SUBDIRS = ("/xxgk/", "/jwc/", "/zlb/", "/bkjxzlbg/", "/jxzlbg/", "/zlbg/", "/xwgk/")


def _clean_root_domain(dom: str) -> str:
    d = (dom or "").strip().lower()
    if not d or "." not in d:
        return ""
    parts = d.split(".")
    # Fix accidental subdomain in registry like xiaoban.njmu.edu.cn -> njmu.edu.cn
    if len(parts) >= 4 and parts[-2] in ("edu", "ac", "gov", "org", "com", "net") and parts[-1] == "cn":
        return ".".join(parts[-3:])
    return d


def _collect_known_portals() -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """Mine EVERY already-verified official report directory & host from Master Panel & state JSONLs."""
    pdirs: dict[str, list[str]] = defaultdict(list)
    hosts: dict[str, list[str]] = defaultdict(list)

    def add(uni: str, u: str):
        if not uni or not u or not str(u).startswith(("http://", "https://")):
            return
        u = str(u).strip()
        p = urlparse(u)
        h = p.netloc.lower()
        if not h or any(b in h for b in ("jiuye.net", "tech.net.cn", "dxsbb.com", "gaokao.cn", "eol.cn", "weixin.qq.com", "baidu.com", "gov.cn")):
            return
        h_url = f"{p.scheme}://{h}/"
        if h_url not in hosts[uni]:
            hosts[uni].append(h_url)
        path = p.path or "/"
        if "/" in path.rstrip("/"):
            parent = path.rsplit("/", 1)[0] + "/"
            if len(parent) > 1 and not any(x in parent.lower() for x in ("__local", "/docs/", "/upload", "/files/", "/attach", "virtual_attach")):
                pu = f"{p.scheme}://{h}{parent}"
                if pu not in pdirs[uni]:
                    pdirs[uni].append(pu)
            if path.lower().endswith(("list.htm", "index.htm", "index.html", ".htm", ".html")) and any(k in path.lower() for k in ("zlbg", "zlnb", "bkjx", "jxzl", "xxgk", "list", "col", "ndbg")):
                if not re.search(r"/\d{4,}\.htm", path) and u not in pdirs[uni]:
                    pdirs[uni].insert(0, u)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            add(r["uni_name_cn"], r.get("source_url", ""))

    for jp in sorted((ROOT / "data").rglob("*.jsonl")):
        sjp = str(jp)
        if any(skip in sjp for skip in ("tech_net_cn", "qcc", "provenance_backfill", "campaign_k")):
            continue
        for ln in jp.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            u = o.get("uni_name_cn") or o.get("uni")
            if not u:
                continue
            for fld in ("page_url", "source_url", "pdf_url", "parent_dir"):
                if o.get(fld):
                    add(u, o[fld])
            for h in (o.get("hits") or []):
                if isinstance(h, dict):
                    add(u, h.get("page_url", ""))
                    add(u, h.get("pdf_url", ""))
    return pdirs, hosts


def stage_dns_new() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    w_path = ROOT / "data/campaign_i/i1/i1_wildcard_domains.json"
    wildcards = set(json.loads(w_path.read_text(encoding="utf-8"))) if w_path.exists() else set()

    doms = sorted({
        _clean_root_domain(r.get("root_domain", ""))
        for r in reg
        if r["uni_name_cn"] not in inelig and _clean_root_domain(r.get("root_domain", ""))
    })
    cands = [(d, f"{s}.{d}") for d in doms if d not in wildcards for s in NEW_UG_SUBS]
    print(f"[K DNS] Probing {len(cands)} high-value quality subdomains (140 threads)...", flush=True)
    t0 = time.time()
    live_by_dom: dict[str, list[str]] = defaultdict(list)
    done = 0
    hits = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=140) as ex:
        futs = {ex.submit(_check_host_dns, h): (d, h) for d, h in cands}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            d, h = futs[fut]
            try:
                if fut.result():
                    live_by_dom[d].append(h)
                    hits += 1
            except Exception:
                pass
    NEW_DNS_JSON.write_text(json.dumps(dict(live_by_dom), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[K DNS DONE in {time.time()-t0:.1f}s] live_hosts={hits} across {len(live_by_dom)} domains", flush=True)
    return 0


def _discover_one_v2(job: dict[str, Any]) -> dict[str, Any]:
    grp = job["group"]
    is_ug = grp == "UG"
    uni = job["uni_name_cn"]
    want = set(job["target_years"])
    seeds = job["seed_urls"]
    root_dom = job["root_domain"]

    t_start = time.time()
    DEADLINE = 18.0
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits_by_yr: dict[int, dict[str, Any]] = {}
    visited: set[str] = set()

    def scan_page(page_url: str, html_text: str, depth: int, via: str) -> list[str]:
        soup = BeautifulSoup(html_text, "html.parser")
        nav_links: list[tuple[int, str]] = []
        for a in soup.find_all("a", href=True):
            href = html_lib.unescape((a.get("href") or "").strip())
            if not href or href.startswith(("javascript:", "#", "mailto:", "tel:")):
                continue
            txt = f"{a.get_text(' ', strip=True)} {a.get('title') or ''}".strip()
            if not txt:
                continue
            full_u = urljoin(page_url, href)
            if full_u in visited:
                continue
            yr = detect_report_year_v2(txt, href, is_ug)
            if yr is not None and yr in want and yr not in hits_by_yr:
                hits_by_yr[yr] = {
                    "cohort_year": yr,
                    "title": txt[:120],
                    "url": full_u,
                    "via": via,
                }
                continue
            if depth <= 1 and any(k in txt for k in NAV_KWS) and not any(b in txt for b in BAD_TITLE_KWS):
                if root_dom and root_dom in urlparse(full_u).netloc.lower():
                    prio = 0 if any(k in txt for k in ("质量报告", "质量年报", "就业质量", "质量年度报告", "本科教学质量", "高等职业教育质量")) else 1
                    if depth == 0 or prio == 0:
                        nav_links.append((prio, full_u))
        nav_links.sort(key=lambda x: x[0])
        return [u for _, u in nav_links[: (6 if depth == 0 else 2)]]

    for seed_u, via in seeds:
        if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
            break
        if seed_u in visited:
            continue
        visited.add(seed_u)
        code, fu, h = _fast_html(sess, seed_u, timeout_s=5.0)
        if code != 200 or not h or h == "__RAW_PDF__" or len(h) < 350:
            continue
        sub_pages = scan_page(fu, h, depth=0, via=via)
        for sp in sub_pages:
            if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
                break
            if sp in visited:
                continue
            visited.add(sp)
            c2, fu2, h2 = _fast_html(sess, sp, timeout_s=5.0)
            if c2 == 200 and h2 and h2 != "__RAW_PDF__" and len(h2) >= 350:
                sub2 = scan_page(fu2, h2, depth=1, via=f"{via}_d1")
                for sp2 in sub2:
                    if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
                        break
                    if sp2 in visited:
                        continue
                    visited.add(sp2)
                    c3, fu3, h3 = _fast_html(sess, sp2, timeout_s=4.5)
                    if c3 == 200 and h3 and h3 != "__RAW_PDF__" and len(h3) >= 350:
                        scan_page(fu3, h3, depth=2, via=f"{via}_d2")

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "hits": list(hits_by_yr.values()),
    }


def _load_all_live_subs() -> dict[str, list[str]]:
    merged: dict[str, list[str]] = defaultdict(list)
    for p in [
        NEW_DNS_JSON,
        ROOT / "data/campaign_h/h3/h3_live_subdomains.json",
        ROOT / "data/campaign_i/i1/i1_live_subdomains.json",
    ]:
        if not p.exists():
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        for dom, hs in d.items():
            for h in hs:
                if h not in merged[dom]:
                    merged[dom].append(h)
    return merged


def stage_discover(mode: str) -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    disc_path = DISC_UG_JSONL if mode == "UG" else DISC_VOC_JSONL
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    t1_yrs: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None:
            t1_yrs[r["uni_name_cn"].strip()].add(int(r["cohort_year"]))

    pdirs, hosts = _collect_known_portals()
    live_subs = _load_all_live_subs()

    done_unis = set()
    if disc_path.exists():
        for ln in disc_path.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_unis.add(json.loads(ln)["uni_name_cn"])

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or uni in done_unis:
            continue
        tier = r.get("uni_tier", "Regional_Applied_Public")
        is_ug = is_ug_tier(tier)
        if (mode == "UG") != is_ug:
            continue
        have = t1_yrs.get(uni, set())
        if is_ug:
            want = [y for y in (2025, 2024, 2026) if y not in have]
            if not have:
                want += [y for y in (2023, 2022, 2021) if y not in have]
        else:
            want = [y for y in (2025, 2024) if y not in have]
            if not have:
                want += [y for y in (2023, 2022) if y not in have]
        if not want:
            continue

        dom = _clean_root_domain(r.get("root_domain", ""))
        seeds: list[tuple[str, str]] = []
        seen_s = set()

        def add_seed(u: str, tag: str):
            if u not in seen_s:
                seen_s.add(u)
                seeds.append((u, tag))

        # 1. Verified report parent dirs FIRST (highest precision!)
        for pd_u in pdirs.get(uni, [])[:4]:
            add_seed(pd_u, "known_pdir")
        # 2. Known live hosts
        for hu in hosts.get(uni, [])[:3]:
            add_seed(hu, "known_host")
        # 3. Live DNS quality subdomains (prioritize xxgk/jwc/bksy/fzghc/jxzlpgzx/zlb/xwgk)
        sub_prio = {"xxgk": 0, "jwc": 1, "bksy": 2, "bkjy": 3, "fzghc": 4, "jxzlpgzx": 5, "zlb": 6, "zljk": 7, "jxpj": 8, "zlpgzx": 9, "xwgk": 10, "gongkai": 11, "pgzx": 12, "zlpg": 13, "dean": 14}
        lsubs = sorted(live_subs.get(dom, []), key=lambda x: sub_prio.get(x.split(".")[0], 50))
        for lh in lsubs[:6]:
            add_seed(f"https://{lh}/", f"sub_{lh.split('.')[0]}")
        # 4. www.<dom> subdirectories
        if dom:
            for sd in (UG_SUBDIRS if is_ug else VOC_SUBDIRS):
                add_seed(f"https://www.{dom}{sd}", f"www_{sd.strip('/') or 'home'}")

        if not seeds:
            continue
        jobs.append({
            "group": mode,
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "root_domain": dom,
            "target_years": want,
            "seed_urls": seeds[:14],
        })

    print(f"[K-{mode} DISCOVER] Jobs={len(jobs)} (already_done={len(done_unis)})", flush=True)
    if not jobs:
        return 0

    t0 = time.time()
    done = 0
    total_hits = 0
    unis_hit = 0
    with disc_path.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=40) as ex:
            futs = {ex.submit(_discover_one_v2, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    res = fut.result()
                except Exception:
                    j = futs[fut]
                    res = {"group": j["group"], "uni_name_cn": j["uni_name_cn"], "uni_tier": j["uni_tier"], "province": j["province"], "hits": []}
                if res["hits"]:
                    total_hits += len(res["hits"])
                    unis_hit += 1
                fh.write(json.dumps(res, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 100 == 0 or done == len(jobs):
                    print(f"  [K-{mode} DISC {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | unis_hit={unis_hit} | report_links={total_hits}", flush=True)
    print(f"[K-{mode} DISCOVER DONE in {time.time()-t0:.1f}s] unis_hit={unis_hit} | report_links={total_hits}", flush=True)
    return 0


def stage_fetch() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    VOC_HTML_DIR.mkdir(parents=True, exist_ok=True)

    # Redirect K-1 fetcher's output dirs cleanly to K23 dirs
    import campaign_k1_provincial_hubs_and_elite as k1mod
    k1mod.UG_PDF_DIR = UG_PDF_DIR
    k1mod.VOC_PDF_DIR = VOC_PDF_DIR
    k1mod.UG_HTML_DIR = UG_HTML_DIR
    k1mod.VOC_HTML_DIR = VOC_HTML_DIR

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_t1_dest = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))

    jobs = []
    seen = set()
    for dpath in (DISC_UG_JSONL, DISC_VOC_JSONL):
        if not dpath.exists():
            continue
        for ln in dpath.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            for h in o.get("hits", []):
                key = (o["uni_name_cn"], int(h["cohort_year"]))
                if key in have_t1_dest or key in done_keys or key in seen:
                    continue
                seen.add(key)
                jobs.append({
                    "group": o["group"],
                    "uni_name_cn": o["uni_name_cn"],
                    "uni_tier": o["uni_tier"],
                    "province": o["province"],
                    "cohort_year": int(h["cohort_year"]),
                    "url": h["url"],
                    "via": h.get("via", "k23"),
                })

    print(f"[K-23 FETCH] Total discovered report links to fetch: {len(jobs)}", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    stats = Counter()
    done = 0
    with FETCHED_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            futs = {ex.submit(fetch_upgraded_one, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    j = futs[fut]
                    rec = {"group": j["group"], "uni_name_cn": j["uni_name_cn"], "cohort_year": j["cohort_year"], "status": f"exc:{type(e).__name__}", "metrics": {}}
                stats[rec["status"]] += 1
                fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 60 == 0 or done == len(jobs):
                    print(
                        f"  [K-23 FETCH {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | "
                        f"pdf_ok={stats['pdf_ok']} docx_ok={stats['docx_ok']} html_ok={stats['html_ok']} "
                        f"imggallery={stats['pdf_imggallery']} scanned={stats['pdf_scanned']} no_dest={stats['pdf_no_dest']}",
                        flush=True,
                    )
    print(f"[K-23 FETCH DONE in {time.time()-t0:.1f}s] {dict(stats.most_common(12))}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCHED_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    added = upgraded = enriched = 0
    by_grp_yr = Counter()

    for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "html_ok"):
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
        mth = f"{'undergrad' if o['group']=='UG' else 'vocational'}_campaign_k23_{o.get('raw_format') or 'pdf'}"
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
            ex_row["source_url"] = o.get("source_url", "")
            ex_row["sha256"] = o.get("sha256", "")
            ex_row["local_archive"] = o.get("local_archive", "")
            ex_row["raw_format"] = o.get("raw_format", "pdf")
            ex_row["raw_bytes"] = o.get("raw_bytes")
            ex_row["extraction_method"] = mth
            ex_row["audit_note"] = f"campaign_k23 | {o.get('via','')}"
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
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": o.get("local_archive", ""),
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes"),
                "extraction_method": mth,
                "audit_note": f"campaign_k23_new | {o.get('via','')}",
                **clean_m,
            }
            added += 1
        by_grp_yr[(o["group"], yr)] += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[K-23 MERGE DONE] added={added} | upgraded_T2={upgraded} | enriched_T1={enriched} | by_grp_yr={dict(by_grp_yr)} | Master={len(df)} | VOC_2425={len(voc_df)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["dns_new", "discover_ug", "discover_voc", "fetch", "merge"])
    args = ap.parse_args()
    if args.stage == "dns_new":
        return stage_dns_new()
    if args.stage == "discover_ug":
        return stage_discover("UG")
    if args.stage == "discover_voc":
        return stage_discover("VOC")
    if args.stage == "fetch":
        return stage_fetch()
    return stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
