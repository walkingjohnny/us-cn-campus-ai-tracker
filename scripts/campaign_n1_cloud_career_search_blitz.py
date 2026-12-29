#!/usr/bin/env python3
"""
Campaign N (Round 1 of 3): Nationwide Cloud Career SaaS & Campus Career Portal Built-in Search Blitz
(`dc.bysjy.com.cn/search/provider_new` public JSON API + JYSD `/search/list?keyword=...` HTML search)
across ALL 448 verified cloud SaaS portals + ALL live `jy`/`career`/`job`/`jiuye`/`zsjy`/`jyzd`/`jyc`/`zjc`
custom `.edu.cn` subdomains across 2,638 MOE-eligible Chinese universities (full 2018-2026).

Stages:
  --stage discover   Fast 48-thread site-search across all ~1,100+ career portals (2-3 min)
  --stage fetch      Fast multi-format HTTP fetcher (PDF/pdfjs/ZIP/DOCX/ImgGallery/HTML)
  --stage pw_fetch   Playwright headless Chromium PDF/text extractor for JS-embedded detail pages
  --stage merge      Canonical [0, 1] normalized merge into Master Panel & Vocational 2024-2025
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
import sys
import time
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import quote, urljoin, urlparse

import pandas as pd
from bs4 import BeautifulSoup
from playwright.sync_api import sync_playwright

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf
from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier, save_html_snapshot
from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text, parse_appendix15_layout
from campaign_l1_dns_and_home_audit import make_legacy_session
from campaign_l2_deep_homepage_click_crawl import (
    BAD_TITLE_KWS,
    _load_all_subdomains,
    detect_report_year_v3,
    extract_pdfjs_and_zip_urls,
    fetch_l2_one,
)
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
M1_SAAS = ROOT / "data" / "campaign_m" / "m1" / "m1_verified_saas_portals.json"
M1_BONUS = ROOT / "data" / "campaign_m" / "m1" / "m1_bonus_subdomains.json"

OUT_DIR = ROOT / "data" / "campaign_n" / "n1"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
DISC_JSONL = OUT_DIR / "n1_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "n1_fetched.jsonl"
PW_FETCHED_JSONL = OUT_DIR / "n1_pw_fetched.jsonl"

CAREER_SUBS = {"jy", "jiuye", "career", "job", "zsjy", "jyzd", "jyc", "zjc", "jyxx", "jyzx", "jyz"}
CHROME_PATH = "/usr/bin/google-chrome"


def _search_one_school(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    is_ug = grp == "UG"
    want = set(job["target_years"])
    hosts = job["career_urls"]

    sess = make_legacy_session()
    hits_by_yr: dict[int, dict[str, Any]] = {}
    engines_seen = []

    for base_u in hosts:
        if want.issubset(hits_by_yr.keys()):
            break
        base = base_u.rstrip("/")
        # 1. Try BYSJY public search token + dc.bysjy.com.cn/search/provider_new!
        is_bysjy_hint = "bysjy.com.cn" in base or "jysd.com" not in base
        if is_bysjy_hint:
            try:
                r = sess.get(base + "/module/search", timeout=(4, 7), verify=False, allow_redirects=True)
                if r.status_code == 200 and "bysjy" in r.text.lower():
                    m_tok = re.search(
                        r'id=["\']token["\'][^>]*value=["\']([^"\']+)["\']|value=["\']([^"\']+)["\'][^>]*id=["\']token["\']',
                        r.text,
                    )
                    tok = (m_tok.group(1) or m_tok.group(2)) if m_tok else ""
                    if tok:
                        engines_seen.append(f"bysjy:{urlparse(r.url).netloc}")
                        fin_base = f"{urlparse(r.url).scheme}://{urlparse(r.url).netloc}"
                        for kw in ("就业质量", "质量年度报告", "质量报告"):
                            if want.issubset(hits_by_yr.keys()):
                                break
                            api_u = (
                                f"https://dc.bysjy.com.cn/search/provider_new"
                                f"?start_page=1&token={tok}&start=1&count=35&keyword={quote(kw)}&type="
                            )
                            ar = sess.get(api_u, timeout=(4, 7), verify=False)
                            if ar.status_code == 200 and "__result" in ar.text:
                                mj = re.search(r"var\s+__result\s*=\s*(\{.*\})\s*;?", ar.text, re.S)
                                if mj:
                                    try:
                                        data = json.loads(mj.group(1)).get("data") or []
                                    except Exception:
                                        data = []
                                    for item in data:
                                        if str(item.get("type", "")) not in ("6", "5", ""):
                                            continue
                                        title = str(item.get("title") or "").strip()
                                        aid = str(item.get("id") or "").strip()
                                        if not aid or not title or any(b in title for b in BAD_TITLE_KWS):
                                            continue
                                        yr = detect_report_year_v3(title, "", is_ug, on_dedicated_list=False)
                                        if yr is not None and yr in want and yr not in hits_by_yr:
                                            hits_by_yr[yr] = {
                                                "cohort_year": yr,
                                                "title": title[:120],
                                                "url": f"{fin_base}/detail/news?id={aid}",
                                                "via": "n1_bysjy_api",
                                            }
                        continue  # Already handled as bysjy!
            except Exception:
                pass

        # 2. Try JYSD public search `/search/list?keyword=...`!
        if "bysjy.com.cn" not in base:
            for kw in ("就业质量", "质量报告", "质量年度报告"):
                if want.issubset(hits_by_yr.keys()):
                    break
                try:
                    sr = sess.get(f"{base}/search/list?keyword={quote(kw)}", timeout=(4, 8), verify=False, allow_redirects=True)
                    if sr.status_code != 200 or "/news/view/aid/" not in sr.text:
                        break  # Not a JYSD portal
                    if f"jysd:{urlparse(sr.url).netloc}" not in engines_seen:
                        engines_seen.append(f"jysd:{urlparse(sr.url).netloc}")
                    soup = BeautifulSoup(sr.text, "html.parser")
                    for a in soup.find_all("a", href=True):
                        href = a.get("href") or ""
                        if "/news/view/aid/" not in href:
                            continue
                        title = f"{a.get_text(' ', strip=True)} {a.get('title') or ''}".strip()
                        if not title or any(b in title for b in BAD_TITLE_KWS):
                            continue
                        yr = detect_report_year_v3(title, href, is_ug, on_dedicated_list=False)
                        if yr is not None and yr in want and yr not in hits_by_yr:
                            hits_by_yr[yr] = {
                                "cohort_year": yr,
                                "title": title[:120],
                                "url": urljoin(sr.url, href),
                                "via": "n1_jysd_search",
                            }
                except Exception:
                    break

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "engines": engines_seen,
        "hits": list(hits_by_yr.values()),
    }


def stage_discover() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    all_subs = _load_all_subdomains()
    if M1_BONUS.exists():
        for d, hs in json.loads(M1_BONUS.read_text(encoding="utf-8")).items():
            all_subs.setdefault(d, [])
            for h in hs:
                if h not in all_subs[d]:
                    all_subs[d].append(h)

    saas_map = {}
    if M1_SAAS.exists():
        for x in json.loads(M1_SAAS.read_text(encoding="utf-8")):
            saas_map[x["uni_name_cn"]] = [p["url"] for p in x.get("portals", [])]

    t1_by_uni: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            t1_by_uni[r["uni_name_cn"]].add(int(r["cohort_year"]))

    done = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done.add(json.loads(ln)["uni_name_cn"])
                except Exception:
                    pass

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or uni in done:
            continue
        tier = r.get("uni_tier", "")
        is_ug = is_ug_tier(tier)
        has_t1 = t1_by_uni.get(uni, set())
        if is_ug or not has_t1:
            want = [y for y in [2025, 2024, 2023, 2022, 2021, 2020, 2019, 2018, 2026] if y not in has_t1]
        else:
            want = [y for y in [2025, 2024] if y not in has_t1]
        if not want:
            continue

        urls = list(saas_map.get(uni, []))
        dom = _clean_root_domain(r.get("root_domain", ""))
        for h in all_subs.get(dom, []):
            sub = h.split(".")[0].lower()
            if sub in CAREER_SUBS:
                u = f"https://{h}/"
                if u not in urls:
                    urls.append(u)
        if not urls:
            continue
        jobs.append({
            "group": "UG" if is_ug else "VOC",
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "target_years": want,
            "career_urls": urls[:6],
        })

    print(f"[N-1 DISCOVER] Searching {len(jobs)} universities via BYSJY JSON API & JYSD search (48 threads)...", flush=True)
    t0 = time.time()
    unis_hit = total_hits = eng_hit = 0
    by_grp_yr = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=48) as ex:
            futs = [ex.submit(_search_one_school, j) for j in jobs]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["engines"]:
                    eng_hit += 1
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_grp_yr[(res["group"], h["cohort_year"])] += 1
                if i % 100 == 0 or i == len(jobs):
                    fout.flush()
                    print(
                        f"  [N-1 DISCOVER {i}/{len(jobs)} in {time.time()-t0:.1f}s] "
                        f"engines={eng_hit} unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_grp_yr.most_common(10))}",
                        flush=True,
                    )
    return 0


def stage_fetch(limit: int = 0) -> int:
    import campaign_l2_deep_homepage_click_crawl as l2m
    l2m.UG_PDF_DIR = UG_PDF_DIR
    l2m.VOC_PDF_DIR = VOC_PDF_DIR
    l2m.UG_HTML_DIR = UG_HTML_DIR
    l2m.VOC_HTML_DIR = VOC_HTML_DIR
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)

    done = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done.add((o["uni_name_cn"], int(o["cohort_year"])))
                except Exception:
                    pass

    jobs = []
    seen = set(done)
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            for h in o.get("hits", []):
                key = (o["uni_name_cn"], int(h["cohort_year"]))
                if key in seen:
                    continue
                seen.add(key)
                jobs.append({
                    "group": o["group"],
                    "uni_name_cn": o["uni_name_cn"],
                    "uni_tier": o["uni_tier"],
                    "province": o["province"],
                    "cohort_year": int(h["cohort_year"]),
                    "url": h["url"],
                    "via": h.get("via", "n1"),
                })
    if limit > 0:
        jobs = jobs[:limit]

    print(f"[N-1 FETCH] Fast HTTP fetching {len(jobs)} career portal report links (12 threads)...", flush=True)
    t0 = time.time()
    counts = Counter()
    with FETCHED_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                counts[res["status"]] += 1
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if i % 50 == 0 or i == len(jobs):
                    fout.flush()
                    print(f"  [N-1 FETCH {i}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
    return 0


def stage_pw_fetch(limit: int = 120) -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    done = set()
    if PW_FETCHED_JSONL.exists():
        for ln in PW_FETCHED_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done.add((o["uni_name_cn"], int(o["cohort_year"])))
                except Exception:
                    pass

    jobs = []
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") not in ("html_no_dest", "html_http_0"):
                continue
            key = (o["uni_name_cn"], int(o["cohort_year"]))
            if key in done:
                continue
            done.add(key)
            jobs.append(o)
    if limit > 0:
        jobs = jobs[:limit]

    print(f"[N-1 PW FETCH] Rendering {len(jobs)} JS career detail pages with headless Chrome...", flush=True)
    if not jobs:
        return 0
    sess = make_legacy_session()
    counts = Counter()
    t0 = time.time()

    with sync_playwright() as p:
        browser = p.chromium.launch(
            executable_path=CHROME_PATH,
            headless=True,
            args=["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage", "--ignore-certificate-errors"],
        )
        context = browser.new_context(
            ignore_https_errors=True,
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        )
        page = context.new_page()
        page.set_default_timeout(12000)

        with PW_FETCHED_JSONL.open("a", encoding="utf-8") as fout:
            for idx, o in enumerate(jobs, 1):
                uni = o["uni_name_cn"]
                yr = int(o["cohort_year"])
                grp = o.get("group", "UG")
                is_ug = grp == "UG"
                pdf_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
                html_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
                url = o["source_url"]

                rec = {
                    "group": grp,
                    "uni_name_cn": uni,
                    "uni_tier": o.get("uni_tier", ""),
                    "province": o.get("province", ""),
                    "cohort_year": yr,
                    "source_url": url,
                    "via": "n1_pw",
                    "status": "pw_no_dest",
                    "sha256": "",
                    "local_archive": "",
                    "raw_format": "",
                    "raw_bytes": 0,
                    "text_len": 0,
                    "metrics": {},
                    "audit_snippet": "",
                }
                net_pdfs: list[str] = []
                def on_resp(resp):
                    try:
                        ru = resp.url
                        ct = (resp.headers.get("content-type") or "").lower()
                        if ".pdf" in ru.lower() or "application/pdf" in ct:
                            if ru not in net_pdfs:
                                net_pdfs.append(ru)
                    except Exception:
                        pass

                page.on("response", on_resp)
                try:
                    resp = page.goto(url, wait_until="domcontentloaded", timeout=12000)
                    if resp and resp.status == 200:
                        page.wait_for_timeout(1800)
                        html_r = page.content()
                        low = html_r.lower()
                        if any(k in low for k in ("createimage.jsp", "aliyun_waf", "geetest", "captcha")):
                            rec["status"] = "skipped_captcha_or_waf"
                        else:
                            fu = page.url
                            dom_pdfs, _ = extract_pdfjs_and_zip_urls(html_r, fu)
                            ifr_srcs = page.evaluate("() => Array.from(document.querySelectorAll('iframe')).map(f => f.src).filter(Boolean)")
                            for su in ifr_srcs:
                                if ".pdf" in su.lower() and su not in dom_pdfs:
                                    dom_pdfs.insert(0, su)
                            all_pdfs = net_pdfs + [u2 for u2 in dom_pdfs if u2 not in net_pdfs]
                            got_pdf = False
                            for pu in all_pdfs[:2]:
                                st, out_p, sha = _stream_download_pdf(sess, pu, fu, pdf_dir, uni, yr, timeout_s=60)
                                if st == "ok" and out_p is not None and out_p.exists():
                                    m, tlen, snip = parse_appendix15_layout(out_p, yr, is_ug)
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
                                    got_pdf = True
                                    break
                            if not got_pdf:
                                body_txt = page.evaluate("() => document.body ? document.body.innerText : ''") or ""
                                if len(body_txt) >= 500:
                                    m, snip = parse_text_upgraded(body_txt, yr, is_ug)
                                    if m.get("dest_rate") is not None:
                                        out_h, sha_h, nbytes = save_html_snapshot(html_r, html_dir, uni, yr, fu)
                                        rec.update({
                                            "source_url": fu,
                                            "sha256": sha_h,
                                            "local_archive": str(out_h.relative_to(ROOT)),
                                            "raw_format": "html",
                                            "raw_bytes": nbytes,
                                            "text_len": len(body_txt),
                                            "metrics": m,
                                            "audit_snippet": snip,
                                            "status": "html_ok",
                                        })
                except Exception:
                    rec["status"] = "pw_error"
                finally:
                    page.remove_listener("response", on_resp)
                counts[rec["status"]] += 1
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if idx % 20 == 0 or idx == len(jobs):
                    fout.flush()
                    print(f"  [N-1 PW {idx}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(6))}", flush=True)
        browser.close()
    return 0


def stage_merge() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added = upgraded_t2 = added_meta_t1 = 0
    by_grp_yr = Counter()

    for lf in (FETCHED_JSONL, PW_FETCHED_JSONL):
        if not lf.exists():
            continue
        for ln in lf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            st = o.get("status", "")
            if st not in ("pdf_ok", "docx_ok", "html_ok", "pdf_no_dest"):
                continue
            uni = o["uni_name_cn"]
            yr = int(o["cohort_year"])
            is_ug = o["group"] == "UG"
            m = _norm_metrics(o.get("metrics") or {})
            has_dest = m.get("dest_rate") is not None
            if st == "pdf_no_dest":
                la = o.get("local_archive", "")
                fp = ROOT / la if la else None
                if not fp or not fp.exists() or not is_genuine_report_text(fp, is_ug):
                    continue
                if sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None) < 2:
                    continue

            tag = "n1_pw" if lf == PW_FETCHED_JSONL else "n1_saas"
            method = f"{'undergrad' if is_ug else 'vocational'}_campaign_{tag}_{o.get('raw_format', 'pdf')}"
            key = (uni, yr)
            if key in by_key:
                ex = panel[by_key[key]]
                if is_t1(ex.get("extraction_method", "")):
                    if has_dest and ex.get("dest_rate") is None:
                        ex["dest_rate"] = m["dest_rate"]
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
                    "audit_note": f"{tag}: {str(o.get('audit_snippet',''))[:120]}",
                })
                for col, val in m.items():
                    if val is not None:
                        ex[col] = val
                upgraded_t2 += 1
                by_grp_yr[(o["group"], yr)] += 1
            else:
                row = {
                    "uni_name_cn": uni,
                    "uni_tier": o["uni_tier"],
                    "province": o["province"],
                    "cohort_year": yr,
                    "source_url": o["source_url"],
                    "sha256": o["sha256"],
                    "local_archive": o["local_archive"],
                    "extraction_method": method,
                    "raw_format": o.get("raw_format", "pdf"),
                    "raw_bytes": o.get("raw_bytes", 0),
                    "audit_note": f"{tag}: {str(o.get('audit_snippet',''))[:120]}" if has_dest else f"{tag}_meta_no_headline_dest",
                }
                for col, val in m.items():
                    if val is not None:
                        row[col] = val
                panel.append(row)
                by_key[key] = len(panel) - 1
                if has_dest:
                    added += 1
                else:
                    added_meta_t1 += 1
                by_grp_yr[(o["group"], yr)] += 1

            if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
                voc_keys.add(key)
                new_voc_rows.append({
                    "uni_name_cn": uni,
                    "province": o["province"],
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

    if added + upgraded_t2 + added_meta_t1 > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[N-1 MERGE DONE] added_dest={added} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta_t1} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_grp_yr.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["discover", "fetch", "pw_fetch", "merge"], required=True)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.stage == "discover":
        return stage_discover()
    if args.stage == "fetch":
        return stage_fetch(limit=args.limit)
    if args.stage == "pw_fetch":
        return stage_pw_fetch(limit=args.limit or 120)
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
