#!/usr/bin/env python3
"""
Campaign L-3: Real Headless Chromium (Playwright) Homepage-Click & JS-Rendered Portal Harvester.

Targets ONLY compliant, non-WAF, non-CAPTCHA public JS/Vue/React university sites:
1. All `js_shell_or_sparse` university homepages from L-1 (HTTP 200 with <15 static links) missing
   2024/2025/Zero-T1 — renders the real DOM in headless Chrome, extracts menus & clicks into
   信息公开 / 教务处 / 质量报告 / 就业质量 up to 3 hops deep!
2. JS-rendered report detail pages (e.g. `bysjy.com.cn` with `pdfSrc` iframe, `jiuyeqiao.cn`
   Vue routes, `ahbys.com`, `xwgk.sus.edu.cn`, and `html_no_dest` pages from K-23/L-2) — renders
   in Chrome, captures real PDF/DOCX URLs (including network responses!) or full rendered text!

Strict compliance: immediately aborts and skips any page containing CAPTCHA (`createimage.jsp`),
login form, or WAF (`aliyun_waf` / HTTP 412 / 403 / 202). Zero bypass.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import re
import sys
import time
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
from playwright.sync_api import sync_playwright

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf
from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier, safe_name, save_html_snapshot
from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import parse_appendix15_layout
from campaign_l1_dns_and_home_audit import make_legacy_session
from campaign_l2_deep_homepage_click_crawl import (
    BAD_TITLE_KWS,
    DEDICATED_LIST_TITLE_KWS,
    DEDICATED_LIST_URL_KWS,
    ELITE_TIERS,
    TIER0_NAV,
    TIER1_NAV,
    detect_report_year_v3,
    extract_pdfjs_and_zip_urls,
)
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

L1_HOME_JSONL = ROOT / "data" / "campaign_l" / "l1" / "l1_homepage_audit.jsonl"
K23_FETCHED = ROOT / "data" / "campaign_k" / "k23" / "k23_fetched.jsonl"
L2_DISC = ROOT / "data" / "campaign_l" / "l2" / "l2_discovered.jsonl"
L2_FETCHED = ROOT / "data" / "campaign_l" / "l2" / "l2_fetched.jsonl"

OUT_DIR = ROOT / "data" / "campaign_l" / "l3"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
L3_DISC_JSONL = OUT_DIR / "l3_js_discovered.jsonl"
L3_DETAIL_JSONL = OUT_DIR / "l3_js_detail_fetched.jsonl"

CHROME_PATH = "/usr/bin/google-chrome"


def _is_blocked_content(html_str: str) -> bool:
    low = html_str.lower()
    if any(k in low for k in ("createimage.jsp", "aliyun_waf", "geetest", "cf-challenge", "captcha")):
        return True
    if "请输入密码" in html_str and "统一身份认证" in html_str:
        return True
    return False


def stage_js_homepages(limit: int = 0) -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_by_uni: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            t1_by_uni[r["uni_name_cn"]].add(int(r["cohort_year"]))

    done = set()
    if L3_DISC_JSONL.exists():
        for ln in L3_DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done.add(json.loads(ln)["uni_name_cn"])
                except Exception:
                    pass

    # Collect all `js_shell_or_sparse` homepages from L-1 + any `js_shells` seen by L-2
    targets: dict[str, str] = {}
    if L1_HOME_JSONL.exists():
        for ln in L1_HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") == "js_shell_or_sparse" and o.get("final_url"):
                targets[o["uni_name_cn"]] = o["final_url"]
    if L2_DISC.exists():
        for ln in L2_DISC.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("js_shells") and o["uni_name_cn"] not in targets:
                targets[o["uni_name_cn"]] = o["js_shells"][0]

    jobs = []
    for uni, url in targets.items():
        if uni in inelig or uni in done or uni not in reg:
            continue
        r = reg[uni]
        tier = r.get("uni_tier", "")
        is_ug = is_ug_tier(tier)
        has_t1 = t1_by_uni.get(uni, set())
        if not has_t1 or tier in ELITE_TIERS:
            want = [y for y in [2025, 2024, 2026, 2023, 2022, 2021, 2020, 2019, 2018] if y not in has_t1]
        elif is_ug:
            want = [y for y in [2025, 2024, 2026] if y not in has_t1]
        else:
            want = [y for y in [2025, 2024] if y not in has_t1]
        if not want:
            continue
        jobs.append({
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "group": "UG" if is_ug else "VOC",
            "root_domain": _clean_root_domain(r.get("root_domain", "")),
            "start_url": url,
            "target_years": want,
        })
    if limit > 0:
        jobs = jobs[:limit]

    print(f"[L-3 PLAYWRIGHT HOMES] Rendering {len(jobs)} JS/SPA university homepages with headless Chrome...", flush=True)
    if not jobs:
        return 0

    t0 = time.time()
    unis_hit = 0
    total_hits = 0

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
        # Block heavy media/fonts to speed up rendering
        context.route("**/*.{png,jpg,jpeg,gif,webp,mp4,mp3,woff,woff2,ttf,svg}", lambda route: route.abort())
        page = context.new_page()
        page.set_default_timeout(12000)

        with L3_DISC_JSONL.open("a", encoding="utf-8") as fout:
            for idx, job in enumerate(jobs, 1):
                uni = job["uni_name_cn"]
                is_ug = job["group"] == "UG"
                want = set(job["target_years"])
                root_dom = job["root_domain"]
                hits_by_yr: dict[int, dict[str, Any]] = {}
                visited: set[str] = set()
                queue: list[tuple[int, int, str, str]] = [(0, 0, job["start_url"], "pw_home")]
                pages_done = 0
                t_u = time.time()

                while queue and pages_done < 8 and (time.time() - t_u) < 35.0:
                    if want.issubset(hits_by_yr.keys()):
                        break
                    queue.sort(key=lambda x: (x[0], x[1]))
                    prio, depth, cur_u, via = queue.pop(0)
                    if cur_u in visited:
                        continue
                    visited.add(cur_u)
                    pages_done += 1
                    try:
                        resp = page.goto(cur_u, wait_until="domcontentloaded", timeout=12000)
                        if not resp or resp.status in (202, 403, 404, 412, 429, 521):
                            continue
                        page.wait_for_timeout(1200)
                        content = page.content()
                        if _is_blocked_content(content):
                            break
                        fu = page.url
                        visited.add(fu)
                        title = page.title() or ""
                        on_ded = any(k in fu.lower() for k in DEDICATED_LIST_URL_KWS) or any(k in title for k in DEDICATED_LIST_TITLE_KWS)

                        # Extract all rendered links via JS inside Chromium!
                        anchors = page.evaluate("""() => {
                            const out = [];
                            for (const a of document.querySelectorAll('a[href]')) {
                                const h = a.href || a.getAttribute('href') || '';
                                const t = (a.innerText || a.textContent || '') + ' ' + (a.getAttribute('title') || '');
                                if (h) out.push([h, t.trim().slice(0, 140)]);
                            }
                            for (const ifr of document.querySelectorAll('iframe[src]')) {
                                if (ifr.src && ifr.src !== 'about:blank') out.push([ifr.src, 'iframe ' + (ifr.title || '')]);
                            }
                            return out;
                        }""")
                        for full_u, txt in anchors:
                            if not full_u.startswith(("http://", "https://")) or full_u in visited:
                                continue
                            yr = detect_report_year_v3(txt, full_u, is_ug, on_dedicated_list=on_ded)
                            if yr is not None and yr in want and yr not in hits_by_yr:
                                hits_by_yr[yr] = {"cohort_year": yr, "title": txt[:120], "url": full_u, "via": f"{via}|d{depth}"}
                                continue
                            if depth >= 2 or any(b in txt for b in BAD_TITLE_KWS):
                                continue
                            netloc = urlparse(full_u).netloc.lower()
                            if root_dom and root_dom not in netloc:
                                continue
                            tu = f"{txt} {urlparse(full_u).path.lower()}"
                            cp = 0 if any(k in tu for k in TIER0_NAV) else (1 if any(k in tu for k in TIER1_NAV) else None)
                            if cp is not None:
                                queue.append((cp, depth + 1, full_u, f"{via}->{txt[:14]}"))
                    except Exception:
                        continue

                rec = {
                    "group": job["group"],
                    "uni_name_cn": uni,
                    "uni_tier": job["uni_tier"],
                    "province": job["province"],
                    "pages_done": pages_done,
                    "hits": list(hits_by_yr.values()),
                }
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if rec["hits"]:
                    unis_hit += 1
                    total_hits += len(rec["hits"])
                if idx % 20 == 0 or idx == len(jobs):
                    fout.flush()
                    print(f"  [L-3 HOMES {idx}/{len(jobs)} in {time.time()-t0:.1f}s] unis_hit={unis_hit} total_hits={total_hits}", flush=True)

        browser.close()
    return 0


def stage_js_details(limit: int = 0) -> int:
    """Render JS-embedded report detail pages (bysjy.com.cn, jiuyeqiao.cn, ahbys.com, pdfSrc iframes, html_no_dest)."""
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest_keys = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    done = set()
    if L3_DETAIL_JSONL.exists():
        for ln in L3_DETAIL_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done.add((o["uni_name_cn"], int(o["cohort_year"])))
                except Exception:
                    pass

    cands = []
    seen = set(done)
    m2_fetched = ROOT / "data" / "campaign_m" / "m2" / "m2_fetched.jsonl"
    for src_log in (m2_fetched, L2_FETCHED, K23_FETCHED):
        if not src_log.exists():
            continue
        for ln in src_log.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            st = o.get("status", "")
            u = o.get("source_url", "")
            if st not in ("html_no_dest", "html_http_0") or not u.startswith(("http://", "https://")):
                continue
            if "jump_warning.html" in u:
                continue
            key = (o["uni_name_cn"], int(o["cohort_year"]))
            if key in t1_dest_keys or key in seen:
                continue
            # Prioritize JS career platforms & 2024-2026 articles!
            is_js_plat = any(h in u.lower() for h in ("bysjy.com.cn", "jiuyeqiao.cn", "ahbys.com", "91job", "jysd.com", "/#/", "xwgk.sus.edu.cn", "news/view/aid", "detail/news"))
            if is_js_plat:
                seen.add(key)
                cands.append((0, o))

    cands.sort(key=lambda x: x[0])
    jobs = [o for _, o in cands]
    if limit > 0:
        jobs = jobs[:limit]

    print(f"[L-3 JS DETAILS] Rendering {len(jobs)} JS/html_no_dest 2024-2026 report pages with headless Chrome...", flush=True)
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

        with L3_DETAIL_JSONL.open("a", encoding="utf-8") as fout:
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
                        html_rendered = page.content()
                        if _is_blocked_content(html_rendered):
                            rec["status"] = "skipped_captcha_or_waf"
                        else:
                            fu = page.url
                            dom_pdfs, _ = extract_pdfjs_and_zip_urls(html_rendered, fu)
                            # Also inspect rendered iframe srcs
                            ifr_srcs = page.evaluate("() => Array.from(document.querySelectorAll('iframe')).map(f => f.src).filter(Boolean)")
                            for s_u in ifr_srcs:
                                if ".pdf" in s_u.lower() and s_u not in dom_pdfs:
                                    dom_pdfs.insert(0, s_u)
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
                                        out_h, sha_h, nbytes = save_html_snapshot(html_rendered, html_dir, uni, yr, fu)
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
                    print(f"  [L-3 DETAILS {idx}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(6))}", flush=True)

        browser.close()
    return 0


def stage_merge() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added = upgraded_t2 = 0

    for lf in (L3_DETAIL_JSONL, OUT_DIR / "l3_home_fetched.jsonl"):
        if not lf.exists():
            continue
        for ln in lf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") not in ("pdf_ok", "docx_ok", "html_ok"):
                continue
            from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
            m = _norm_metrics(o.get("metrics") or {})
            if m.get("dest_rate") is None:
                continue
            uni = o["uni_name_cn"]
            yr = int(o["cohort_year"])
            is_ug = o["group"] == "UG"
            method = f"{'undergrad' if is_ug else 'vocational'}_campaign_l3_pw_{o.get('raw_format', 'pdf')}"
            key = (uni, yr)
            if key in by_key:
                ex = panel[by_key[key]]
                if is_t1(ex.get("extraction_method", "")):
                    if ex.get("dest_rate") is None:
                        ex["dest_rate"] = m["dest_rate"]
                    continue
                ex.update({
                    "extraction_method": method,
                    "source_url": o["source_url"],
                    "sha256": o["sha256"],
                    "local_archive": o["local_archive"],
                    "raw_format": o.get("raw_format", "pdf"),
                    "raw_bytes": o.get("raw_bytes", 0),
                    "audit_note": f"L3_pw: {str(o.get('audit_snippet',''))[:120]}",
                })
                for col, val in m.items():
                    if val is not None:
                        ex[col] = val
                upgraded_t2 += 1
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
                    "audit_note": f"L3_pw: {str(o.get('audit_snippet',''))[:120]}",
                }
                for col, val in m.items():
                    if val is not None:
                        row[col] = val
                panel.append(row)
                by_key[key] = len(panel) - 1
                added += 1
            if not is_ug and yr in (2024, 2025) and key not in voc_keys:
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

    if added + upgraded_t2 > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(f"[L-3 MERGE DONE] added={added} | upgraded_T2={upgraded_t2} | new_voc_2425={len(new_voc_rows)} | Master={len(panel)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["homes", "details", "merge"], required=True)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.stage == "homes":
        return stage_js_homepages(limit=args.limit)
    if args.stage == "details":
        return stage_js_details(limit=args.limit)
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
