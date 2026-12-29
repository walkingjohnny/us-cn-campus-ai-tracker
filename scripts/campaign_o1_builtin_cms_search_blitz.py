#!/usr/bin/env python3
"""
Campaign O (Round 2 of 3): Nationwide Built-in Campus CMS Search Engine Blitz!

Directly queries each university's OWN public built-in site search form on:
  `www.<dom>`, `xxgk.<dom>`, `xxgkw.<dom>`, `gongkai.<dom>`, `xwgk.<dom>`, `gk.<dom>`,
  `jwc.<dom>`, `bksy.<dom>`, `dean.<dom>`, `jxzl.<dom>`, `zljk.<dom>`, `fzghc.<dom>`
supporting:
  1. VSB / 博达 Lucene Full-Site Search (`lucenenewssearchkey = base64(utf8(kw))`, `newskeycode2`)
  2. GPower / 通元 (`/cms/web/search/index.jsp`, `query = kw`)
  3. Sudyplus / 苏迪 & Generic CMS public search `<form>` (`keyword` / `key` / `q` / `searchword`)

Finds 2018-2026 official reports buried 5-8 clicks deep under news archives or paginated menus!
Strips HTML `<em>` highlight whitespace before running `detect_report_year_v3()`.
Zero CAPTCHA/WAF/login bypass: skips any form containing CAPTCHA inputs.

Stages:
  --stage discover   40-thread nationwide built-in CMS search across ALL missing UG & VOC schools
  --stage fetch      Upgraded LegacySSL multi-format fetcher (PDF/pdfjs/ZIP/DOCX/ImgGallery/HTML)
  --stage merge      Canonical [0, 1] normalized merge into Master Panel & Vocational 2024-2025
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures
import json
import pathlib
import re
import sys
import time
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
from bs4 import BeautifulSoup

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier
from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l1_dns_and_home_audit import make_legacy_session
from campaign_l2_deep_homepage_click_crawl import (
    BAD_TITLE_KWS,
    _load_all_subdomains,
    detect_report_year_v3,
    fast_get_html_legacy,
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

L1_HOME_JSONL = ROOT / "data" / "campaign_l" / "l1" / "l1_homepage_audit.jsonl"
M1_REVIVED = ROOT / "data" / "campaign_m" / "m1" / "m1_revived_edu_domains.json"
M1_BONUS = ROOT / "data" / "campaign_m" / "m1" / "m1_bonus_subdomains.json"

OUT_DIR = ROOT / "data" / "campaign_o" / "o1"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
DISC_JSONL = OUT_DIR / "o1_cms_search_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "o1_cms_search_fetched.jsonl"

PORTAL_SUBS = ("xxgk", "xxgkw", "gongkai", "xwgk", "gk", "jwc", "bksy", "dean", "jxzl", "zljk", "fzghc", "pgzx", "jxzlpgzx")


def _find_search_form(soup: BeautifulSoup, page_url: str) -> tuple[str, str, dict[str, str], str] | None:
    """Locate a public, zero-CAPTCHA search <form> on a university portal page."""
    for fm in soup.find_all("form"):
        act_raw = (fm.get("action") or "").strip()
        if not act_raw or act_raw.startswith("javascript:"):
            continue
        inps = fm.find_all("input")
        names = [(i.get("name") or "").strip() for i in inps if i.get("name")]
        low_act = act_raw.lower()
        low_names = " ".join(names).lower()
        # Skip login or CAPTCHA forms strictly!
        if any(b in low_act or b in low_names for b in ("login", "password", "passwd", "captcha", "verify", "vcode", "yzm", "createimage")):
            continue
        if not any(k in low_act or k in low_names for k in ("search", "wbtreeid", "ssjg", "lucenenews", "query", "keyword", "sousuo", "key", "newskeycode")):
            continue
        data = {i.get("name"): (i.get("value") or "") for i in inps if i.get("name")}
        meth = (fm.get("method") or "post").lower()
        act = urljoin(page_url, act_raw)
        if "lucenenewssearchkey" in data:
            return meth, act, data, "vsb_lucene"
        if "newskeycode2" in data:
            return meth, act, data, "vsb_key2"
        if "query" in data:
            return meth, act, data, "gpower_query"
        for k in data:
            if any(x in k.lower() for x in ("keyword", "searchword", "keycode", "key", "word", "q")):
                return meth, act, data, f"generic:{k}"
    return None


def _submit_search(sess, meth: str, act: str, base_data: dict[str, str], kind: str, kw: str) -> tuple[int, str, str]:
    d = dict(base_data)
    if kind == "vsb_lucene":
        d["lucenenewssearchkey"] = base64.b64encode(kw.encode("utf-8")).decode("ascii")
        if "showkeycode" in d:
            d["showkeycode"] = kw
    elif kind == "vsb_key2":
        d["newskeycode2"] = base64.b64encode(kw.encode("utf-8")).decode("ascii")
    elif kind == "gpower_query":
        d["query"] = kw
    elif kind.startswith("generic:"):
        d[kind.split(":", 1)[1]] = kw
    try:
        if meth == "get":
            r = sess.get(act, params=d, timeout=(5, 10), verify=False, allow_redirects=True)
        else:
            r = sess.post(act, data=d, timeout=(5, 10), verify=False, allow_redirects=True)
        if r.status_code != 200 or len(r.content) < 300:
            return r.status_code, r.url, ""
        h = ""
        for enc in ("utf-8", "gb18030", "gbk"):
            try:
                h = r.content.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        if not h:
            h = r.content.decode("utf-8", "ignore")
        low = h.lower()
        if "createimage.jsp" in low or "aliyun_waf" in low:
            return 499, r.url, ""
        return 200, r.url, h
    except Exception:
        return 0, act, ""


def _search_cms_one(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    is_ug = grp == "UG"
    want = set(job["target_years"])
    portals = job["portal_urls"]
    allowed_doms = set(job["allowed_domains"])

    sess = make_legacy_session()
    hits_by_yr: dict[int, dict[str, Any]] = {}
    forms_used = []
    t0 = time.time()

    kws = ("本科教学质量报告", "就业质量报告", "质量报告") if is_ug else ("高等职业教育质量年度报告", "质量年度报告", "就业质量")

    for pu in portals:
        if want.issubset(hits_by_yr.keys()) or (time.time() - t0) > 35.0:
            break
        code, fu, h = fast_get_html_legacy(sess, pu, timeout=(5, 9))
        if code != 200 or not h or h == "__RAW_PDF__":
            continue
        soup = BeautifulSoup(h, "html.parser")
        found_fm = _find_search_form(soup, fu)
        if not found_fm:
            continue
        meth, act, base_data, kind = found_fm
        forms_used.append(f"{kind}:{urlparse(fu).netloc}")

        for kw in kws:
            if want.issubset(hits_by_yr.keys()) or (time.time() - t0) > 35.0:
                break
            sc, sfu, sh = _submit_search(sess, meth, act, base_data, kind, kw)
            if sc != 200 or not sh:
                continue
            ssoup = BeautifulSoup(sh, "html.parser")
            for a in ssoup.find_all("a", href=True):
                href = (a.get("href") or "").strip()
                if not href or href.startswith(("#", "javascript:", "mailto:")):
                    continue
                # Strip spaces introduced by <em> highlighting inside search results!
                raw_txt = re.sub(r"\s+", "", f"{a.get_text('', strip=True)}{a.get('title') or ''}")
                if not raw_txt or any(b in raw_txt for b in BAD_TITLE_KWS):
                    continue
                full_u = urljoin(sfu, href)
                netloc = urlparse(full_u).netloc.lower()
                if allowed_doms and not any(d in netloc for d in allowed_doms):
                    continue
                yr = detect_report_year_v3(raw_txt, full_u, is_ug, on_dedicated_list=False)
                if yr is not None and yr in want and yr not in hits_by_yr:
                    hits_by_yr[yr] = {
                        "cohort_year": yr,
                        "title": raw_txt[:120],
                        "url": full_u,
                        "via": f"o1_{kind}:{kw}",
                    }

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "forms_used": forms_used,
        "hits": list(hits_by_yr.values()),
    }


def stage_discover(limit: int = 0) -> int:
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

    home_map = {}
    if L1_HOME_JSONL.exists():
        for ln in L1_HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                o = json.loads(ln)
                home_map[o["uni_name_cn"]] = o
    revived_map = {x["uni_name_cn"]: x for x in json.loads(M1_REVIVED.read_text(encoding="utf-8"))} if M1_REVIVED.exists() else {}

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

        dom = _clean_root_domain(r.get("root_domain", ""))
        hm = home_map.get(uni, {})
        rev = revived_map.get(uni)

        portals: list[str] = []
        allowed = {d for d in (dom, rev["revived_domain"] if rev else "") if d}
        # Prioritize disclosure/academic subdomains (their site search is laser-scoped to quality reports!)
        for h in all_subs.get(dom, []):
            sub = h.split(".")[0].lower()
            if sub in PORTAL_SUBS:
                u = f"https://{h}/"
                if u not in portals:
                    portals.append(u)
        if rev and rev.get("final_url"):
            portals.insert(0, rev["final_url"])
        elif hm.get("status") == "static_rich" and hm.get("final_url"):
            portals.append(hm["final_url"])

        if not portals:
            continue
        jobs.append({
            "group": "UG" if is_ug else "VOC",
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "allowed_domains": sorted(allowed),
            "target_years": want,
            "portal_urls": portals[:5],
        })

    if limit > 0:
        jobs = jobs[:limit]

    print(f"[O-1 CMS SEARCH] Querying built-in VSB/GPower/CMS site-search across {len(jobs)} schools (40 threads)...", flush=True)
    t0 = time.time()
    forms_found = unis_hit = total_hits = 0
    by_grp_yr = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=40) as ex:
            futs = [ex.submit(_search_cms_one, j) for j in jobs]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["forms_used"]:
                    forms_found += 1
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_grp_yr[(res["group"], h["cohort_year"])] += 1
                if i % 100 == 0 or i == len(jobs):
                    fout.flush()
                    print(
                        f"  [O-1 CMS SEARCH {i}/{len(jobs)} in {time.time()-t0:.1f}s] "
                        f"forms={forms_found} unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_grp_yr.most_common(10))}",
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
                    "via": h.get("via", "o1"),
                })
    if limit > 0:
        jobs = jobs[:limit]

    print(f"[O-1 FETCH] Fetching {len(jobs)} CMS-search discovered links (10 threads)...", flush=True)
    t0 = time.time()
    counts = Counter()
    with FETCHED_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                counts[res["status"]] += 1
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if i % 50 == 0 or i == len(jobs):
                    fout.flush()
                    print(f"  [O-1 FETCH {i}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
    return 0


def stage_merge() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added = upgraded_t2 = added_meta_t1 = 0
    by_grp_yr = Counter()

    if not FETCHED_JSONL.exists():
        return 0
    for ln in FETCHED_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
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

        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_o1_cms_{o.get('raw_format', 'pdf')}"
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
                "audit_note": f"O1_cms: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"O1_cms: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "O1_cms_meta_no_headline_dest",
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
        f"[O-1 MERGE DONE] added_dest={added} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta_t1} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_grp_yr.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["discover", "fetch", "merge"], required=True)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.stage == "discover":
        return stage_discover(limit=args.limit)
    if args.stage == "fetch":
        return stage_fetch(limit=args.limit)
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
