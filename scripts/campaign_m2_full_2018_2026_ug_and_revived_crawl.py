#!/usr/bin/env python3
"""
Campaign M-2:
1. Full 2018-2026 Longitudinal Undergrad Backfill across ALL reachable undergrad universities
   (previously Campaign L only collected 2024-2026 for non-Elite UG schools — leaving 3,253+
   2018-2023 cells right on the SAME verified quality/employment list pages!).
2. Newly Revived `.edu.cn` Colleges (from M-1 strictly name-verified domain upgrades) — full
   4-hop homepage crawl for 2018-2026!
3. Newly Discovered Verified Cloud Career SaaS Portals (`bysjy.com.cn`, `jysd.com`, `91job.org.cn`,
   `ahbys.com`) & 12 Bonus Subdomains (`gk`, `jxzl`, `zlgc`, `zlb`, etc.) across BOTH UG & VOC!
4. Built-in canonical `[0, 1]` rate normalization at merge time (zero rate-scale invariant drift!).

Stages:
  --stage discover   4-hop deep crawl with pagination across ALL M-2 targets (full 2018-2026)
  --stage fetch      Upgraded LegacySSL multi-format fetcher (PDF/pdfjs/ZIP/DOCX/ImgGallery/HTML)
  --stage merge      Canonical [0, 1] normalized merge into Master Panel & Vocational 2024-2025
"""
from __future__ import annotations

import argparse
import concurrent.futures
import heapq
import json
import pathlib
import sys
import time
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import urlparse

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier
from campaign_k23_2024_2026_full_blitz import _clean_root_domain, _collect_known_portals
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l1_dns_and_home_audit import make_legacy_session
from campaign_l2_deep_homepage_click_crawl import (
    BAD_TITLE_KWS,
    DEDICATED_LIST_TITLE_KWS,
    DEDICATED_LIST_URL_KWS,
    SUBDOMAIN_PRIORITY,
    TIER0_NAV,
    TIER1_NAV,
    TIER2_NAV,
    _extract_clickable_links,
    _load_all_subdomains,
    detect_report_year_v3,
    fast_get_html_legacy,
    fetch_l2_one,
)
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

L1_HOME_JSONL = ROOT / "data" / "campaign_l" / "l1" / "l1_homepage_audit.jsonl"
M1_REVIVED = ROOT / "data" / "campaign_m" / "m1" / "m1_revived_edu_domains.json"
M1_SAAS = ROOT / "data" / "campaign_m" / "m1" / "m1_verified_saas_portals.json"
M1_BONUS_DNS = ROOT / "data" / "campaign_m" / "m1" / "m1_bonus_subdomains.json"

OUT_DIR = ROOT / "data" / "campaign_m" / "m2"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
DISC_JSONL = OUT_DIR / "m2_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "m2_fetched.jsonl"

ALL_RATE_COLS = set(RATE_COLS) | {
    "dest_rate", "further_study_rate", "ba_further_study_rate", "direct_emp_rate",
    "flexible_emp_rate", "soe_emp_rate", "public_sector_rate", "home_prov_emp_rate",
    "it_tech_ind_rate", "major_match_rate", "employer_satisfaction", "grad_rate",
    "pg_grad_share", "abroad_rate", "degree_rate", "domestic_grad_rate",
}


def _norm_metrics(m: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in (m or {}).items():
        if v is None:
            continue
        if k in ALL_RATE_COLS and isinstance(v, (int, float)):
            fv = float(v)
            if 1.0 < fv <= 100.0:
                fv = round(fv / 100.0, 4)
            if 0.0 <= fv <= 1.0:
                out[k] = round(fv, 4)
        else:
            out[k] = v
    return out


def _discover_m2_one(job: dict[str, Any]) -> dict[str, Any]:
    grp = job["group"]
    is_ug = grp == "UG"
    uni = job["uni_name_cn"]
    want = set(job["target_years"])
    allowed_doms = set(job["allowed_domains"])
    seeds = job["seed_urls"]

    t_start = time.time()
    DEADLINE = 42.0
    MAX_PAGES = 32

    sess = make_legacy_session()
    hits_by_yr: dict[int, dict[str, Any]] = {}
    visited: set[str] = set()
    heap: list[tuple[int, int, int, str, str]] = []
    seq = 0
    queued: set[str] = set()

    for prio, u, via in seeds:
        if u not in queued:
            queued.add(u)
            heapq.heappush(heap, (prio, 0, seq, u, via))
            seq += 1

    pages_crawled = 0
    while heap and pages_crawled < MAX_PAGES and (time.time() - t_start) < DEADLINE:
        if want.issubset(hits_by_yr.keys()):
            break
        prio, depth, _, url, via = heapq.heappop(heap)
        if url in visited:
            continue
        visited.add(url)
        pages_crawled += 1

        code, fu, h = fast_get_html_legacy(sess, url)
        visited.add(fu)
        if code != 200 or not h:
            continue
        if h == "__RAW_PDF__":
            yr = detect_report_year_v3(url, fu, is_ug, on_dedicated_list=True)
            if yr is not None and yr in want and yr not in hits_by_yr:
                hits_by_yr[yr] = {"cohort_year": yr, "title": urlparse(fu).path.rsplit("/", 1)[-1][:100], "url": fu, "via": via}
            continue

        page_title, links = _extract_clickable_links(fu, h)
        u_low = fu.lower()
        on_dedicated = any(k in u_low for k in DEDICATED_LIST_URL_KWS) or any(k in page_title for k in DEDICATED_LIST_TITLE_KWS)

        for full_u, txt in links:
            if full_u in visited:
                continue
            yr = detect_report_year_v3(txt, full_u, is_ug, on_dedicated_list=on_dedicated)
            if yr is not None and yr in want and yr not in hits_by_yr:
                hits_by_yr[yr] = {
                    "cohort_year": yr,
                    "title": txt[:120],
                    "url": full_u,
                    "via": f"{via}|d{depth}",
                }
                continue

            if depth >= 3 or full_u in queued:
                continue
            if any(b in txt for b in BAD_TITLE_KWS):
                continue

            netloc = urlparse(full_u).netloc.lower()
            if not any(d in netloc for d in allowed_doms):
                if not any(h_ok in netloc for h_ok in ("bysjy.com.cn", "jiuyeqiao.cn", "ahbys.com", "91job.org.cn", "jysd.com")):
                    continue

            t_plus_u = f"{txt} {urlparse(full_u).path.lower()}"
            child_prio = None
            if any(k in t_plus_u for k in TIER0_NAV):
                child_prio = 0
            elif any(k in t_plus_u for k in TIER1_NAV):
                child_prio = 1
            elif depth <= 1 and any(k in txt for k in TIER2_NAV):
                child_prio = 2
            elif on_dedicated and txt.strip() in ("下一页", "下页", "2", "3", "4"):
                child_prio = 0  # High priority pagination on dedicated quality list page!

            if child_prio is not None:
                queued.add(full_u)
                heapq.heappush(heap, (child_prio, depth + 1, seq, full_u, f"{via}->{txt[:16]}"))
                seq += 1

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "reason": job["reason"],
        "pages_crawled": pages_crawled,
        "elapsed_s": round(time.time() - t_start, 1),
        "hits": list(hits_by_yr.values()),
    }


def stage_discover(limit: int = 0) -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    pdirs, khosts = _collect_known_portals()
    all_subs = _load_all_subdomains()

    bonus_subs = json.loads(M1_BONUS_DNS.read_text(encoding="utf-8")) if M1_BONUS_DNS.exists() else {}
    revived_map = {x["uni_name_cn"]: x for x in json.loads(M1_REVIVED.read_text(encoding="utf-8"))} if M1_REVIVED.exists() else {}
    saas_map = {x["uni_name_cn"]: x["portals"] for x in json.loads(M1_SAAS.read_text(encoding="utf-8"))} if M1_SAAS.exists() else {}

    home_map = {}
    if L1_HOME_JSONL.exists():
        for ln in L1_HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                o = json.loads(ln)
                home_map[o["uni_name_cn"]] = o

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
        dom = _clean_root_domain(r.get("root_domain", ""))
        hm = home_map.get(uni, {})
        rev = revived_map.get(uni)
        saas = saas_map.get(uni, [])
        b_hosts = bonus_subs.get(dom, [])

        is_rich = hm.get("status") == "static_rich"
        has_known = bool(pdirs.get(uni))

        # Target selection:
        # 1. Revived .edu.cn schools (UG or VOC) -> ALL missing 2018-2026!
        # 2. ANY school with verified Cloud Career SaaS portal -> ALL missing 2018-2026 (UG) or 2024-2025/missing (VOC)!
        # 3. ALL reachable UG schools (static_rich OR known_dir OR bonus_subs) missing ANY year in 2018-2026!
        # 4. VOC schools with bonus_subs (`gk.`/`jxzl.`/`zlgc.`/`zlb.`) missing 2024/2025!
        reason = []
        if rev:
            reason.append("revived_edu")
        if saas:
            reason.append("cloud_saas")
        if b_hosts:
            reason.append("bonus_sub")
        if is_ug and (is_rich or has_known):
            reason.append("ug_full_2018_2026")
        if not reason:
            continue

        if is_ug or rev or not has_t1:
            want = [y for y in [2025, 2024, 2023, 2022, 2021, 2020, 2019, 2018, 2026] if y not in has_t1]
        else:
            want = [y for y in [2025, 2024] if y not in has_t1]
        if not want:
            continue

        allowed_doms = {d for d in (dom, rev["revived_domain"] if rev else "") if d}
        seeds: list[tuple[int, str, str]] = []

        # Priority 0: Revived .edu.cn homepage + Verified Cloud SaaS portals + Known Report Dirs + Bonus Subdomains
        if rev:
            rdom = rev["revived_domain"]
            seeds.append((0, rev["final_url"], "revived_home"))
            for sub in ("xxgk", "jwc", "jy", "zlnb", "zlbg"):
                seeds.append((1, f"https://{sub}.{rdom}/", f"rev_sub:{sub}"))
        for sp in saas:
            seeds.append((0, sp["url"], f"saas:{sp['platform']}"))
            # Direct common career news/report paths on bysjy/jysd/91job!
            base_s = sp["url"].rstrip("/")
            if sp["platform"] == "bysjy":
                seeds.append((0, base_s + "/module/news?type_id=13001", "saas_bysjy_news"))
            elif sp["platform"] == "jysd":
                seeds.append((0, base_s + "/news/index/tag/tzgg", "saas_jysd_tzgg"))
        for u in pdirs.get(uni, [])[:5]:
            seeds.append((0, u, "known_dir"))
        for bh in b_hosts[:6]:
            seeds.append((0, f"https://{bh}/", f"bonus:{bh.split('.')[0]}"))
        if is_rich and hm.get("final_url"):
            seeds.append((1, hm["final_url"], "home"))
        for h in all_subs.get(dom, [])[:6]:
            seeds.append((1, f"https://{h}/", f"sub:{h.split('.')[0]}"))
        for u in khosts.get(uni, [])[:2]:
            seeds.append((2, u, "known_host"))

        sort_rank = 0 if rev else (1 if saas else (2 if is_ug else 3))
        jobs.append((sort_rank, {
            "group": "UG" if is_ug else "VOC",
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "allowed_domains": sorted(allowed_doms),
            "target_years": want,
            "seed_urls": seeds,
            "reason": "+".join(reason),
        }))

    jobs.sort(key=lambda x: x[0])
    todo = [j for _, j in jobs]
    if limit > 0:
        todo = todo[:limit]

    print(f"[M-2 DISCOVER] Starting full 2018-2026 & revived/SaaS crawl across {len(todo)} schools (36 threads)...", flush=True)
    t0 = time.time()
    unis_hit = total_hits = 0
    by_grp_yr = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = [ex.submit(_discover_m2_one, j) for j in todo]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_grp_yr[(res["group"], h["cohort_year"])] += 1
                if i % 100 == 0 or i == len(todo):
                    fout.flush()
                    print(
                        f"  [M-2 DISCOVER {i}/{len(todo)} in {time.time()-t0:.1f}s] "
                        f"unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_grp_yr.most_common(10))}",
                        flush=True,
                    )
    return 0


def stage_fetch(limit: int = 0) -> int:
    # Redirect L-2 output dirs cleanly to Campaign M-2 dirs!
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
                    "via": h.get("via", "m2"),
                })
    if limit > 0:
        jobs = jobs[:limit]

    print(f"[M-2 FETCH] Fetching {len(jobs)} newly discovered 2018-2026 official report links (10 threads)...", flush=True)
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
                    print(f"  [M-2 FETCH {i}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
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
        print("[M-2 MERGE] No fetched file yet.")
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
            rich_meta = sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None)
            if rich_meta < 2:
                continue

        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_m2_{o.get('raw_format', 'pdf')}"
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
                "audit_note": f"M2_full: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"M2_full: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "M2_official_report_meta_no_headline_dest",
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

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(panel)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)

    print(
        f"[M-2 MERGE DONE] added_dest={added} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta_t1} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_grp_yr.most_common(14))} | Master={len(panel)}",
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
