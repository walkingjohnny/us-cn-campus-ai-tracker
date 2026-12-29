#!/usr/bin/env python3
"""
Campaign P (Round 3 of 3):
1. Strict Name-Verified Revival of ALL 127+ Renamed / Updated `.edu.cn` Domains mined from local
   records (e.g. 上海海洋大学 shou.edu.cn, 兰州理工大学 lut.edu.cn, 东北电力大学 neepu.edu.cn,
   北方民族大学 nmu.edu.cn, 云南中医药大学 ynucm.edu.cn, 中国刑事警察学院 cipuc.edu.cn, etc.)
   — NEVER blindly trusts a domain without verifying the live homepage `<title>`/body matches the
   exact university name (prevents independent college -> parent university cross-contamination!).
2. Full 4-Hop Deep Homepage Crawl + Built-in CMS Search + BYSJY/JYSD Career Search on ALL revived
   universities for ALL missing years in 2018-2026!
3. Vocational 2024-2025 Deep Subdirectory & 5-Page Pagination Blitz across ALL live reachable
   Vocational Colleges missing 2024 or 2025 (checking `/xxgk/`, `/zlnb/`, `/zlbg/`, `/jxzl/`,
   `/zljk/`, `/ddpg/`, `/pgzx/`, `/fzghc/`, `/xwgk/`, `/zwgk/`, `/jwc/`, `/jy/`, `/zsjy/` +
   upgraded subdomains `xxgk`, `jwc`, `jxzl`, `zljk`, `pgzx`, `gk`, `jy`, `zsjy`)!

Stages:
  --stage revive_all  Mine ALL local files for alternate .edu.cn domains & strictly verify live names
  --stage discover    Run deep 4-hop + built-in CMS search + career search on revived unis & VOC 24-25
  --stage fetch       Upgraded LegacySSL multi-format fetcher (PDF/pdfjs/ZIP/DOCX/ImgGallery/HTML)
  --stage merge       Canonical [0, 1] normalized merge into Master Panel & Vocational 2024-2025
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
from urllib.parse import urlparse

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier
from campaign_k23_2024_2026_full_blitz import _clean_root_domain, _collect_known_portals
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l1_dns_and_home_audit import _dns_ok, make_legacy_session
from campaign_l2_deep_homepage_click_crawl import _load_all_subdomains, fetch_l2_one
from campaign_m1_domain_revival_and_saas_probe import _school_matches_html, _verify_revived_one
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _discover_m2_one, _norm_metrics
from campaign_n1_cloud_career_search_blitz import _search_one_school
from campaign_o1_builtin_cms_search_blitz import _search_cms_one
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
L1_HOME_JSONL = ROOT / "data" / "campaign_l" / "l1" / "l1_homepage_audit.jsonl"

OUT_DIR = ROOT / "data" / "campaign_p" / "p1"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
REVIVED_ALT_JSON = OUT_DIR / "p1_revived_alt_edu.json"
DISC_JSONL = OUT_DIR / "p1_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "p1_fetched.jsonl"

KEY_REVIVE_SUBS = ("xxgk", "xxgkw", "gongkai", "xwgk", "gk", "xinxgk", "jwc", "bksy", "jxzl", "zljk", "pgzx", "fzghc", "jy", "jiuye", "career", "job", "zsjy", "jyxxw")


def stage_revive_all() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    reg_dom = {r["uni_name_cn"]: _clean_root_domain(r.get("root_domain", "")) for r in reg}
    home_map = {}
    if L1_HOME_JSONL.exists():
        for ln in L1_HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                o = json.loads(ln)
                home_map[o["uni_name_cn"]] = o

    # Collect alternate .edu.cn root domains from ALL local JSON & JSONL records!
    cand_doms: dict[str, set[str]] = defaultdict(set)
    # Include known verified manual fix for 中国人民公安大学 (`ppsuc.edu.cn`)
    cand_doms["中国人民公安大学"].add("ppsuc.edu.cn")

    def inspect_obj(o: dict[str, Any]):
        u = o.get("uni_name_cn") or o.get("uni")
        if not u or u not in reg_dom or u in inelig:
            return
        for fld in ("source_url", "edu_url", "url", "official_url", "page_url", "pdf_url"):
            v = str(o.get(fld) or "")
            if ".edu.cn" in v and v.startswith(("http://", "https://")):
                host = urlparse(v).netloc.lower()
                parts = host.split(".")
                if len(parts) >= 3 and parts[-2] == "edu" and parts[-1] == "cn":
                    rdom = ".".join(parts[-3:])
                    if rdom != reg_dom[u]:
                        cand_doms[u].add(rdom)

    for p in (PANEL_JSON, ROOT / "data/undergrad_quality/dxsbb_list815_index.json"):
        if p.exists():
            data = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(data, list):
                for o in data:
                    if isinstance(o, dict):
                        inspect_obj(o)

    for jp in sorted((ROOT / "data").rglob("*.jsonl")):
        sjp = str(jp)
        if any(skip in sjp for skip in ("tech_net_cn", "qcc", "provenance_backfill")):
            continue
        for ln in jp.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            if isinstance(o, dict):
                inspect_obj(o)

    # Flatten to verification pairs (uni, old_dom, cand_dom)
    pairs = []
    for u, ds in cand_doms.items():
        # Skip if old_dom was already static_rich AND only keep genuinely distinct domains
        for d in ds:
            pairs.append((u, reg_dom[u], d))

    print(f"[P-1 REVIVE] Strictly name-verifying {len(pairs)} alternate .edu.cn candidate domains across {len(cand_doms)} schools...", flush=True)
    t0 = time.time()
    verified = []
    seen_u = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=80) as ex:
        for res in ex.map(_verify_revived_one, pairs):
            if res and res["uni_name_cn"] not in seen_u:
                seen_u.add(res["uni_name_cn"])
                res["live_subs"] = []
                verified.append(res)

    # Probe KEY_REVIVE_SUBS in parallel across all verified domains!
    sub_tasks = [(i, f"{s}.{x['revived_domain']}") for i, x in enumerate(verified) for s in KEY_REVIVE_SUBS]
    with concurrent.futures.ThreadPoolExecutor(max_workers=160) as ex:
        futs = {ex.submit(_dns_ok, h): (i, h) for i, h in sub_tasks}
        for fut in concurrent.futures.as_completed(futs):
            i, h = futs[fut]
            try:
                if fut.result():
                    verified[i]["live_subs"].append(h)
            except Exception:
                pass

    REVIVED_ALT_JSON.write_text(json.dumps(verified, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[P-1 REVIVE DONE in {time.time()-t0:.1f}s] strictly_verified_alt_edu={len(verified)}", flush=True)
    for x in verified[:15]:
        print(f"  ALT_REVIVED: {x['uni_name_cn']} | {x['old_domain']} -> {x['revived_domain']} | subs={len(x['live_subs'])} ({x['title'][:40]})", flush=True)
    return 0


def _discover_p1_one(job: dict[str, Any]) -> dict[str, Any]:
    # Combines 4-hop deep homepage crawl + built-in CMS search + BYSJY/JYSD search on one school!
    hits_by_yr: dict[int, dict[str, Any]] = {}

    # 1. Deep 4-hop homepage + subdirectory crawl
    res_deep = _discover_m2_one(job)
    for h in res_deep.get("hits", []):
        hits_by_yr[int(h["cohort_year"])] = h

    want_rem = [y for y in job["target_years"] if y not in hits_by_yr]
    # 2. Built-in CMS search on revived portals if any target years still missing
    if want_rem and job.get("portal_urls"):
        cms_res = _search_cms_one({
            "group": job["group"],
            "uni_name_cn": job["uni_name_cn"],
            "uni_tier": job["uni_tier"],
            "province": job["province"],
            "allowed_domains": job["allowed_domains"],
            "target_years": want_rem,
            "portal_urls": job["portal_urls"],
        })
        for h in cms_res.get("hits", []):
            yr = int(h["cohort_year"])
            if yr not in hits_by_yr:
                hits_by_yr[yr] = h

    want_rem = [y for y in job["target_years"] if y not in hits_by_yr]
    # 3. BYSJY / JYSD career search on revived career subdomains if still missing
    if want_rem and job.get("career_urls"):
        car_res = _search_one_school({
            "group": job["group"],
            "uni_name_cn": job["uni_name_cn"],
            "uni_tier": job["uni_tier"],
            "province": job["province"],
            "target_years": want_rem,
            "career_urls": job["career_urls"],
        })
        for h in car_res.get("hits", []):
            yr = int(h["cohort_year"])
            if yr not in hits_by_yr:
                hits_by_yr[yr] = h

    return {
        "group": job["group"],
        "uni_name_cn": job["uni_name_cn"],
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "reason": job["reason"],
        "hits": list(hits_by_yr.values()),
    }


def stage_discover(limit: int = 0) -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    pdirs, khosts = _collect_known_portals()
    all_subs = _load_all_subdomains()
    rev_alt = {x["uni_name_cn"]: x for x in json.loads(REVIVED_ALT_JSON.read_text(encoding="utf-8"))} if REVIVED_ALT_JSON.exists() else {}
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
        rv = rev_alt.get(uni)

        # Target Group A: ALL strictly-verified revived alternate .edu.cn universities (full 2018-2026!)
        # Target Group B: ALL live reachable Vocational Colleges missing 2024 or 2025 (deep subdir + 5-page blitz!)
        if rv:
            want = [y for y in [2025, 2024, 2023, 2022, 2021, 2020, 2019, 2018, 2026] if y not in has_t1]
            if not want:
                continue
            rdom = rv["revived_domain"]
            seeds = [(0, rv["final_url"], "alt_edu_home")]
            portals = [rv["final_url"]]
            careers = [f"https://{rdom.split('.')[0]}.bysjy.com.cn/", f"https://{rdom.split('.')[0]}.jysd.com/"]
            for sub_h in rv.get("live_subs", []):
                su = f"https://{sub_h}/"
                seeds.append((0, su, f"alt_sub:{sub_h.split('.')[0]}"))
                if sub_h.split(".")[0] in ("xxgk", "xxgkw", "gongkai", "xwgk", "gk", "xinxgk", "jwc", "bksy", "jxzl", "zljk"):
                    portals.append(su)
                if sub_h.split(".")[0] in ("jy", "jiuye", "career", "job", "zsjy", "jyxxw"):
                    careers.append(su)
            for u in pdirs.get(uni, [])[:3]:
                seeds.append((0, u, "known_dir"))
            jobs.append((0, {
                "group": "UG" if is_ug else "VOC",
                "uni_name_cn": uni,
                "uni_tier": tier,
                "province": r.get("province", ""),
                "allowed_domains": sorted({d for d in (dom, rdom) if d}),
                "target_years": want,
                "seed_urls": seeds,
                "portal_urls": portals[:5],
                "career_urls": careers[:5],
                "reason": "alt_edu_revived",
            }))
        elif not is_ug and hm.get("status") == "static_rich":
            want = [y for y in ([2025, 2024, 2023, 2022, 2021, 2020, 2019, 2018] if not has_t1 else [2025, 2024]) if y not in has_t1]
            if not want:
                continue
            base = hm["final_url"].rstrip("/")
            seeds = [(0, hm["final_url"], "voc_home")]
            for u in pdirs.get(uni, [])[:3]:
                seeds.append((0, u, "known_dir"))
            for subp in ("/xxgk/", "/zlnb/", "/zlbg/", "/jxzl/", "/zljk/", "/ddpg/", "/pgzx/", "/fzghc/", "/xwgk/", "/zwgk/", "/jwc/", "/jy/", "/zsjy/"):
                seeds.append((1, base + subp, f"voc_path:{subp.strip('/')}"))
            for h in all_subs.get(dom, [])[:6]:
                seeds.append((1, f"https://{h}/", f"voc_sub:{h.split('.')[0]}"))
            jobs.append((1, {
                "group": "VOC",
                "uni_name_cn": uni,
                "uni_tier": tier,
                "province": r.get("province", ""),
                "allowed_domains": [dom] if dom else [],
                "target_years": want,
                "seed_urls": seeds,
                "portal_urls": [],
                "career_urls": [],
                "reason": "voc_2425_deep_subdir",
            }))

    jobs.sort(key=lambda x: x[0])
    todo = [j for _, j in jobs]
    if limit > 0:
        todo = todo[:limit]

    print(f"[P-1 DISCOVER] Running Round 3 revived-domain + VOC 24-25 deep blitz across {len(todo)} schools (36 threads)...", flush=True)
    t0 = time.time()
    unis_hit = total_hits = 0
    by_grp_yr = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = [ex.submit(_discover_p1_one, j) for j in todo]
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
                        f"  [P-1 DISCOVER {i}/{len(todo)} in {time.time()-t0:.1f}s] "
                        f"unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_grp_yr.most_common(10))}",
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
                    "via": h.get("via", "p1"),
                })
    if limit > 0:
        jobs = jobs[:limit]

    print(f"[P-1 FETCH] Fetching {len(jobs)} Round 3 links (10 threads)...", flush=True)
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
                    print(f"  [P-1 FETCH {i}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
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

        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_p1_revived_{o.get('raw_format', 'pdf')}"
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
                "audit_note": f"P1_revived: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"P1_revived: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "P1_revived_meta_no_headline_dest",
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
        f"[P-1 MERGE DONE] added_dest={added} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta_t1} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_grp_yr.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["revive_all", "discover", "fetch", "merge"], required=True)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.stage == "revive_all":
        return stage_revive_all()
    if args.stage == "discover":
        return stage_discover(limit=args.limit)
    if args.stage == "fetch":
        return stage_fetch(limit=args.limit)
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
