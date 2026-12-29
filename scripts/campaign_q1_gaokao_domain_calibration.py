#!/usr/bin/env python3
"""
Campaign Q — Channel 1: Complete Domain Calibration of ALL 970 Remaining Unreachable Schools
via `static-data.gaokao.cn/www/2.0/school/{id}/info.json` Official `school_site` / `site` URLs!

1. Downloads `static-data.gaokao.cn/www/2.0/school/name.json` (all 3,000+ Chinese schools).
2. Fetches `info.json` for ALL 970 still-unreachable MOE-eligible schools (64 threads, ~15s).
3. Strictly name-verifies EVERY newly discovered official domain (`_verify_revived_one`) + probes
   18 quality/disclosure/career subdomains in parallel!
4. Runs our full 3-in-1 Engine (4-hop deep homepage crawl + built-in CMS search + BYSJY/JYSD
   career search) across ALL missing 2018-2026 years on EVERY newly revived school!
5. Multi-format fetch (PDF / pdfjs / ZIP / DOCX / legacy `.doc` via `antiword` / ImgGallery / HTML)
   + canonical `[0, 1]` merge into Master Panel & Vocational 2024-2025.
"""
from __future__ import annotations

import argparse
import concurrent.futures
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
from campaign_l1_dns_and_home_audit import _dns_ok, make_legacy_session
from campaign_l2_deep_homepage_click_crawl import fetch_l2_one
from campaign_m1_domain_revival_and_saas_probe import _verify_revived_one
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_p1_renamed_domains_and_voc_deep import KEY_REVIVE_SUBS, _discover_p1_one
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
P1_REVIVED = ROOT / "data" / "campaign_p" / "p1" / "p1_revived_alt_edu.json"

OUT_DIR = ROOT / "data" / "campaign_q" / "q1"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
CALIB_JSON = OUT_DIR / "q1_gaokao_calibrated_domains.json"
DISC_JSONL = OUT_DIR / "q1_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "q1_fetched.jsonl"


def _root_from_url(u: str) -> str:
    u = (u or "").strip()
    if not u:
        return ""
    if not u.startswith(("http://", "https://")):
        u = "http://" + u
    h = urlparse(u).netloc.lower().split(":")[0]
    if h.startswith("www."):
        h = h[4:]
    return _clean_root_domain(h)


def stage_calibrate() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    reg_dom = {r["uni_name_cn"]: _clean_root_domain(r.get("root_domain", "")) for r in reg}

    home_unreach = {
        json.loads(l)["uni_name_cn"]
        for l in L1_HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines()
        if l.strip() and json.loads(l).get("status") == "unreachable"
    }
    rev_m = {x["uni_name_cn"] for x in json.loads(M1_REVIVED.read_text(encoding="utf-8"))} if M1_REVIVED.exists() else set()
    rev_p = {x["uni_name_cn"] for x in json.loads(P1_REVIVED.read_text(encoding="utf-8"))} if P1_REVIVED.exists() else set()
    still_unreach = sorted((home_unreach - rev_m - rev_p) - inelig)

    s = make_legacy_session()
    name_data = s.get("https://static-data.gaokao.cn/www/2.0/school/name.json", timeout=15, verify=False).json().get("data", [])
    name_to_id = {}
    for x in name_data:
        nm = (x.get("name") or "").strip()
        if nm:
            name_to_id[nm] = str(x["school_id"])

    matched_ids = [(u, name_to_id[u]) for u in still_unreach if u in name_to_id]
    print(f"[Q-1 CALIB] Still unreachable={len(still_unreach)} | matched in gaokao.cn={len(matched_ids)} — fetching info.json (64 threads)...", flush=True)

    def fetch_info(item):
        u, sid = item
        sess = make_legacy_session()
        try:
            r = sess.get(f"https://static-data.gaokao.cn/www/2.0/school/{sid}/info.json", timeout=8, verify=False)
            if r.status_code == 200:
                d = r.json().get("data", {})
                cands = set()
                for fld in ("school_site", "site"):
                    dom = _root_from_url(d.get(fld, ""))
                    if dom and dom != reg_dom.get(u, ""):
                        cands.add(dom)
                return u, sid, sorted(cands)
        except Exception:
            pass
        return u, sid, []

    t0 = time.time()
    pairs = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=64) as ex:
        for u, sid, cands in ex.map(fetch_info, matched_ids):
            for cd in cands:
                pairs.append((u, reg_dom.get(u, ""), cd))

    print(f"[Q-1 CALIB] Found {len(pairs)} new official domain candidates from gaokao.cn in {time.time()-t0:.1f}s — verifying names...", flush=True)
    verified = []
    seen_u = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=80) as ex:
        for res in ex.map(_verify_revived_one, pairs):
            if res and res["uni_name_cn"] not in seen_u:
                seen_u.add(res["uni_name_cn"])
                res["live_subs"] = []
                verified.append(res)

    sub_tasks = [(i, f"{sub}.{x['revived_domain']}") for i, x in enumerate(verified) for sub in KEY_REVIVE_SUBS]
    with concurrent.futures.ThreadPoolExecutor(max_workers=160) as ex:
        futs = {ex.submit(_dns_ok, h): (i, h) for i, h in sub_tasks}
        for fut in concurrent.futures.as_completed(futs):
            i, h = futs[fut]
            try:
                if fut.result():
                    verified[i]["live_subs"].append(h)
            except Exception:
                pass

    CALIB_JSON.write_text(json.dumps(verified, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Q-1 CALIB DONE in {time.time()-t0:.1f}s] strictly_verified_gaokao_revived={len(verified)}", flush=True)
    for x in verified[:15]:
        print(f"  GAOKAO_REVIVED: {x['uni_name_cn']} | {x['old_domain']} -> {x['revived_domain']} | subs={len(x['live_subs'])} ({x['title'][:40]})", flush=True)
    return 0


def stage_discover() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if not CALIB_JSON.exists():
        return 0
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    pdirs, _ = _collect_known_portals()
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
    for rv in json.loads(CALIB_JSON.read_text(encoding="utf-8")):
        uni = rv["uni_name_cn"]
        if uni in done or uni not in reg:
            continue
        r = reg[uni]
        tier = r.get("uni_tier", "")
        is_ug = is_ug_tier(tier)
        has_t1 = t1_by_uni.get(uni, set())
        want = [y for y in [2025, 2024, 2023, 2022, 2021, 2020, 2019, 2018, 2026] if y not in has_t1]
        if not want:
            continue
        rdom = rv["revived_domain"]
        seeds = [(0, rv["final_url"], "gaokao_rev_home")]
        portals = [rv["final_url"]]
        careers = [f"https://{rdom.split('.')[0]}.bysjy.com.cn/", f"https://{rdom.split('.')[0]}.jysd.com/"]
        for sub_h in rv.get("live_subs", []):
            su = f"https://{sub_h}/"
            seeds.append((0, su, f"gaokao_sub:{sub_h.split('.')[0]}"))
            if sub_h.split(".")[0] in ("xxgk", "xxgkw", "gongkai", "xwgk", "gk", "xinxgk", "jwc", "bksy", "jxzl", "zljk"):
                portals.append(su)
            if sub_h.split(".")[0] in ("jy", "jiuye", "career", "job", "zsjy", "jyxxw"):
                careers.append(su)
        for u in pdirs.get(uni, [])[:3]:
            seeds.append((0, u, "known_dir"))
        jobs.append({
            "group": "UG" if is_ug else "VOC",
            "uni_name_cn": uni,
            "uni_tier": tier,
            "province": r.get("province", ""),
            "allowed_domains": sorted({d for d in (rv.get("old_domain", ""), rdom) if d}),
            "target_years": want,
            "seed_urls": seeds,
            "portal_urls": portals[:5],
            "career_urls": careers[:5],
            "reason": "q1_gaokao_calibrated",
        })

    print(f"[Q-1 DISCOVER] Running 3-in-1 crawl across {len(jobs)} gaokao-calibrated universities (36 threads)...", flush=True)
    t0 = time.time()
    unis_hit = total_hits = 0
    by_grp_yr = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = [ex.submit(_discover_p1_one, j) for j in jobs]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_grp_yr[(res["group"], h["cohort_year"])] += 1
                if i % 50 == 0 or i == len(jobs):
                    fout.flush()
                    print(f"  [Q-1 DISCOVER {i}/{len(jobs)} in {time.time()-t0:.1f}s] unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_grp_yr.most_common(10))}", flush=True)
    return 0


def stage_fetch() -> int:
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
                    "via": h.get("via", "q1"),
                })
    print(f"[Q-1 FETCH] Fetching {len(jobs)} gaokao-calibrated links (10 threads)...", flush=True)
    t0 = time.time()
    counts = Counter()
    with FETCHED_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                counts[res["status"]] += 1
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if i % 30 == 0 or i == len(jobs):
                    fout.flush()
                    print(f"  [Q-1 FETCH {i}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_q1_gaokao_{o.get('raw_format', 'pdf')}"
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
                "audit_note": f"Q1_gaokao: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"Q1_gaokao: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Q1_gaokao_meta_no_headline_dest",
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
    print(f"[Q-1 MERGE DONE] added_dest={added} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta_t1} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_grp_yr.most_common(12))} | Master={len(panel)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["calibrate", "discover", "fetch", "merge", "all"], default="all")
    args = ap.parse_args()
    if args.stage in ("calibrate", "all"):
        stage_calibrate()
    if args.stage in ("discover", "all"):
        stage_discover()
    if args.stage in ("fetch", "all"):
        stage_fetch()
    if args.stage in ("merge", "all"):
        stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
