#!/usr/bin/env python3
"""
campaign_x1_subdomains_wave3.py
===============================
Campaign X1 (Round 1 of 5-Round Sweep):
  Probes 60 genuinely untapped Chinese campus subdomain prefixes (inspired by
  verified real-world portals discovered in Google Search: `jxzlpgzx`, `pjb`,
  `gjs`, `jypd`, `zb`, `zsb`, `zs`, `zhaosheng`, `dwgk`, `zlnb`, `zlbg`,
  `xsjy`, `bysjy`, `jyzdw`, `jycyw`, `zlpgzx`, `jxzlpj`, `zljkzx`, `teach`,
  `academic`, `zhiliang`, `zlgc`, etc.) across all 2,074 non-wildcard MOE
  domains, excluding every host already discovered in L-1/M-1/R-1/V-1.
  Runs full 4-in-1 discovery (4-hop + VSB Lucene/GPower + Sudyplus JSON API),
  parallel fetch, and strict verified Tier-1 merge.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import socket
import sys
import time
from collections import Counter
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l2_deep_homepage_click_crawl import _discover_deep_one, fetch_l2_one
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_o1_builtin_cms_search_blitz import _search_cms_one
from campaign_q2_sudyplus_json_search import _search_sudy_one
from campaign_r1_untapped_subdomains_and_91job import _load_all_domains
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
WILDCARD_JSON = ROOT / "data" / "campaign_i" / "i1" / "i1_wildcard_domains.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_x" / "x1"
LIVE_HOSTS_JSON = OUT_DIR / "x1_new_live_subdomains.json"
DISC_JSONL = OUT_DIR / "x1_discovered.jsonl"
FETCH_JSONL = OUT_DIR / "x1_fetched.jsonl"

UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"

NEW_SUBS_X1 = (
    # Quality evaluation & higher-ed research centers
    "jxzlpgzx", "pjb", "zlpgzx", "jxzlpj", "zljkzx", "zlpjzx", "jxpgzx",
    "jxzlbzzx", "pgbgs", "gjs", "gjy", "fzghc1", "fzghzx", "fzc", "zhiliang", "zlgc",
    # Career, admissions & student employment channels
    "jypd", "zb", "zsb", "zs", "zhaosheng", "jyzdw", "jyzdc", "jycyw", "jycyzx",
    "jyx", "jyw1", "jy1", "jy2", "cgzx", "xsjy", "bysjy", "bys", "jiuye1", "job2", "career1",
    # Disclosure & quality annual report portals
    "xwgk1", "dwgk", "gk1", "xxgknew", "zlnb", "zlbg", "nb",
    # Academic affairs & student affairs variants
    "jwcnew", "jwglxt", "jxyx", "jxbgs", "jx", "teach", "edu", "academic",
    "dean1", "bk", "bkc", "bky", "xsgl", "xsgzb", "xg", "cyxy", "cxcyxy",
)


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, 80, type=socket.SOCK_STREAM)
        return True
    except Exception:
        return False


def stage_probe() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    dom_by_uni = _load_all_domains()
    dom_by_uni["西藏大学"] = "xzu.edu.cn"
    wildcards = set(json.loads(WILDCARD_JSON.read_text(encoding="utf-8"))) if WILDCARD_JSON.exists() else set()

    known_hosts: set[str] = set()
    for jf in (
        ROOT / "data/campaign_l/l1/l1_live_subdomains.json",
        ROOT / "data/campaign_m/m1/m1_bonus_subdomains.json",
        ROOT / "data/campaign_r/r1/r1_new_live_subdomains.json",
        ROOT / "data/campaign_v/v1/v1_new_live_subdomains.json",
    ):
        if jf.exists():
            try:
                d = json.loads(jf.read_text(encoding="utf-8"))
                for v in d.values():
                    if isinstance(v, list):
                        known_hosts.update(v)
            except Exception:
                pass

    unique_doms = sorted(set(dom_by_uni.values()) - wildcards)
    print(f"[X1 PROBE] Checking wildcard DNS on {len(unique_doms)} unique domains...", flush=True)
    t0 = time.time()
    non_wc: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=128) as ex:
        for d, wc in zip(unique_doms, ex.map(lambda dom: _dns_ok(f"zz-nx-74821.{dom}"), unique_doms)):
            if not wc:
                non_wc.append(d)
    print(f"  Non-wildcard domains: {len(non_wc)}/{len(unique_doms)} in {time.time()-t0:.1f}s", flush=True)

    cand_hosts = [
        (d, f"{sub}.{d}")
        for d in non_wc
        for sub in NEW_SUBS_X1
        if f"{sub}.{d}" not in known_hosts
    ]
    print(f"[X1 PROBE] Probing {len(cand_hosts)} brand-new candidate subdomains (160 threads)...", flush=True)
    t1 = time.time()
    live_by_dom: dict[str, list[str]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=160) as ex:
        for (d, h), ok in zip(cand_hosts, ex.map(lambda x: _dns_ok(x[1]), cand_hosts)):
            if ok:
                live_by_dom.setdefault(d, []).append(h)
    total_live = sum(len(v) for v in live_by_dom.values())
    LIVE_HOSTS_JSON.write_text(json.dumps(live_by_dom, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[X1 PROBE DONE in {time.time()-t1:.1f}s] Discovered {total_live} brand-new live subdomains across {len(live_by_dom)} domains",
        flush=True,
    )
    return 0


def _discover_one_uni(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    missing = set(job["missing_years"])
    hosts = job["hosts"][:6]
    root_dom = job["root_domain"]

    hits_by_yr: dict[int, tuple[int, str, str]] = {}

    def _add(yr: int, url: str, score: int, via: str):
        if yr not in missing:
            return
        prev = hits_by_yr.get(yr)
        if prev is None or score > prev[0]:
            hits_by_yr[yr] = (score, url, via)

    seed_tuples = []
    for i, h in enumerate(hosts):
        seed_tuples.append((0 if i < 3 else 1, f"https://{h}/", f"x1_https:{h.split('.')[0]}"))
        seed_tuples.append((1, f"http://{h}/", f"x1_http:{h.split('.')[0]}"))

    try:
        res_l2 = _discover_deep_one(
            {
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": job["uni_tier"],
                "province": job["province"],
                "root_domain": root_dom,
                "target_years": sorted(missing),
                "seed_urls": seed_tuples,
                "reason": "x1_wave3_subs",
            }
        )
        for h in res_l2.get("hits", []):
            _add(int(h["cohort_year"]), h["url"], int(h.get("score", 5)), "x1_4hop")
    except Exception:
        pass

    rem = missing - set(hits_by_yr.keys())
    if rem:
        portals = [f"https://{h}/" for h in hosts[:4]]
        try:
            r_cms = _search_cms_one(
                {
                    "group": grp,
                    "uni_name_cn": uni,
                    "uni_tier": job["uni_tier"],
                    "province": job["province"],
                    "target_years": sorted(rem),
                    "portal_urls": portals,
                    "allowed_domains": [root_dom],
                }
            )
            for hit in r_cms.get("hits", []):
                _add(int(hit["cohort_year"]), hit["url"], int(hit.get("score", 6)) + 2, "x1_o1_cms")
        except Exception:
            pass
        rem = missing - set(hits_by_yr.keys())
        if rem:
            try:
                r_sudy = _search_sudy_one(
                    {
                        "group": grp,
                        "uni_name_cn": uni,
                        "uni_tier": job["uni_tier"],
                        "province": job["province"],
                        "target_years": sorted(rem),
                        "portal_urls": portals,
                        "allowed_domains": [root_dom],
                    }
                )
                for hit in r_sudy.get("hits", []):
                    _add(int(hit["cohort_year"]), hit["url"], int(hit.get("score", 6)) + 2, "x1_sudy")
            except Exception:
                pass

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "root_domain": root_dom,
        "hosts_crawled": hosts,
        "hits": [{"cohort_year": yr, "url": u, "score": sc, "via": via} for yr, (sc, u, via) in sorted(hits_by_yr.items())],
    }


def stage_discover(limit: int = 0) -> int:
    if not LIVE_HOSTS_JSON.exists():
        return 1
    live_by_dom = json.loads(LIVE_HOSTS_JSON.read_text(encoding="utf-8"))
    dom_by_uni = _load_all_domains()
    dom_by_uni["西藏大学"] = "xzu.edu.cn"
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    t1_unis = {u for u, _ in t1_dest}

    done_unis: set[str] = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_unis.add(json.loads(ln)["uni_name_cn"])
                except Exception:
                    pass

    prio = {
        "jxzlpgzx": 0, "zlpgzx": 1, "jxzlpj": 2, "zljkzx": 3, "pjb": 4, "jxpgzx": 5,
        "zlnb": 6, "zlbg": 7, "dwgk": 8, "xwgk1": 9, "zhiliang": 10, "gjs": 11,
        "jypd": 12, "xsjy": 13, "bysjy": 14, "jyzdw": 15, "jycyw": 16, "zb": 17, "zsb": 18, "zs": 19,
    }
    jobs = []
    for uni, dom in dom_by_uni.items():
        if uni in done_unis:
            continue
        hosts = live_by_dom.get(dom) or []
        if not hosts:
            continue
        r = reg_map.get(uni, {})
        grp = "UG" if r.get("level") == "本科" else "VOC"
        target_yrs = list(range(2018, 2027)) if grp == "UG" else [2024, 2025, 2026, 2018, 2019, 2020, 2021, 2022, 2023]
        missing = [y for y in target_yrs if (uni, y) not in t1_dest]
        if not missing:
            continue
        hosts_sorted = sorted(hosts, key=lambda h: prio.get(h.split(".")[0], 50))
        jobs.append(
            {
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": r.get("uni_tier", ""),
                "province": r.get("province", ""),
                "root_domain": dom,
                "missing_years": missing,
                "hosts": hosts_sorted,
                "is_zero_t1": uni not in t1_unis,
            }
        )

    jobs.sort(key=lambda j: (0 if j["is_zero_t1"] else 1, 0 if j["group"] == "UG" else 1, -len(j["missing_years"])))
    if limit > 0:
        jobs = jobs[:limit]
    print(f"[X1 DISCOVER] Crawling {len(jobs)} universities with Wave-3 live subdomains (40 threads)...", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    unis_hit = total_hits = done = 0
    by_gy = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=40) as ex:
            for res in ex.map(_discover_one_uni, jobs):
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_gy[(res["group"], int(h["cohort_year"]))] += 1
                if done % 60 == 0 or done == len(jobs):
                    print(
                        f"  [X1 DISCOVER {done}/{len(jobs)} in {time.time()-t0:.1f}s] unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_gy.most_common(10))}",
                        flush=True,
                    )
    return 0


def stage_fetch() -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    if not DISC_JSONL.exists():
        return 0
    import campaign_l2_deep_homepage_click_crawl as l2mod
    l2mod.UG_PDF_DIR = UG_PDF_DIR
    l2mod.VOC_PDF_DIR = VOC_PDF_DIR
    l2mod.UG_HTML_DIR = UG_HTML_DIR
    l2mod.VOC_HTML_DIR = VOC_HTML_DIR

    done_urls: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_urls.add(json.loads(ln).get("source_url", ""))
                except Exception:
                    pass

    jobs = []
    seen: set[tuple[str, int]] = set()
    for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        rec = json.loads(ln)
        for h in rec.get("hits", []):
            key = (rec["uni_name_cn"], int(h["cohort_year"]))
            if key in seen or h["url"] in done_urls:
                continue
            seen.add(key)
            jobs.append(
                {
                    "group": rec["group"],
                    "uni_name_cn": rec["uni_name_cn"],
                    "uni_tier": rec["uni_tier"],
                    "province": rec["province"],
                    "cohort_year": int(h["cohort_year"]),
                    "url": h["url"],
                    "via": h.get("via", "x1"),
                }
            )

    print(f"[X1 FETCH] Fetching {len(jobs)} discovered links (12 threads)...", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    counts = Counter()
    done = 0
    with FETCH_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    res = fut.result(timeout=90)
                except Exception:
                    continue
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                counts[res["status"]] += 1
                if done % 40 == 0 or done == len(jobs):
                    print(f"  [X1 FETCH {done}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = added_meta = upgraded_t1_dest = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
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
        elif not has_dest:
            continue

        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_x1_{o.get('raw_format','pdf')}"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                continue
            if not has_dest:
                continue
            ex.update(
                {
                    "extraction_method": method,
                    "source_url": o["source_url"],
                    "sha256": o["sha256"],
                    "local_archive": o["local_archive"],
                    "raw_format": o.get("raw_format", "pdf"),
                    "raw_bytes": o.get("raw_bytes", 0),
                    "audit_note": f"X1_wave3_sub: {str(o.get('audit_snippet',''))[:120]}",
                }
            )
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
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
                "audit_note": f"X1_wave3_sub: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "X1_official_report_meta_no_headline_dest",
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

        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append(
                {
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
                }
            )

    if added_dest + upgraded_t2 + added_meta + upgraded_t1_dest > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[X1 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["probe", "discover", "fetch", "merge"], required=True)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.stage == "probe":
        return stage_probe()
    if args.stage == "discover":
        return stage_discover(limit=args.limit)
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
