#!/usr/bin/env python3
"""
Campaign R (Round 1 of 3): Untapped High-Value Subdomains Discovery & 4-in-1 Crawl
across ALL 2,600+ MOE Universities + Jiangsu 91job.org.cn Career SaaS!

Targets 28 ultra-high-value campus subdomains NEVER probed in L-1/M-1:
  bksy (本科生院), fzghc/fzgh/ghc/fgc (发展规划处),
  zljk/jxzlbz/zlgl/zlpg/zlpj/pgb/pgc/zpg/pg/zlc/jxzlc (教学质量监控与评估),
  zwgk/xinxgk/xxgk1/gkxx (政务/信息公开),
  jy/jyxxw/zsjyc/scc/jycy/zjy/jxb/jwxx (就业/招就/教务/职教研究)
Plus `{slug}.91job.org.cn` for Jiangsu universities!

For EVERY newly discovered live host, runs a 4-in-1 crawl:
  (1) 4-hop deep homepage traversal (2018-2026 UG + 2018-2026 VOC)
  (2) Built-in VSB Lucene / GPower search
  (3) Built-in Sudyplus Webplus JSON search API
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import socket
import sys
import time
from collections import Counter, defaultdict
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l2_deep_homepage_click_crawl import _discover_deep_one, fetch_l2_one
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_o1_builtin_cms_search_blitz import _search_cms_one
from campaign_q2_sudyplus_json_search import _search_sudy_one
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
WILDCARD_JSON = ROOT / "data" / "campaign_i" / "i1" / "i1_wildcard_domains.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_r" / "r1"
LIVE_HOSTS_JSON = OUT_DIR / "r1_new_live_subdomains.json"
DISC_JSONL = OUT_DIR / "r1_discovered.jsonl"
FETCH_JSONL = OUT_DIR / "r1_fetched.jsonl"

UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"

NEW_SUBS = (
    "bksy", "fzghc", "fzgh", "ghc", "fgc",
    "zljk", "jxzlbz", "zlgl", "zlpg", "zlpj", "pgb", "pgc", "zpg", "pg", "zlc", "jxzlc",
    "zgc", "dds", "ddb", "ddc", "zlglc", "zlglb", "zkc", "zgb", "zlbgs", "jxzlzx", "jxpj",
    "zwgk", "xinxgk", "xxgk1", "gkxx", "office",
    "jy", "jyw", "jyxxw", "zsjyc", "scc", "jycy", "zjy", "jxb", "jwxx",
)


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, 80, type=socket.SOCK_STREAM)
        return True
    except Exception:
        return False


def _load_all_domains() -> dict[str, str]:
    """Map uni_name_cn -> clean root domain across registry + all revived/calibrated domain files."""
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    dom_by_uni: dict[str, str] = {}
    for r in reg:
        u = r["uni_name_cn"]
        if u in inelig:
            continue
        d = _clean_root_domain(r.get("root_domain") or r.get("official_url") or "")
        if d:
            dom_by_uni[u] = d
    for jf in (
        ROOT / "data/campaign_m/m1/m1_revived_domains.json",
        ROOT / "data/campaign_p/p1/p1_revived_domains.json",
        ROOT / "data/campaign_q/q1/q1_gaokao_calibrated_domains.json",
    ):
        if jf.exists():
            try:
                for it in json.loads(jf.read_text(encoding="utf-8")):
                    u = it.get("uni_name_cn")
                    d = _clean_root_domain(it.get("revived_domain") or it.get("domain") or "")
                    if u and d and u not in inelig:
                        dom_by_uni[u] = d
            except Exception:
                pass
    return dom_by_uni


def stage_probe() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    dom_by_uni = _load_all_domains()
    wildcards = set(json.loads(WILDCARD_JSON.read_text(encoding="utf-8"))) if WILDCARD_JSON.exists() else set()

    # Load already-known live subdomains from L-1/M-1 so we ONLY crawl genuinely NEW hosts!
    known_hosts: set[str] = set()
    for jf in (
        ROOT / "data/campaign_l/l1/l1_live_subdomains.json",
        ROOT / "data/campaign_m/m1/m1_bonus_subdomains.json",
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
    print(f"[R-1 PROBE] Checking wildcard DNS on {len(unique_doms)} unique domains...", flush=True)
    t0 = time.time()
    new_wc = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=160) as ex:
        futs = {ex.submit(_dns_ok, f"zzz-not-real-98765.{d}"): d for d in unique_doms}
        for fut in concurrent.futures.as_completed(futs):
            if fut.result():
                new_wc.add(futs[fut])
    all_wc = wildcards | new_wc
    clean_doms = [d for d in unique_doms if d not in all_wc]

    cands = []
    for d in clean_doms:
        for s in NEW_SUBS:
            h = f"{s}.{d}"
            if h not in known_hosts:
                cands.append((d, h))

    print(f"[R-1 PROBE] DNS-probing {len(cands)} brand-new subdomain candidates across {len(clean_doms)} non-wildcard domains (180 threads)...", flush=True)
    live_by_dom: dict[str, list[str]] = defaultdict(list)
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=180) as ex:
        futs = {ex.submit(_dns_ok, h): (d, h) for d, h in cands}
        for fut in concurrent.futures.as_completed(futs):
            d, h = futs[fut]
            done += 1
            if fut.result():
                live_by_dom[d].append(h)
            if done % 15000 == 0 or done == len(cands):
                tot_h = sum(len(v) for v in live_by_dom.values())
                print(f"  [R-1 DNS {done}/{len(cands)} in {time.time()-t0:.1f}s] domains_with_new_subs={len(live_by_dom)} new_live_hosts={tot_h}", flush=True)

    LIVE_HOSTS_JSON.write_text(json.dumps({k: sorted(set(v)) for k, v in live_by_dom.items()}, ensure_ascii=False, indent=2), encoding="utf-8")
    tot_h = sum(len(set(v)) for v in live_by_dom.values())
    print(f"[R-1 PROBE DONE in {time.time()-t0:.1f}s] {tot_h} NEW live subdomain hosts across {len(live_by_dom)} domains!", flush=True)
    return 0


def _discover_one_uni(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    missing = set(job["missing_years"])
    hosts = job["hosts"]
    root_dom = job["root_domain"]
    hits_by_yr: dict[int, tuple[int, str, str]] = {}

    def _add(yr: int, url: str, score: int, via: str):
        if yr not in missing:
            return
        prev = hits_by_yr.get(yr)
        if prev is None or score > prev[0]:
            hits_by_yr[yr] = (score, url, via)

    seeds = []
    for i, h in enumerate(hosts[:8]):
        seeds.append((0 if i < 4 else 1, f"https://{h}/", f"r1_https:{h.split('.')[0]}"))
        seeds.append((1, f"http://{h}/", f"r1_http:{h.split('.')[0]}"))
    # 1. Deep 4-hop crawl on the new subdomain hosts
    try:
        res = _discover_deep_one({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": job["uni_tier"],
            "province": job["province"],
            "root_domain": root_dom,
            "target_years": sorted(missing),
            "seed_urls": seeds,
            "reason": "r1_new_subs",
        })
        for h in res.get("hits", []):
            _add(int(h["cohort_year"]), h["url"], int(h.get("score", 5)), "r1_4hop")
    except Exception:
        pass

    # 2. Built-in CMS search (VSB Lucene / GPower) + Sudyplus JSON API on up to 4 new hosts
    still_missing = missing - set(hits_by_yr.keys())
    if still_missing:
        portals = [f"https://{h}/" for h in hosts[:4]]
        try:
            ores = _search_cms_one({
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": job["uni_tier"],
                "province": job["province"],
                "target_years": sorted(still_missing),
                "portal_urls": portals,
                "allowed_domains": [root_dom],
            })
            for h in ores.get("hits", []):
                _add(int(h["cohort_year"]), h["url"], int(h.get("score", 6)) + 2, "r1_o1_cms")
        except Exception:
            pass
        still_missing = missing - set(hits_by_yr.keys())
        if still_missing:
            try:
                sres = _search_sudy_one({
                    "group": grp,
                    "uni_name_cn": uni,
                    "uni_tier": job["uni_tier"],
                    "province": job["province"],
                    "target_years": sorted(still_missing),
                    "portal_urls": portals,
                    "allowed_domains": [root_dom],
                })
                for h in sres.get("hits", []):
                    _add(int(h["cohort_year"]), h["url"], int(h.get("score", 6)) + 2, "r1_sudy")
            except Exception:
                pass

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "hosts_probed": hosts[:8],
        "hits": [{"cohort_year": yr, "url": u, "score": sc, "via": via} for yr, (sc, u, via) in sorted(hits_by_yr.items())],
    }


def stage_discover(limit: int = 0) -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if not LIVE_HOSTS_JSON.exists():
        print("[R-1 DISCOVER] Run --stage probe first!")
        return 1
    live_by_dom = json.loads(LIVE_HOSTS_JSON.read_text(encoding="utf-8"))
    dom_by_uni = _load_all_domains()
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    done_unis = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_unis.add(json.loads(ln)["uni_name_cn"])
                except Exception:
                    pass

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
        # Prioritize high-signal subdomains first
        prio = {"bksy": 0, "fzghc": 1, "zljk": 2, "jxzlbz": 3, "zlgl": 4, "zlpg": 5, "zlpj": 6, "jy": 7, "jyxxw": 8, "zsjyc": 9, "zwgk": 10}
        hosts_sorted = sorted(hosts, key=lambda h: prio.get(h.split(".")[0], 50))
        jobs.append({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "root_domain": dom,
            "missing_years": missing,
            "hosts": hosts_sorted,
        })

    # Prioritize UG & Elite first, then VOC missing 2024-2025
    jobs.sort(key=lambda j: (0 if j["group"] == "UG" else 1, -len(j["missing_years"]), j["uni_name_cn"]))
    total_rem = len(jobs)
    if limit > 0:
        jobs = jobs[:limit]
    print(f"[R-1 DISCOVER] Crawling {len(jobs)}/{total_rem} universities with brand-new live subdomains (36 threads)...", flush=True)
    if not jobs:
        return 0

    t0 = time.time()
    unis_hit = total_hits = done = 0
    by_gy = Counter()
    with DISC_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            for res in ex.map(_discover_one_uni, jobs):
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_gy[(res["group"], int(h["cohort_year"]))] += 1
                if done % 50 == 0 or done == len(jobs):
                    print(f"  [R-1 DISCOVER {done}/{len(jobs)} in {time.time()-t0:.1f}s] unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_gy.most_common(10))}", flush=True)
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

    done_keys = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))
                except Exception:
                    pass

    jobs = []
    seen = set(done_keys)
    for ln in DISC_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        rec = json.loads(ln)
        for h in rec.get("hits", []):
            key = (rec["uni_name_cn"], int(h["cohort_year"]))
            if key in seen:
                continue
            seen.add(key)
            jobs.append({
                "group": rec["group"],
                "uni_name_cn": rec["uni_name_cn"],
                "uni_tier": rec["uni_tier"],
                "province": rec["province"],
                "cohort_year": int(h["cohort_year"]),
                "url": h["url"],
                "via": h.get("via", "r1"),
            })

    print(f"[R-1 FETCH] Fetching {len(jobs)} newly discovered links (10 threads)...", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    counts = Counter()
    done = 0
    with FETCH_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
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
                    print(f"  [R-1 FETCH {done}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = added_meta = 0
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_r1_newsub_{o.get('raw_format','pdf')}"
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
                "audit_note": f"R1_newsub: {str(o.get('audit_snippet',''))[:120]}",
            })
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
                "audit_note": f"R1_newsub: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "R1_official_report_meta_no_headline_dest",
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

    if added_dest + upgraded_t2 + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(f"[R-1 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}", flush=True)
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
