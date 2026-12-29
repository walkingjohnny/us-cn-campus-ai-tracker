#!/usr/bin/env python3
"""
Campaign S-2 (Round 2B of 3): True Root-Domain Un-Pollution & Full 4-in-1 Crawl!

Fixes ~100+ MOE universities whose registry `root_domain` was polluted with a
department subdomain prefix (`zs.`, `zsb.`, `zsjy.`, `zsjyc.`, `zhaosheng.`,
`xsc.`, `news.`, `web.`, `jwcsys.`, `zsc.`, `zszx.`, etc. — e.g. `xsc.njue.edu.cn`,
`zs.huel.edu.cn`, `web.usts.edu.cn`, `zsjy.ustl.edu.cn`, `zsjy.sjzu.edu.cn`,
`zs.syau.edu.cn`, `zsjyc.syphu.edu.cn`, `xsc.dlufl.edu.cn`, `zhaosheng.hebeu.edu.cn`),
while NEVER stripping independent-college subdomains (e.g. `binhai.nankai.edu.cn`).

Also harvests 5 bonus Google-discovered official PDFs/lists (CUHK-SZ 2025, BIT 2023,
Lixin 2020, LZRE 2023-2024, Changji 2024).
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

from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l2_deep_homepage_click_crawl import _discover_deep_one, fetch_l2_one
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_o1_builtin_cms_search_blitz import _search_cms_one
from campaign_q2_sudyplus_json_search import _search_sudy_one
from campaign_q4_local_pdf_and_doc_deep_rescue import deep_extract_dest_from_pdf
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_s" / "s2"
DISC_JSONL = OUT_DIR / "s2_discovered.jsonl"
FETCH_JSONL = OUT_DIR / "s2_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"

DEPT_PREFIXES = {
    "www", "web", "news", "info", "home", "portal", "index", "main", "en", "old", "new",
    "zs", "zsb", "zsc", "zsw", "zszx", "zsjy", "zsjyc", "zhaosheng", "zhao", "zb",
    "jy", "jyw", "jyc", "jyzx", "jyzd", "jyxx", "jyxxw", "jiuye", "job", "career", "scc",
    "xsc", "xgb", "xgc", "xsgl", "jwc", "jw", "jwgl", "jwcsys", "dean", "bksy",
    "xxgk", "xxgkw", "xwgk", "gk", "gongkai", "zwgk", "office", "bgs", "xb",
    "fzghc", "fzgh", "zljk", "jxzl", "pgzx", "zgc", "zlgl", "zlglc", "ddb", "dds",
}

PROBE_SUBS = (
    "www", "xxgk", "xxgkw", "xwgk", "gongkai", "gk", "zwgk", "jwc", "dean", "bksy",
    "fzghc", "fzgh", "zljk", "jxzl", "pgzx", "zlbz", "zlgl", "zlglc", "zgc", "dds", "ddb",
    "jy", "jyw", "jiuye", "job", "career", "zsjy", "zsjyc", "jyzx", "jyxxw", "jyc", "zjc",
)

BONUS_DIRECT = [
    ("香港中文大学（深圳）", "UG", 2025, "https://career.cuhk.edu.cn/attachment/careercuhk/ueditor/file/20260228/3244_%E9%A6%99%E6%B8%AF%E4%B8%AD%E6%96%87%E5%A4%A7%E5%AD%A6%EF%BC%88%E6%B7%B1%E5%9C%B3%EF%BC%892025%E5%B1%8A%E5%9B%BD%E5%86%85%E7%BB%9F%E6%8B%9B%E6%9C%AC%E7%A7%91%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A.pdf"),
    ("上海立信会计金融学院", "UG", 2020, "https://www.lixin.edu.cn/wcm.files/upload/CMSnewjr/202603/202603031202020.pdf"),
    ("北京理工大学", "UG", 2023, "https://xxgk.bit.edu.cn/docs/2023-12/fc2ba3fae6214f03b13ce8ef0bc454c5.pdf"),
]


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, 80, type=socket.SOCK_STREAM)
        return True
    except Exception:
        return False


def _find_polluted_universities() -> list[tuple[dict[str, Any], str, str]]:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    # Collect all clean root domains belonging to OTHER universities so we never steal a parent university's domain for an independent college!
    clean_owners: dict[str, str] = {}
    for r in reg:
        d = (r.get("root_domain") or "").strip().lower()
        if d.endswith(".edu.cn") and len(d.split(".")) == 3:
            clean_owners[d] = r["uni_name_cn"]

    out = []
    for r in reg:
        u = r["uni_name_cn"]
        if u in inelig:
            continue
        d = (r.get("root_domain") or "").strip().lower()
        if not d:
            continue
        parts = d.split(".")
        true_root = ""
        if d.endswith(".edu.cn") and len(parts) > 3 and parts[0] in DEPT_PREFIXES:
            cand = ".".join(parts[-3:])
            if cand not in clean_owners or clean_owners[cand] == u:
                true_root = cand
        elif d.endswith(".cn") and not d.endswith((".com.cn", ".org.cn", ".net.cn", ".gov.cn", ".edu.cn")) and len(parts) > 2 and parts[0] in DEPT_PREFIXES:
            cand = ".".join(parts[-2:])
            if len(parts[-2]) >= 3:
                true_root = cand
        if true_root:
            out.append((r, d, true_root))
    return out


def _crawl_one(job: dict[str, Any]) -> dict[str, Any]:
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
    for i, h in enumerate(hosts[:10]):
        seeds.append((0 if i < 5 else 1, f"https://{h}/", f"s2_https:{h.split('.')[0]}"))
        seeds.append((1, f"http://{h}/", f"s2_http:{h.split('.')[0]}"))
    try:
        res = _discover_deep_one({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": job["uni_tier"],
            "province": job["province"],
            "root_domain": root_dom,
            "target_years": sorted(missing),
            "seed_urls": seeds,
            "reason": "s2_unpolluted",
        })
        for h in res.get("hits", []):
            _add(int(h["cohort_year"]), h["url"], int(h.get("score", 5)), "s2_4hop")
    except Exception:
        pass

    still_missing = missing - set(hits_by_yr.keys())
    if still_missing:
        portals = [f"https://{h}/" for h in hosts[:5]]
        for fn, tag in ((_search_cms_one, "s2_cms"), (_search_sudy_one, "s2_sudy")):
            still_missing = missing - set(hits_by_yr.keys())
            if not still_missing:
                break
            try:
                res = fn({
                    "group": grp,
                    "uni_name_cn": uni,
                    "uni_tier": job["uni_tier"],
                    "province": job["province"],
                    "target_years": sorted(still_missing),
                    "portal_urls": portals,
                    "allowed_domains": [root_dom],
                })
                for h in res.get("hits", []):
                    _add(int(h["cohort_year"]), h["url"], int(h.get("score", 6)) + 2, tag)
            except Exception:
                pass

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "root_domain": root_dom,
        "hits": [{"cohort_year": yr, "url": u, "score": sc, "via": via} for yr, (sc, u, via) in sorted(hits_by_yr.items())],
    }


def stage_discover() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    polluted = _find_polluted_universities()
    print(f"[S-2 UNPOLLUTE] Found {len(polluted)} universities with department-prefixed root_domain!", flush=True)
    for r, old_d, new_d in polluted[:12]:
        print(f"  UNPOLLUTE: {r['uni_name_cn']} | {old_d} -> {new_d}", flush=True)

    # Probe wildcard + live subdomains across all true_root domains in parallel
    unique_roots = sorted({new_d for _, _, new_d in polluted})
    t0 = time.time()
    wc = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=120) as ex:
        futs = {ex.submit(_dns_ok, f"zzz-not-real-98765.{d}"): d for d in unique_roots}
        for fut in concurrent.futures.as_completed(futs):
            if fut.result():
                wc.add(futs[fut])

    sub_cands = [(d, f"{s}.{d}") for d in unique_roots if d not in wc for s in PROBE_SUBS]
    live_by_root: dict[str, list[str]] = {d: [f"www.{d}", d] for d in unique_roots}
    with concurrent.futures.ThreadPoolExecutor(max_workers=160) as ex:
        futs = {ex.submit(_dns_ok, h): (d, h) for d, h in sub_cands}
        for fut in concurrent.futures.as_completed(futs):
            d, h = futs[fut]
            if fut.result() and h not in live_by_root[d]:
                live_by_root[d].append(h)

    jobs = []
    for r, _, true_root in polluted:
        uni = r["uni_name_cn"]
        grp = "UG" if r.get("level") == "本科" else "VOC"
        target_yrs = list(range(2018, 2027)) if grp == "UG" else [2024, 2025, 2026, 2018, 2019, 2020, 2021, 2022, 2023]
        missing = [y for y in target_yrs if (uni, y) not in t1_dest]
        if not missing:
            continue
        hosts = live_by_root.get(true_root, [f"www.{true_root}"])
        prio = {"xxgk": 0, "xxgkw": 1, "xwgk": 2, "gongkai": 3, "gk": 4, "jwc": 5, "bksy": 6, "fzghc": 7, "zljk": 8, "jy": 9, "jiuye": 10, "job": 11, "career": 12, "www": 13}
        hosts = sorted(set(hosts), key=lambda h: prio.get(h.split(".")[0], 50))
        jobs.append({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "root_domain": true_root,
            "missing_years": missing,
            "hosts": hosts,
        })

    print(f"[S-2 DISCOVER] Crawling {len(jobs)} unpolluted universities (36 threads, DNS took {time.time()-t0:.1f}s)...", flush=True)
    unis_hit = total_hits = done = 0
    by_gy = Counter()
    with DISC_JSONL.open("w", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            for res in ex.map(_crawl_one, jobs):
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                if res["hits"]:
                    unis_hit += 1
                    total_hits += len(res["hits"])
                    for h in res["hits"]:
                        by_gy[(res["group"], int(h["cohort_year"]))] += 1
                if done % 25 == 0 or done == len(jobs):
                    print(f"  [S-2 DISCOVER {done}/{len(jobs)} in {time.time()-t0:.1f}s] unis_hit={unis_hit} total_hits={total_hits} | top={dict(by_gy.most_common(10))}", flush=True)
    return 0


def stage_fetch() -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    import campaign_l2_deep_homepage_click_crawl as l2mod
    l2mod.UG_PDF_DIR = UG_PDF_DIR
    l2mod.VOC_PDF_DIR = VOC_PDF_DIR
    l2mod.UG_HTML_DIR = UG_HTML_DIR
    l2mod.VOC_HTML_DIR = VOC_HTML_DIR

    jobs = []
    seen = set()
    for uni, grp, yr, url in BONUS_DIRECT:
        rinfo = reg_map.get(uni, {})
        seen.add((uni, yr))
        jobs.append({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": rinfo.get("uni_tier", ""),
            "province": rinfo.get("province", ""),
            "cohort_year": yr,
            "url": url,
            "via": "s2_bonus_google",
        })
    if DISC_JSONL.exists():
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
                    "via": h.get("via", "s2"),
                })

    print(f"[S-2 FETCH] Fetching {len(jobs)} links (10 threads)...", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    counts = Counter()
    done = 0
    with FETCH_JSONL.open("w", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    res = fut.result(timeout=90)
                except Exception:
                    continue
                if res.get("status") == "pdf_no_dest" and res.get("local_archive"):
                    fp = ROOT / res["local_archive"]
                    if fp.exists():
                        m2, _, snip2, b2 = deep_extract_dest_from_pdf(fp, int(res["cohort_year"]), res["group"] == "UG")
                        if b2 == "rescued_dest" and m2.get("dest_rate") is not None:
                            res["metrics"] = m2
                            res["audit_snippet"] = snip2
                            res["status"] = "pdf_ok"
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                counts[res["status"]] += 1
                if done % 30 == 0 or done == len(jobs):
                    print(f"  [S-2 FETCH {done}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_s2_unpolluted_{o.get('raw_format','pdf')}"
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
                "audit_note": f"S2_unpolluted: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"S2_unpolluted: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "S2_official_report_meta_no_headline_dest",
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
    print(f"[S-2 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["discover", "fetch", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "discover":
        return stage_discover()
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
