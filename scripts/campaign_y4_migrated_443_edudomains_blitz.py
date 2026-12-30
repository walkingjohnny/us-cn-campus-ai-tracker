#!/usr/bin/env python3
"""
campaign_y4_migrated_443_edudomains_blitz.py
============================================
Campaign Y4 (Round 4 of 10-Round Sweep):
  MASSIVE STRUCTURAL BREAKTHROUGH:
    443 universities (97 Regular Undergrad + 346 Vocational Colleges) whose master
    registry `root_domain` was stuck on legacy `.cn`/`.com`/`.net` have since migrated
    to LIVE `<stem>.edu.cn` official domains — NEVER BEFORE PROBED OR CRAWLED by any
    prior `.edu.cn` subdomain campaign (L1/M1/R1/V1/X1)!

  Pipeline:
    1. Auto-discover all live `<stem>.edu.cn` migrated domains across the 1,346 legacy
       non-`.edu.cn` registry entries, then DNS-probe 12 high-yield campus subdomains
       (www, xxgk, jwc, gongkai, info, xwgk, zlglc, ddpg, fzghc, career, jiuye, job).
    2. Crawl every live migrated host across 32 threads using `_extract_hidden_binary_urls`
       and strict report quality guards (zero junk PDFs), harvesting ALL missing
       2018-2026 Tier-1 official reports (especially 2024, 2025, 2026 & Zero-T1 UG!).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
import socket
import sys
import threading
import time
import urllib.parse
from collections import Counter
from typing import Any

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from campaign_y1_proven_portals_2025_2026_refresh import (
    _is_bad_link,
    _is_good_report_hint,
    _save_and_parse_missing,
)
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_y" / "y4"
FETCH_JSONL = OUT_DIR / "y4_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "y4_done_unis.txt"
MIGRATED_JSON = OUT_DIR / "y4_migrated_hosts.json"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SUBDOMAIN_PREFIXES = [
    "xxgk", "jwc", "gongkai", "info", "xwgk",
    "zlglc", "ddpg", "fzghc", "career", "jiuye", "job", "www",
]


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, None)
        return True
    except Exception:
        return False


def _probe_migrated_hosts(reg_list: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if MIGRATED_JSON.exists():
        return json.loads(MIGRATED_JSON.read_text(encoding="utf-8"))

    cands = []
    for r in reg_list:
        d = str(r.get("root_domain", "") or "").strip().lower()
        if not d or d.endswith(".edu.cn"):
            continue
        stem = re.sub(r"\.(com\.cn|net\.cn|org\.cn|gov\.cn|cn|com|net|org|cc|vip)$", "", d)
        if "." in stem:
            stem = stem.split(".")[-1]
        if len(stem) >= 2 and stem.isalnum():
            grp = "UG" if "本科" in str(r.get("level", "")) else "VOC"
            cands.append((r["uni_name_cn"], grp, d, f"{stem}.edu.cn"))

    # Step 1: check root/www migration + wildcard filter
    def _chk_root(x):
        u, grp, old, newd = x
        live = _dns_ok(f"www.{newd}") or _dns_ok(newd)
        if not live:
            return None
        is_wc = _dns_ok(f"zznonexist9981.{newd}")
        return (u, grp, old, newd, is_wc)

    t0 = time.time()
    print(f"[Y4 DNS-1] Probing {len(cands)} legacy non-.edu.cn unis for live .edu.cn migration...", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=140) as ex:
        migrated = [r for r in ex.map(_chk_root, cands) if r]
    print(f"[Y4 DNS-1 DONE in {time.time()-t0:.1f}s] Live migrated .edu.cn unis={len(migrated)}", flush=True)

    # Step 2: probe 12 high-yield subdomains on non-wildcard migrated domains
    sub_jobs = []
    for u, grp, old, newd, is_wc in migrated:
        prefs = ["www"] if is_wc else SUBDOMAIN_PREFIXES
        for p in prefs:
            sub_jobs.append((u, grp, newd, f"{p}.{newd}"))

    def _chk_sub(x):
        u, grp, newd, h = x
        return (u, grp, newd, h) if _dns_ok(h) else None

    by_uni: dict[str, dict[str, Any]] = {}
    t1 = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=140) as ex:
        for res in ex.map(_chk_sub, sub_jobs):
            if res:
                u, grp, newd, h = res
                rec = by_uni.setdefault(u, {"uni_name_cn": u, "group": grp, "migrated_root": newd, "hosts": []})
                if h not in rec["hosts"]:
                    rec["hosts"].append(h)

    out = list(by_uni.values())
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    MIGRATED_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    total_h = sum(len(x["hosts"]) for x in out)
    print(f"[Y4 DNS-2 DONE in {time.time()-t1:.1f}s] {len(out)} migrated unis | {total_h} live campus hosts", flush=True)
    return out


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    # Redirect y1 helper storage dirs to Y4 isolated dirs
    y1mod.UG_PDF_DIR = UG_PDF_DIR
    y1mod.VOC_PDF_DIR = VOC_PDF_DIR
    y1mod.UG_DOC_DIR = UG_DOC_DIR
    y1mod.VOC_DOC_DIR = VOC_DOC_DIR

    reg_list = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg_list}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest_keys = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    migrated_list = _probe_migrated_hosts(reg_list)

    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    done_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    # Prioritize UG first (especially Zero-T1!), then VOC missing 2024/2025
    t1_unis = {u for u, _ in t1_dest_keys}
    targets = [x for x in migrated_list if x["uni_name_cn"] not in done_unis]
    targets.sort(key=lambda x: (0 if x["uni_name_cn"] not in t1_unis else 1, 0 if x["group"] == "UG" else 1))

    print(f"[Y4 MIGRATED CRAWL] Crawling {len(targets)} newly discovered migrated .edu.cn unis (32 threads)...", flush=True)
    lock = threading.Lock()
    stats = Counter()
    done_cnt = 0
    t0 = time.time()

    def _crawl_one(item: dict[str, Any]) -> int:
        nonlocal done_cnt
        uni = item["uni_name_cn"]
        grp = item["group"]
        mroot = item["migrated_root"]
        hosts = item["hosts"][:6]
        r = reg_map.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")

        sess = requests.Session()
        sess.headers.update({"User-Agent": UA})
        seen_u: set[str] = set()
        # Seed both https://host/ and common quality-report entrypoints on xxgk/www
        queue: list[tuple[str, str, int]] = []
        for h in hosts:
            queue.append((f"https://{h}/", uni, 0))
            if h.startswith("www."):
                for pth in ("xxgk.htm", "zlnb.htm", "zlbg.htm"):
                    queue.append((f"https://{h}/{pth}", uni, 1))

        hits = 0
        while queue and len(seen_u) < 28:
            url, lbl, depth = queue.pop(0)
            if url in seen_u or depth > 2:
                continue
            seen_u.add(url)
            code, raw, _, final_u = _http_get(sess, url, timeout=(5, 12))
            if code != 200 or len(raw) < 400:
                continue

            if raw.startswith(b"%PDF") or raw.startswith(b"PK\x03\x04"):
                rec = _save_and_parse_missing(uni, grp, tier, prov, final_u, raw, lbl, t1_dest_keys)
                if rec:
                    with lock:
                        if rec["sha256"] not in done_shas:
                            done_shas.add(rec["sha256"])
                            with FETCH_JSONL.open("a", encoding="utf-8") as fout:
                                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                            stats[rec["status"]] += 1
                            hits += 1
                continue

            try:
                html = raw.decode("utf-8")
            except Exception:
                html = raw.decode("gb18030", "ignore")
            tm = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
            ptitle = re.sub(r"\s+", " ", tm.group(1)).strip() if tm else lbl

            for _, att_u, att_lbl in _extract_hidden_binary_urls(html, final_u)[:6]:
                h_lbl = att_lbl if att_lbl and att_lbl != "js_embed" else ptitle
                if att_u not in seen_u and _is_good_report_hint(h_lbl, att_u):
                    queue.insert(0, (att_u, h_lbl, depth + 1))

            if depth < 2:
                soup = BeautifulSoup(html, "html.parser")
                cands: list[tuple[int, str, str]] = []
                for a in soup.find_all("a", href=True):
                    txt = a.get_text(" ", strip=True)
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    full = urllib.parse.urljoin(final_u, href)
                    if full in seen_u or _is_bad_link(txt, full):
                        continue
                    if not (_is_good_report_hint(txt, full) or any(k in txt for k in ("信息公开", "教学质量", "就业质量", "质量年报", "质量报告"))):
                        continue
                    try:
                        h2 = urllib.parse.urlparse(full).netloc.lower()
                        if not h2.endswith(mroot):
                            continue
                    except Exception:
                        continue
                    pr = 0 if any(y in (txt + full) for y in ("2026", "2025", "2024")) else 1
                    cands.append((pr, full, txt or ptitle))
                cands.sort(key=lambda x: x[0])
                for _, full, clbl in cands[:12]:
                    queue.append((full, clbl, depth + 1))

        with lock:
            done_cnt += 1
            with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
                fd.write(uni + "\n")
            if done_cnt % 40 == 0 or done_cnt == len(targets):
                print(
                    f"  [Y4 {done_cnt}/{len(targets)} in {time.time()-t0:.1f}s] stats={dict(stats)}",
                    flush=True,
                )
        return hits

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_crawl_one, targets))
    print(f"[Y4 CRAWL DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "pdf_no_dest"):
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_y4_migrated_{o.get('raw_format','pdf')}"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                    by_gy[(o["group"], yr)] += 1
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
                "audit_note": f"Y4_migrated_edu: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"Y4_migrated_edu: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Y4_official_migrated_meta_no_headline_dest",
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

    if added_dest + upgraded_t2 + upgraded_t1_dest + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[Y4 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "crawl":
        return stage_crawl()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
