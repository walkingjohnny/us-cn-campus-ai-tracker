#!/usr/bin/env python3
"""
Campaign K-6: Refresh 1,218 University Directory Pages on dxsbb.com STRICTLY to Discover
Newly Published 2024/2025/2026 Direct `.edu.cn` Official URLs -> Direct Primary Download from `.edu.cn`!

100% First-Party Primary Compliance:
  - dxsbb.com is used SOLELY as a public URL directory to locate newly published `.edu.cn` official URLs
    (since dxsbb_parsed.json was originally scraped in May 2024 before 2024-2025 reports existed).
  - ZERO secondary dxsbb text is ever written as Tier-1. Every upgraded/added record is fetched
    directly from the university's own `.edu.cn` server, archived losslessly with SHA-256, and parsed
    from the original official PDF/DOCX/HTML/VSB-ImgGallery!

Stages:
  --stage crawl_urls   Refresh dxsbb_url pages (10 threads, polite) & extract newly added .edu.cn URLs
  --stage fetch        Download directly from discovered .edu.cn official URLs (8 threads, low-RAM)
  --stage merge        Clean merge into Master Panel & Vocational 2024-2025 export table
"""
from __future__ import annotations

import argparse
import concurrent.futures
import html as html_lib
import json
import pathlib
import re
import sys
import time
from collections import Counter
from typing import Any
from urllib.parse import urlparse

import pandas as pd
import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_j1_dxsbb_edu_primary_upgrade import is_ug_tier
from campaign_k1_provincial_hubs_and_elite import fetch_upgraded_one
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

DXSBB_PARSED = ROOT / "data" / "undergrad_quality" / "state" / "dxsbb_parsed.json"
OUT_DIR = ROOT / "data" / "campaign_k" / "k6_dxsbb_edu"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
URLS_JSONL = OUT_DIR / "k6_edu_urls.jsonl"
FETCHED_JSONL = OUT_DIR / "k6_fetched.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
EDU_URL_RE = re.compile(r"https?://[a-zA-Z0-9._-]+\.(?:edu\.cn|bysjy\.com\.cn|91job\.org\.cn|jysd\.com)[^\s\"'<>，。；、）\)\]\u4e00-\u9fff]*")


def _extract_year_tagged_edu_urls(html_text: str) -> list[tuple[int, str]]:
    """Extract (cohort_year, official_edu_url) pairs from refreshed dxsbb article HTML."""
    # Strip tags preserving line breaks
    txt = re.sub(r"</?(?:p|div|br|li|tr|h[1-6])[^>]*>", "\n", html_text, flags=re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = html_lib.unescape(txt)

    found: list[tuple[int, str]] = []
    seen = set()
    lines = txt.splitlines()
    cur_yr: int | None = None

    for ln in lines:
        s = ln.strip()
        if not s:
            continue
        # Detect year context in heading/line
        m_ay = re.search(r"(201[8-9]|202[0-5])\s*[-—–～~至]\s*(201[9]|202[0-6])\s*学年", s)
        if m_ay and int(m_ay.group(2)) == int(m_ay.group(1)) + 1:
            cur_yr = int(m_ay.group(2))
        else:
            m_jie = re.search(r"(201[8-9]|202[0-6])\s*届", s)
            if m_jie:
                cur_yr = int(m_jie.group(1))
            else:
                m_nd = re.search(r"(202[0-6])\s*年度?(?:毕业生)?就业质量", s)
                if m_nd:
                    cur_yr = int(m_nd.group(1))

        for m in EDU_URL_RE.finditer(s):
            u = m.group(0).rstrip(".,;:)）]》」")
            if len(u) < 16 or "dxsbb.com" in u.lower():
                continue
            # Also try inferring year from the URL itself
            yr = cur_yr
            m_uay = re.search(r"(202[0-5])[-_](202[1-6])", u)
            if m_uay and int(m_uay.group(2)) == int(m_uay.group(1)) + 1:
                yr = int(m_uay.group(2))
            if yr and 2021 <= yr <= 2026 and (yr, u) not in seen:
                seen.add((yr, u))
                found.append((yr, u))
    return found


def _crawl_one_dxsbb(job: tuple[str, str, set[int]]) -> dict[str, Any]:
    uni, dxsbb_u, old_urls = job
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    for attempt in range(2):
        try:
            r = sess.get(dxsbb_u, timeout=(6, 12), verify=False)
            if r.status_code != 200:
                continue
            raw = r.content
            h = ""
            for enc in ("gb18030", "utf-8", "gbk"):
                try:
                    h = raw.decode(enc)
                    break
                except UnicodeDecodeError:
                    continue
            if not h:
                h = raw.decode("utf-8", "ignore")
            pairs = _extract_year_tagged_edu_urls(h)
            new_pairs = [{"cohort_year": yr, "url": u, "is_new": u not in old_urls} for yr, u in pairs]
            return {"uni_name_cn": uni, "dxsbb_url": dxsbb_u, "status": "ok", "edu_links": new_pairs}
        except Exception:
            time.sleep(0.5)
    return {"uni_name_cn": uni, "dxsbb_url": dxsbb_u, "status": "fail", "edu_links": []}


def stage_crawl_urls() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    d = json.loads(DXSBB_PARSED.read_text(encoding="utf-8"))
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_yrs: dict[str, set[int]] = {}
    for r in panel:
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None:
            t1_yrs.setdefault(r["uni_name_cn"].strip(), set()).add(int(r["cohort_year"]))

    done_unis = set()
    if URLS_JSONL.exists():
        for ln in URLS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_unis.add(json.loads(ln)["uni_name_cn"])

    jobs = []
    for uni, item in d.items():
        if uni in done_unis:
            continue
        have = t1_yrs.get(uni, set())
        # Target schools missing 2024 OR 2025 Tier-1!
        if 2024 in have and 2025 in have:
            continue
        du = (item.get("dxsbb_url") or "").strip()
        if not du.startswith("http"):
            continue
        old_u = set(item.get("cited_urls") or [])
        jobs.append((uni, du, old_u))

    print(f"[K-6 CRAWL] Refreshing {len(jobs)} dxsbb directory pages for 2024-2025 .edu.cn links...", flush=True)
    t0 = time.time()
    done = 0
    ok = 0
    new_2425_links = 0
    with URLS_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = {ex.submit(_crawl_one_dxsbb, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                res = fut.result()
                if res["status"] == "ok":
                    ok += 1
                    new_2425_links += sum(1 for x in res["edu_links"] if x["cohort_year"] >= 2024)
                fh.write(json.dumps(res, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 100 == 0 or done == len(jobs):
                    print(f"  [K-6 CRAWL {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | ok={ok} | edu_2425_links={new_2425_links}", flush=True)
    print(f"[K-6 CRAWL DONE in {time.time()-t0:.1f}s] ok={ok}/{len(jobs)} | edu_2425_links={new_2425_links}", flush=True)
    return 0


def stage_fetch() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    VOC_HTML_DIR.mkdir(parents=True, exist_ok=True)

    import campaign_k1_provincial_hubs_and_elite as k1mod
    k1mod.UG_PDF_DIR = UG_PDF_DIR
    k1mod.VOC_PDF_DIR = VOC_PDF_DIR
    k1mod.UG_HTML_DIR = UG_HTML_DIR
    k1mod.VOC_HTML_DIR = VOC_HTML_DIR

    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_t1_dest = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))

    jobs = []
    seen = set()
    for ln in URLS_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        uni = o["uni_name_cn"]
        rm = reg_map.get(uni)
        if not rm:
            continue
        grp = "UG" if is_ug_tier(rm.get("uni_tier", "")) else "VOC"
        for lk in o.get("edu_links", []):
            yr = int(lk["cohort_year"])
            if yr < 2023:
                continue
            key = (uni, yr)
            if key in have_t1_dest or key in done_keys or key in seen:
                continue
            seen.add(key)
            jobs.append({
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": rm.get("uni_tier", "Regional_Applied_Public"),
                "province": rm.get("province", ""),
                "cohort_year": yr,
                "url": lk["url"],
                "via": "k6_dxsbb_edu",
            })

    print(f"[K-6 FETCH] Direct .edu.cn jobs to fetch: {len(jobs)}", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    stats = Counter()
    done = 0
    with FETCHED_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            futs = {ex.submit(fetch_upgraded_one, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    j = futs[fut]
                    rec = {"group": j["group"], "uni_name_cn": j["uni_name_cn"], "cohort_year": j["cohort_year"], "status": f"exc:{type(e).__name__}", "metrics": {}}
                stats[rec["status"]] += 1
                fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 40 == 0 or done == len(jobs):
                    print(
                        f"  [K-6 FETCH {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | "
                        f"pdf_ok={stats['pdf_ok']} html_ok={stats['html_ok']} docx_ok={stats['docx_ok']} "
                        f"imggallery={stats['pdf_imggallery']} scanned={stats['pdf_scanned']} no_dest={stats['pdf_no_dest']}",
                        flush=True,
                    )
    print(f"[K-6 FETCH DONE in {time.time()-t0:.1f}s] {dict(stats.most_common(12))}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCHED_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    added = upgraded = enriched = 0
    by_yr = Counter()

    for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "html_ok"):
            continue
        m = o.get("metrics") or {}
        dr = m.get("dest_rate")
        if dr is None:
            continue
        fv = float(dr) / 100.0 if float(dr) > 1.0 else float(dr)
        if not (0.55 <= fv < 0.998):
            continue
        uni = o["uni_name_cn"].strip()
        yr = int(o["cohort_year"])
        mth = f"{'undergrad' if o['group']=='UG' else 'vocational'}_campaign_k6_{o.get('raw_format') or 'pdf'}"
        clean_m = {}
        for k, v in m.items():
            if v is None:
                continue
            if k in RATE_COLS:
                rv = float(v) / 100.0 if float(v) > 1.0 else float(v)
                if 0.0 <= rv <= 1.0:
                    clean_m[k] = round(rv, 4)
            else:
                clean_m[k] = v
        clean_m["dest_rate"] = round(fv, 4)

        ex_row = by_key.get((uni, yr))
        if ex_row is not None:
            if is_t1(ex_row.get("extraction_method", "")) and ex_row.get("dest_rate") is not None:
                continue
            was_t2 = not is_t1(ex_row.get("extraction_method", ""))
            for k, v in clean_m.items():
                if k == "dest_rate" or ex_row.get(k) is None or was_t2:
                    ex_row[k] = v
            ex_row["source_url"] = o.get("source_url", "")
            ex_row["sha256"] = o.get("sha256", "")
            ex_row["local_archive"] = o.get("local_archive", "")
            ex_row["raw_format"] = o.get("raw_format", "pdf")
            ex_row["raw_bytes"] = o.get("raw_bytes")
            ex_row["extraction_method"] = mth
            ex_row["audit_note"] = "campaign_k6_dxsbb_edu_primary"
            if was_t2:
                upgraded += 1
            else:
                enriched += 1
        else:
            by_key[(uni, yr)] = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": o.get("local_archive", ""),
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes"),
                "extraction_method": mth,
                "audit_note": "campaign_k6_dxsbb_edu_primary_new",
                **clean_m,
            }
            added += 1
        by_yr[yr] += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[K-6 MERGE DONE] added={added} | upgraded_T2={upgraded} | enriched_T1={enriched} | by_yr={dict(by_yr)} | Master={len(df)} | VOC_2425={len(voc_df)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["crawl_urls", "fetch", "merge"])
    args = ap.parse_args()
    if args.stage == "crawl_urls":
        return stage_crawl_urls()
    if args.stage == "fetch":
        return stage_fetch()
    return stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
