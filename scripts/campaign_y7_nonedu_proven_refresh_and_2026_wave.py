#!/usr/bin/env python3
"""
campaign_y7_nonedu_proven_refresh_and_2026_wave.py
==================================================
Campaign Y7 (Round 7 of 10-Round Sweep):
  Refreshes ALL proven active OWN non-`.edu.cn` college portals (282+ unis on
  `.cn`, `.com`, `.net`, `.org.cn`, `*.jysd.com`, `shanghai.nyu.edu`, etc.)
  that were skipped by Y1 (which only crawled `.edu.cn`), specifically targeting
  missing 2024/2025/2026 official reports (and any missing 2018-2023 cells).
  Strictly primary sources only; skips third-party aggregators.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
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

from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_y" / "y7"
FETCH_JSONL = OUT_DIR / "y7_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

AGG_SKIP = (
    "tech.net.cn", "ncss.cn", "jiuye.net", "mp.weixin.qq.com", "faiusr.com",
    "jyb.cn", "eol.cn", "gaokao.cn", "bysjy.com.cn", "91job.org.cn",
    "hnbys.haedu.gov.cn", "gov.cn", "goworkla.cn",
)

REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "年度报告",
    "质量年度报告", "职业教育质量", "去向落实", "就业报告", "本科教学质量",
    "2025", "2026", "2024",
)
NAV_KW = (
    "信息公开", "教学质量", "质量报告", "就业质量", "质量年报", "年度报告",
    "质量保障", "教学评估", "教育教学", "人才培养", "通知公告", "招生就业",
)


def _derive_seeds(urls: list[str]) -> list[str]:
    seeds: list[str] = []
    seen: set[str] = set()
    for u in urls:
        try:
            p = urllib.parse.urlparse(u)
            if not p.scheme.startswith("http") or not p.netloc:
                continue
            origin = f"{p.scheme}://{p.netloc}"
            path = p.path or "/"
            low = path.lower()
            if not any(seg in low for seg in ("/__local/", "/_upload/", "/upload", "/files/", "/docs/", "/system/", "/attachment/", "/pdf/", "/static/", "/module/")):
                parent = path.rsplit("/", 1)[0] + "/"
                if len(parent) > 1 and not re.search(r"/\d{4}/\d{2,4}/$", parent):
                    cand = origin + parent
                    if cand not in seen:
                        seen.add(cand)
                        seeds.append(cand)
            if origin + "/" not in seen:
                seen.add(origin + "/")
                seeds.append(origin + "/")
        except Exception:
            continue
    return seeds[:4]


def _crawl_nonedu_one(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    seeds: list[str],
    t1_dest_keys: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    t_start = time.time()

    def _try_file(furl: str, hint: str, pre_raw: bytes | None = None) -> None:
        if furl in seen_files or time.time() - t_start > 45:
            return
        seen_files.add(furl)
        raw = pre_raw
        final_url = furl
        if raw is None:
            code, raw, _, final_url = _http_get(sess, furl, timeout=(6, 16))
            if code != 200 or not raw:
                return
        res = y1mod._save_and_parse_missing(uni, grp, tier, prov, final_url, raw, hint, t1_dest_keys)
        if res:
            hits.append(res)
            if res.get("status") in ("pdf_ok", "docx_ok") and (res.get("metrics") or {}).get("dest_rate") is not None:
                t1_dest_keys.add((uni, int(res["cohort_year"])))

    def _visit(url: str, depth: int, base_host: str) -> None:
        if url in seen_pages or depth > 2 or time.time() - t_start > 45:
            return
        seen_pages.add(url)
        code, raw, ct, final_url = _http_get(sess, url, timeout=(6, 12))
        if code != 200 or not raw:
            return
        ct = (ct or "").lower()
        if raw[:5] == b"%PDF-" or raw[:4] == b"PK\x03\x04" or "pdf" in ct or "word" in ct:
            _try_file(final_url, final_url, pre_raw=raw)
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:160]

        for _item in _extract_hidden_binary_urls(html, final_url):
            hurl = _item[1] if isinstance(_item, tuple) else _item
            hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
            if not y1mod._is_bad_link(hurl, f"{title} {hhint}"):
                _try_file(hurl, f"{title} {hhint} {hurl}")

        next_pages: list[tuple[int, str]] = []
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
                continue
            txt = a.get_text(" ", strip=True)
            full = urllib.parse.urljoin(final_url, href)
            if y1mod._is_bad_link(full, txt):
                continue
            low_f = full.lower()
            is_bin = any(k in low_f for k in (".pdf", ".docx", ".doc", "downloadattach", "virtual_attach", "downfile", "download.jsp", "infofile_download"))
            if is_bin:
                if y1mod._is_good_report_hint(txt, full) or any(k in title for k in REPORT_KW[:10]) or depth >= 1:
                    _try_file(full, f"{title} {txt}")
            elif depth < 2:
                fhost = urllib.parse.urlparse(full).netloc.lower()
                if fhost != base_host and not fhost.endswith("." + ".".join(base_host.split(".")[-2:])):
                    continue
                if any(k in txt for k in REPORT_KW[:10]) or any(k in low_f for k in ("zlbg", "zlnb", "jyzl", "bkjxzl")):
                    next_pages.append((0, full))
                elif depth == 0 and any(k in txt for k in NAV_KW):
                    next_pages.append((1, full))

        next_pages.sort(key=lambda x: x[0])
        for _, nu in next_pages[:14]:
            _visit(nu, depth + 1, base_host)

    for su in seeds:
        if time.time() - t_start > 45:
            break
        bh = urllib.parse.urlparse(su).netloc.lower()
        _visit(su, 0, bh)
    return hits


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    y1mod.UG_PDF_DIR = UG_PDF_DIR
    y1mod.VOC_PDF_DIR = VOC_PDF_DIR
    y1mod.UG_DOC_DIR = UG_DOC_DIR
    y1mod.VOC_DOC_DIR = VOC_DOC_DIR

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    t1_dest_keys: set[tuple[str, int]] = set()
    own_urls: dict[str, list[str]] = {}
    for r in panel:
        if not is_t1(r.get("extraction_method", "")):
            continue
        u = r["uni_name_cn"]
        yr = int(r["cohort_year"])
        if r.get("dest_rate") is not None:
            t1_dest_keys.add((u, yr))
        src = str(r.get("source_url", "") or "")
        if not src.startswith("http"):
            continue
        host = urllib.parse.urlparse(src).netloc.lower()
        if not host or ".edu.cn" in host or any(a in host for a in AGG_SKIP):
            continue
        own_urls.setdefault(u, []).append(src)

    targets: list[tuple[str, str, str, str, list[str]]] = []
    for u, urls in own_urls.items():
        if not any((u, y) not in t1_dest_keys for y in (2024, 2025, 2026)):
            continue
        info = reg.get(u, {})
        grp = "UG" if info.get("level") == "本科" else "VOC"
        tier = info.get("uni_tier", "普通本科" if grp == "UG" else "高职专科")
        prov = info.get("province", "")
        seeds = _derive_seeds(urls)
        if seeds:
            targets.append((u, grp, tier, prov, seeds))

    print(f"[Y7 NON-EDU PROVEN] Refreshing {len(targets)} proven non-.edu.cn college portals (28 threads)...", flush=True)
    t0 = time.time()
    stats = Counter()
    all_rows: list[dict[str, Any]] = []
    seen_shas: set[str] = set()
    lock = threading.Lock()
    done = 0

    def _run_one(item: tuple[str, str, str, str, list[str]]) -> list[dict[str, Any]]:
        u, grp, tier, prov, seeds = item
        return _crawl_nonedu_one(u, grp, tier, prov, seeds, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=28) as ex:
        futs = {ex.submit(_run_one, it): it for it in targets}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                rows = fut.result()
            except Exception:
                rows = []
            with lock:
                for row in rows:
                    sha = row.get("sha256", "")
                    if sha and sha in seen_shas:
                        continue
                    seen_shas.add(sha)
                    all_rows.append(row)
                    stats[row.get("status", "other")] += 1
                    print(
                        f"  [Y7-HIT] {row['uni_name_cn']} ({row['group']}) {row['cohort_year']} | "
                        f"{row['status']} | dest={(row.get('metrics') or {}).get('dest_rate')} | {row['source_url'][:85]}",
                        flush=True,
                    )
                if done % 50 == 0 or done == len(targets):
                    print(f"  [Y7 {done}/{len(targets)} in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)

    with FETCH_JSONL.open("w", encoding="utf-8") as f:
        for row in all_rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"[Y7 CRAWL DONE in {time.time()-t0:.1f}s] artifacts={len(all_rows)} stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Y7 MERGE] Missing y7_fetched.jsonl", flush=True)
        return 1
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ)
    voc_keys = {(str(r["uni_name_cn"]), int(r["cohort_year"])) for _, r in voc_df.iterrows()}

    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    by_gy = Counter()
    new_voc_rows: list[dict[str, Any]] = []

    for ln in FETCH_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_y7_{o.get('raw_format','pdf')}"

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
                "audit_note": f"Y7_nonedu_proven_refresh: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"Y7_nonedu_proven_refresh: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Y7_official_report_meta_no_headline_dest",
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
        f"[Y7 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    return stage_crawl() if args.stage == "crawl" else stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
