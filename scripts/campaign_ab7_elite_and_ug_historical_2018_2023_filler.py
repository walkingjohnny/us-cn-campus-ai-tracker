#!/usr/bin/env python3
"""
campaign_ab7_elite_and_ug_historical_2018_2023_filler.py
========================================================
Campaign AB7 (Round 7 of AB 10-Round Series):
Deep Longitudinal Pagination & Sibling-Column Historical Gap-Filler (`2018–2023`)
across ALL Elite-141 + Proven Regular Undergrad `.edu.cn` Portals!

Targets:
  - All Elite-141 & Regular UG universities that already have >=1 live Tier-1 `.edu.cn`
    URL in 2021–2025, yet are missing >=2 historical years in 2018–2023.
  - Paginates up to 6 pages (`list2.htm`..`list6.htm`, `下页`/`下一页`, `?page=2`) on
    derived parent columns + checks sibling `bkjxzlbg` / `jyzlbg` / `xxgk` pages.
  - Uses intact streaming download (with automatic truncation retry!) so zero 128KB cutoffs.
"""

from __future__ import annotations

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

import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_ab6_proven_portal_sibling_year_blitz import (
    BAD_KW,
    REPORT_KW,
    SKIP_HOSTS,
    UA,
    _derive_parent_seeds,
    _download_intact_fast,
)
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from campaign_z2_ug_xxgk_deep_pagination import save_and_parse_extended
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_ab" / "ab7"
FETCH_JSONL = OUT_DIR / "ab7_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "ab7_done_unis.txt"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"

NEXT_KW = ("下页", "下一页", "next", "»")


def _crawl_hist(
    uni: str,
    rinfo: dict[str, Any],
    seed_urls: list[str],
    missing_yrs: set[int],
    t1_dest: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    tier = rinfo.get("uni_tier", "Regular_Undergrad")
    prov = rinfo.get("province", "")
    root_dom = (rinfo.get("root_domain") or "").lower().strip()

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    found_yrs: set[int] = set()

    def _try_file(furl: str, hint: str, referer: str, yr_hint: int = 0) -> None:
        if furl in seen_files or any(b in hint for b in BAD_KW):
            return
        seen_files.add(furl)
        yr_pre = _infer_year(hint, furl) or yr_hint
        if yr_pre and (yr_pre not in missing_yrs or (uni, yr_pre) in t1_dest or yr_pre in found_yrs):
            return
        code, raw, fu = _download_intact_fast(sess, furl, referer)
        if code != 200 or not raw or len(raw) < 5000:
            return
        rec = save_and_parse_extended(
            uni, "UG", tier, prov, fu, raw, f"{uni} {yr_pre or ''} {hint}",
            t1_dest, UG_PDF_DIR, UG_DOC_DIR,
        )
        if rec:
            ry = int(rec["cohort_year"])
            if ry in missing_yrs and ry not in found_yrs:
                hits.append(rec)
                found_yrs.add(ry)

    def _scan_article(aurl: str, title: str, yr_hint: int) -> None:
        if aurl in seen_pages or len(seen_pages) > 32 or not (missing_yrs - found_yrs):
            return
        seen_pages.add(aurl)
        code, raw, _, fu = _http_get(sess, aurl, timeout=(6, 14))
        if code != 200 or not raw:
            return
        if raw[:4] == b"%PDF" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
            rec = save_and_parse_extended(
                uni, "UG", tier, prov, fu, raw, f"{uni} {yr_hint or ''} {title}",
                t1_dest, UG_PDF_DIR, UG_DOC_DIR,
            )
            if rec:
                ry = int(rec["cohort_year"])
                if ry in missing_yrs and ry not in found_yrs:
                    hits.append(rec)
                    found_yrs.add(ry)
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        for _, pu, plbl in _extract_hidden_binary_urls(html, fu):
            _try_file(pu, f"{plbl} {title}", fu, yr_hint)
        soup = BeautifulSoup(html, "html.parser")
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            txt = a.get_text(" ", strip=True)
            if not href or any(b in txt for b in BAD_KW):
                continue
            full = urllib.parse.urljoin(fu, href)
            if any(full.lower().endswith(e) for e in (".pdf", ".docx", ".doc", ".zip")) or "download" in full.lower():
                _try_file(full, f"{txt} {title}", fu, yr_hint)

    def _scan_list(start_url: str, depth: int = 0) -> None:
        cur = start_url
        navs: list[tuple[str, str]] = []
        for _pg in range(6 if depth > 0 else 4):
            if not cur or cur in seen_pages or len(seen_pages) > 36 or not (missing_yrs - found_yrs):
                break
            seen_pages.add(cur)
            code, raw, _, fu = _http_get(sess, cur, timeout=(6, 12))
            if code != 200 or not raw:
                break
            try:
                html = raw.decode("utf-8")
            except UnicodeDecodeError:
                html = raw.decode("gb18030", errors="ignore")
            soup = BeautifulSoup(html, "html.parser")
            next_u = None
            for a in soup.find_all("a", href=True):
                href = (a.get("href") or "").strip()
                txt = a.get_text(" ", strip=True)
                if not href or href.startswith(("#", "javascript:", "mailto:")):
                    continue
                full = urllib.parse.urljoin(fu, href)
                if root_dom and root_dom not in urllib.parse.urlparse(full).netloc.lower():
                    continue
                if txt.lower() in NEXT_KW or any(nk == txt.strip() for nk in NEXT_KW):
                    if full not in seen_pages:
                        next_u = full
                    continue
                if any(b in txt for b in BAD_KW):
                    continue
                low = full.lower()
                if any(low.endswith(e) for e in (".pdf", ".docx", ".doc", ".zip")):
                    if any(k in txt for k in REPORT_KW):
                        yr_l = _infer_year(txt, full) or 0
                        if not yr_l or yr_l in missing_yrs:
                            _try_file(full, txt, fu, yr_l)
                elif any(k in txt for k in REPORT_KW):
                    yr_l = _infer_year(txt, full) or 0
                    if yr_l in missing_yrs and yr_l not in found_yrs:
                        _scan_article(full, txt, yr_l)
                    elif depth == 0 and not yr_l and len(txt) <= 22:
                        navs.append((full, txt))
                elif depth == 0 and any(k in txt for k in ("本科教学质量", "教学质量", "就业质量", "质量报告", "质量年报")) and len(txt) <= 22:
                    navs.append((full, txt))
            cur = next_u
        if depth == 0 and (missing_yrs - found_yrs):
            for nurl, _ in navs[:4]:
                if not (missing_yrs - found_yrs):
                    break
                _scan_list(nurl, depth=1)

    for s in seed_urls[:3]:
        if not (missing_yrs - found_yrs):
            break
        _scan_list(s, depth=0)

    return hits


def main() -> None:
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_DOC_DIR.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    proven_urls: dict[str, list[str]] = {}
    for r in panel:
        u = r["uni_name_cn"]
        if u not in reg_map or reg_map[u].get("level") != "本科":
            continue
        if is_t1(r.get("extraction_method", "")):
            src = (r.get("source_url") or "").strip()
            if src.startswith("http") and "tech.net.cn" not in src.lower():
                proven_urls.setdefault(u, []).append(src)

    # Prioritize Elite-141 first, then public UG with >=2 missing 2018-2023 cells
    tasks: list[tuple[int, str, dict, list[str], set[int]]] = []
    for u, urls in proven_urls.items():
        if u in done_unis:
            continue
        rinfo = reg_map[u]
        miss = {y for y in range(2018, 2024) if (u, y) not in t1_dest}
        if len(miss) < 1:
            continue
        seeds = _derive_parent_seeds(urls)
        if not seeds:
            continue
        tags = str(rinfo.get("double_first_class_tags", ""))
        is_elite = any(k in tags for k in ("985", "211", "双一流"))
        prio = (0 if is_elite else 1, -len(miss))
        tasks.append((prio[0] * 100 + prio[1], u, rinfo, seeds, miss))

    tasks.sort(key=lambda x: x[0])
    tasks = tasks[:450]
    print(f"[AB7 ELITE+UG HISTORICAL 2018-2023 FILLER] Crawling {len(tasks)} proven UG portals...", flush=True)

    lock = threading.Lock()
    stats: Counter[str] = Counter()
    done_cnt = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        futs = {ex.submit(_crawl_hist, u, rinfo, seeds, miss, t1_dest): u for _, u, rinfo, seeds, miss in tasks}
        for f in concurrent.futures.as_completed(futs):
            u = futs[f]
            try:
                recs = f.result()
            except Exception:
                recs = []
            with lock:
                done_cnt += 1
                with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
                    fd.write(u + "\n")
                if recs:
                    with FETCH_JSONL.open("a", encoding="utf-8") as fw:
                        for rec in recs:
                            fw.write(json.dumps(rec, ensure_ascii=False) + "\n")
                            stats[rec.get("status", "?")] += 1
                            m = rec.get("metrics") or {}
                            print(
                                f"  [AB7-HIT] {rec['uni_name_cn']} {rec['cohort_year']} | "
                                f"{rec['status']} | dest={m.get('dest_rate')} | {rec.get('source_url', '')[-55:]}",
                                flush=True,
                            )
                if done_cnt % 50 == 0 or done_cnt == len(tasks):
                    print(
                        f"  [AB7 PROG] {done_cnt}/{len(tasks)} | elapsed={time.time() - t0:.0f}s | stats={dict(stats)}",
                        flush=True,
                    )

    print(f"[AB7 COMPLETE in {time.time() - t0:.1f}s] stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
