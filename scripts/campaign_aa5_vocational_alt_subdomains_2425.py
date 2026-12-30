#!/usr/bin/env python3
"""
campaign_aa5_vocational_alt_subdomains_2425.py
==============================================
Campaign AA5: High-Yield Alt-Subdomain Blitz across ALL ~1,186 Vocational Colleges
missing 2024 or 2025 Tier-1 dest_rate.

Strategy:
  1. Fast parallel DNS pre-filter (`socket.getaddrinfo`, 64 workers) across 20 previously
     unprobed vocational subdomain prefixes (`improve.`, `gongkai.`, `fzgh.`, `fzghc.`,
     `zlgl.`, `zlglc.`, `zljk.`, `zlpj.`, `dddc.`, `ddb.`, `pjb.`, `pgzx.`, `jxpg.`,
     `jxzl.`, `jxzlkzzx.`, `xxgkw.`, `xwgk.`, `dwzwgk.`, `jyzd.`, `zsjy.`) — discovers
     ALL live subdomains in ~15 seconds without wasting HTTP timeouts on NXDOMAINs!
  2. Crawl ONLY live alt-subdomains (24 workers) for 2024-2025 (and any missing 2018-2026)
     official quality & employment reports (PDF/DOC/DOCX/ZIP), with strict enterprise/
     non-report rejection and DONE_UNIS_TXT resume.
"""

from __future__ import annotations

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

import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls as _extract_vsb_pdf_urls
from campaign_z2_ug_xxgk_deep_pagination import save_and_parse_extended, SKIP_WAF_DOMAINS
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_aa" / "aa5"
FETCH_JSONL = OUT_DIR / "aa5_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "aa5_done_unis.txt"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

ALT_PREFIXES = [
    "improve", "gongkai", "fzgh", "fzghc", "zlgl", "zlglc", "zljk", "zlpj",
    "dddc", "ddb", "pjb", "pgzx", "jxpg", "jxzl", "jxzlkzzx", "xxgkw",
    "xwgk", "dwzwgk", "jyzd", "zsjy",
]

GOOD_LINK_KW = (
    "质量报告", "质量年报", "质量年度报告", "就业质量", "教学质量",
    "高等职业教育质量", "职业教育质量", "去向落实",
)
NAV_KW = (
    "质量报告", "质量年报", "信息公开", "教学质量", "质量监控", "督导",
    "就业质量", "年报", "报告", "评估", "发展规划",
)
BAD_KW = (
    "企业年报", "企业参与", "参与高等职业教育", "股份有限公司", "有限公司",
    "信息公开工作年度报告", "信息公开年度报告", "信息公开工作报告",
    "部门预算", "部门决算", "招生章程", "通知", "编制工作", "工作要点",
    "审计报告", "艺术教育", "体育工作", "债券", "管理办法", "实施办法",
)


def _dns_check(host: str) -> str | None:
    try:
        socket.getaddrinfo(host, 80, proto=socket.IPPROTO_TCP)
        return host
    except Exception:
        return None


def _crawl_uni_hosts(
    uni_row: dict[str, Any],
    live_hosts: list[str],
    t1_dest: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    uni = uni_row["uni_name_cn"]
    tier = uni_row.get("uni_tier", "Vocational")
    prov = uni_row.get("province", "")
    root_dom = (uni_row.get("root_domain") or "").lower().strip()
    if root_dom in SKIP_WAF_DOMAINS:
        return []

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    found_years: set[int] = set()

    def _try_file(furl: str, hint: str) -> None:
        if furl in seen_files or any(b in hint for b in BAD_KW):
            return
        seen_files.add(furl)
        yr_pre = _infer_year(hint, furl)
        if yr_pre and ((uni, yr_pre) in t1_dest or yr_pre in found_years):
            return
        c, raw, _, fu = _http_get(sess, furl, timeout=(7, 22))
        if c != 200 or not raw or len(raw) < 5000:
            return
        rec = save_and_parse_extended(
            uni, "VOC", tier, prov, fu, raw, f"{uni} {hint}",
            t1_dest, VOC_PDF_DIR, VOC_DOC_DIR,
        )
        if rec:
            hits.append(rec)
            found_years.add(int(rec["cohort_year"]))

    def _scan_page(url: str, depth: int) -> None:
        if url in seen_pages or depth > 2 or len(seen_pages) > 22:
            return
        seen_pages.add(url)
        c, raw, _, fu = _http_get(sess, url, timeout=(6, 12))
        if c != 200 or not raw:
            return
        if raw[:4] == b"%PDF" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
            rec = save_and_parse_extended(
                uni, "VOC", tier, prov, fu, raw, f"{uni}",
                t1_dest, VOC_PDF_DIR, VOC_DOC_DIR,
            )
            if rec:
                hits.append(rec)
                found_years.add(int(rec["cohort_year"]))
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        ptitle = soup.title.get_text(" ", strip=True) if soup.title else ""

        # Check embedded VSB PDFs when page looks like a report article
        if depth >= 1 or any(k in ptitle for k in GOOD_LINK_KW):
            for _, pu, plbl in _extract_vsb_pdf_urls(html, fu):
                _try_file(pu, f"{plbl} {ptitle}")

        article_links: list[tuple[int, str, str]] = []
        nav_links: list[tuple[int, str, str]] = []

        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            txt = a.get_text(" ", strip=True)
            if not href or href.startswith(("#", "javascript:", "mailto:")):
                continue
            if any(b in txt for b in BAD_KW):
                continue
            full = urllib.parse.urljoin(fu, href)
            low = full.lower()
            if root_dom and root_dom not in urllib.parse.urlparse(full).netloc.lower():
                continue
            if any(low.endswith(ext) for ext in (".pdf", ".docx", ".doc", ".zip")):
                if any(k in txt for k in GOOD_LINK_KW) or any(k in ptitle for k in GOOD_LINK_KW):
                    _try_file(full, f"{txt} {ptitle}")
                continue
            if any(k in txt for k in GOOD_LINK_KW):
                yr = _infer_year(txt, full) or 0
                if yr and ((uni, yr) in t1_dest or yr in found_years):
                    continue
                prio = 3 if yr in (2025, 2024, 2026) else (2 if yr >= 2018 else 1)
                article_links.append((prio, full, txt))
            elif depth == 0 and any(k in txt for k in NAV_KW) and len(txt) <= 20:
                nav_links.append((1, full, txt))

        article_links.sort(key=lambda x: -x[0])
        for _, link, _ in article_links[:8]:
            if len(hits) >= 6:
                break
            _scan_page(link, depth + 1)

        if depth == 0 and len(hits) < 4:
            for _, link, _ in nav_links[:4]:
                _scan_page(link, depth + 1)

    for h in live_hosts[:6]:
        if len(hits) >= 6:
            break
        for scheme in ("https", "http"):
            base = f"{scheme}://{h}/"
            c, raw, _, fu = _http_get(sess, base, timeout=(5, 10))
            if c == 200 and raw and len(raw) > 300:
                _scan_page(fu, 0)
                break

    return hits


def main() -> None:
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_DOC_DIR.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    targets = [
        r for r in reg
        if r.get("level") == "专科"
        and r.get("root_domain")
        and r["root_domain"].lower().strip() not in SKIP_WAF_DOMAINS
        and r["uni_name_cn"] not in done_unis
        and ((r["uni_name_cn"], 2024) not in t1_dest or (r["uni_name_cn"], 2025) not in t1_dest)
    ]
    print(f"[AA5 VOC ALT-SUBDOMAINS] {len(targets)} vocational colleges missing 2024/2025; running fast DNS pre-filter across {len(ALT_PREFIXES)} prefixes...", flush=True)

    # Phase 1: Fast parallel DNS pre-filter
    host_to_uni: dict[str, str] = {}
    cand_hosts: list[str] = []
    for r in targets:
        dom = r["root_domain"].lower().strip()
        for p in ALT_PREFIXES:
            h = f"{p}.{dom}"
            host_to_uni[h] = r["uni_name_cn"]
            cand_hosts.append(h)

    socket.setdefaulttimeout(2.0)
    uni_live_hosts: dict[str, list[str]] = {}
    t_dns = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=96) as ex:
        for res in ex.map(_dns_check, cand_hosts):
            if res:
                u = host_to_uni[res]
                uni_live_hosts.setdefault(u, []).append(res)

    live_targets = [r for r in targets if r["uni_name_cn"] in uni_live_hosts]
    total_live_hosts = sum(len(v) for v in uni_live_hosts.values())
    print(
        f"[AA5 DNS DONE in {time.time() - t_dns:.1f}s] {total_live_hosts} LIVE alt-subdomains "
        f"across {len(live_targets)}/{len(targets)} vocational colleges!",
        flush=True,
    )

    # Mark colleges with 0 live alt-subdomains as done immediately
    no_live = [r["uni_name_cn"] for r in targets if r["uni_name_cn"] not in uni_live_hosts]
    if no_live:
        with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
            for u in no_live:
                fd.write(u + "\n")

    # Phase 2: Crawl live alt-subdomains
    lock = threading.Lock()
    stats: Counter[str] = Counter()
    done_cnt = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        futs = {
            ex.submit(_crawl_uni_hosts, r, uni_live_hosts[r["uni_name_cn"]], t1_dest): r["uni_name_cn"]
            for r in live_targets
        }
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
                            print(
                                f"  [AA5-HIT] {rec['uni_name_cn']} {rec['cohort_year']} | "
                                f"{rec['status']} | dest={rec.get('dest_rate')} | {rec.get('pdf_url', '')[-55:]}",
                                flush=True,
                            )
                if done_cnt % 50 == 0 or done_cnt == len(live_targets):
                    print(
                        f"  [AA5 PROG] {done_cnt}/{len(live_targets)} live unis | "
                        f"elapsed={time.time() - t0:.0f}s | stats={dict(stats)}",
                        flush=True,
                    )

    print(f"[AA5 COMPLETE in {time.time() - t0:.1f}s] stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
