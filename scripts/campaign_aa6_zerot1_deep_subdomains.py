#!/usr/bin/env python3
"""
campaign_aa6_zerot1_deep_subdomains.py
======================================
Campaign AA6: Deep 28-Subdomain Blitz across ALL 254 Zero-T1 MOE Universities
(187 Zero-T1 Regular UG + 67 Zero-T1 Vocational).

Uses fast parallel DNS pre-filtering (`socket.getaddrinfo`, 96 workers) across 28
institutional subdomain prefixes, then crawls ONLY live subdomains with multi-CMS
link discovery + VSB PDF/image-gallery + legacy `.doc`/`.docx`/`.zip` extraction.
"""

from __future__ import annotations

import concurrent.futures
import json
import pathlib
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

OUT_DIR = ROOT / "data" / "campaign_aa" / "aa6"
FETCH_JSONL = OUT_DIR / "aa6_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "aa6_done_unis.txt"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

ALL_PREFIXES = [
    "xxgk", "xxgkw", "gk", "xwgk", "gongkai", "jwc", "dean", "jiao",
    "pgzx", "jxpg", "zlpj", "zlgl", "zlglc", "zljk", "fzgh", "fzghc",
    "dddc", "improve", "xgb", "xsc", "jy", "jyw", "jyc", "jyzd",
    "career", "job", "zsjy", "zjc", "www",
]

GOOD_LINK_KW = (
    "本科教学质量报告", "教学质量报告", "就业质量", "质量年度报告",
    "质量年报", "质量报告", "去向落实", "就业报告",
)
NAV_KW = (
    "信息公开", "教学质量", "质量报告", "质量年报", "就业质量", "质量监控",
    "教学评估", "本科教学", "督导", "就业指导", "毕业生就业", "年报",
)
BAD_KW = (
    "企业年报", "企业参与", "参与高等职业教育", "股份有限公司", "有限公司",
    "信息公开工作年度报告", "信息公开年度报告", "信息公开工作报告",
    "部门预算", "部门决算", "招生章程", "编制工作", "工作要点",
    "审计报告", "艺术教育", "体育工作", "债券", "管理办法", "实施办法",
)


def _dns_check(host: str) -> str | None:
    try:
        socket.getaddrinfo(host, 80, proto=socket.IPPROTO_TCP)
        return host
    except Exception:
        return None


def _crawl_uni(
    uni_row: dict[str, Any],
    live_hosts: list[str],
    t1_dest: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    uni = uni_row["uni_name_cn"]
    grp = "UG" if uni_row.get("level") == "本科" else "VOC"
    tier = uni_row.get("uni_tier", "Regular_Undergrad" if grp == "UG" else "Vocational")
    prov = uni_row.get("province", "")
    root_dom = (uni_row.get("root_domain") or "").lower().strip()
    if root_dom in SKIP_WAF_DOMAINS:
        return []

    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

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
        c, raw, _, fu = _http_get(sess, furl, timeout=(7, 25))
        if c != 200 or not raw or len(raw) < 5000:
            return
        rec = save_and_parse_extended(
            uni, grp, tier, prov, fu, raw, f"{uni} {hint}",
            t1_dest, pdf_dir, doc_dir,
        )
        if rec:
            hits.append(rec)
            found_years.add(int(rec["cohort_year"]))

    def _scan_page(url: str, depth: int) -> None:
        if url in seen_pages or depth > 2 or len(seen_pages) > 30:
            return
        seen_pages.add(url)
        c, raw, _, fu = _http_get(sess, url, timeout=(6, 12))
        if c != 200 or not raw:
            return
        if raw[:4] == b"%PDF" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
            rec = save_and_parse_extended(
                uni, grp, tier, prov, fu, raw, f"{uni}",
                t1_dest, pdf_dir, doc_dir,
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
            elif depth == 0 and any(k in txt for k in NAV_KW) and len(txt) <= 22:
                nav_links.append((1, full, txt))

        article_links.sort(key=lambda x: -x[0])
        for _, link, _ in article_links[:10]:
            if len(hits) >= 8:
                break
            _scan_page(link, depth + 1)

        if depth == 0 and len(hits) < 5:
            for _, link, _ in nav_links[:5]:
                _scan_page(link, depth + 1)

    for h in live_hosts[:10]:
        if len(hits) >= 8:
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
    for d in (UG_PDF_DIR, UG_DOC_DIR, VOC_PDF_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_any = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", ""))}
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    t1_unis = {u for u, _ in t1_any}

    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    targets = [
        r for r in reg
        if r.get("root_domain")
        and r["root_domain"].lower().strip() not in SKIP_WAF_DOMAINS
        and r["uni_name_cn"] not in t1_unis
        and r["uni_name_cn"] not in done_unis
    ]
    print(f"[AA6 ZERO-T1 DEEP SUBDOMAINS] {len(targets)} Zero-T1 colleges; running DNS pre-filter across {len(ALL_PREFIXES)} prefixes...", flush=True)

    host_to_uni: dict[str, str] = {}
    cand_hosts: list[str] = []
    for r in targets:
        dom = r["root_domain"].lower().strip()
        for p in ALL_PREFIXES:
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
    total_live = sum(len(v) for v in uni_live_hosts.values())
    print(
        f"[AA6 DNS DONE in {time.time() - t_dns:.1f}s] {total_live} LIVE hosts across {len(live_targets)}/{len(targets)} Zero-T1 colleges!",
        flush=True,
    )

    no_live = [r["uni_name_cn"] for r in targets if r["uni_name_cn"] not in uni_live_hosts]
    if no_live:
        with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
            for u in no_live:
                fd.write(u + "\n")

    lock = threading.Lock()
    stats: Counter[str] = Counter()
    done_cnt = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        futs = {
            ex.submit(_crawl_uni, r, uni_live_hosts[r["uni_name_cn"]], t1_dest): r["uni_name_cn"]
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
                                f"  [AA6-HIT] {rec['uni_name_cn']} ({rec['group']}) {rec['cohort_year']} | "
                                f"{rec['status']} | dest={rec.get('dest_rate')} | {rec.get('pdf_url', '')[-55:]}",
                                flush=True,
                            )
                if done_cnt % 30 == 0 or done_cnt == len(live_targets):
                    print(
                        f"  [AA6 PROG] {done_cnt}/{len(live_targets)} live Zero-T1 | "
                        f"elapsed={time.time() - t0:.0f}s | stats={dict(stats)}",
                        flush=True,
                    )

    print(f"[AA6 COMPLETE in {time.time() - t0:.1f}s] stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
