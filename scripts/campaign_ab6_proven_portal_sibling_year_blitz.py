#!/usr/bin/env python3
"""
campaign_ab6_proven_portal_sibling_year_blitz.py
================================================
Campaign AB6 (Round 6 of AB 10-Round Series):
Laser-guided Sibling-Year 2024 <-> 2025 Refresh on ALL Proven Official `.edu.cn` Portals!

Why this is ultra-high-yield:
  - ~430 Regular UG universities ALREADY gave us a verified Tier-1 2023/2024 PDF from an
    active `.edu.cn` column, yet are still missing `2025` (`2024-2025学年本科教学质量报告`
    or `2025届毕业生就业质量报告`, many published in Dec 2025 - Dec 2026!).
  - ~500 Vocational colleges gave us `2024` without `2025` OR `2025` without `2024`!
  - Derives exact CMS parent list URLs (`/info/1056/..` -> `/xxgk/..`, `/c1234a567/page.htm`
    -> `/1234/list.htm`, `/art/..._16434_...` -> `/col/col16434/index.html`, parent dir, host root)
    and crawls ONLY missing 2024/2025/2026 reports with intact streaming PDF downloads +
    VSB gallery assembly + strict enterprise/non-report filtering.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import io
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
from PIL import Image

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from campaign_z2_ug_xxgk_deep_pagination import save_and_parse_extended, SKIP_WAF_DOMAINS
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_ab" / "ab6"
FETCH_JSONL = OUT_DIR / "ab6_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "ab6_done_unis.txt"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SKIP_HOSTS = set(SKIP_WAF_DOMAINS) | {"ecnu.edu.cn", "ujs.edu.cn", "ecust.edu.cn", "zstu.edu.cn", "tech.net.cn", "jw.beijing.gov.cn", "edu.shandong.gov.cn"}

GOOD_KW = (
    "2025", "2024-2025", "2024—2025", "2025年度", "2025届", "2024年度", "2024届",
    "质量报告", "质量年报", "质量年度报告", "就业质量", "本科教学质量报告",
)
REPORT_KW = (
    "质量报告", "质量年报", "质量年度报告", "就业质量", "本科教学质量", "教学质量报告",
)
BAD_KW = (
    "企业年报", "企业参与", "参与高等职业教育", "股份有限公司", "有限公司",
    "中等职业教育", "中职", "信息公开工作年度报告", "信息公开年度报告", "信息公开工作报告",
    "部门预算", "部门决算", "单位预算", "单位决算", "招生章程", "编制工作", "工作要点",
    "审计报告", "艺术教育", "体育工作", "债券", "管理办法", "实施办法", "督评简报",
    "巴黎卓越", "硕士项目", "珠海校区", "样表", "模板", "样式", "通知",
)


def _derive_parent_seeds(urls: list[str]) -> list[str]:
    seeds: list[str] = []
    seen: set[str] = set()

    def _add(u: str) -> None:
        if u and u not in seen:
            seen.add(u)
            seeds.append(u)

    for u in urls:
        if not u or not u.startswith("http"):
            continue
        p = urllib.parse.urlparse(u)
        host = p.netloc.lower()
        if any(sh in host for sh in SKIP_HOSTS):
            continue
        base = f"{p.scheme}://{p.netloc}"
        path = p.path or "/"

        # Sudy/Webplus: /2024/1218/c1234a56789/page.htm -> /1234/list.htm
        m_c = re.search(r"/c(\d+)a\d+/page\.htm", path, re.I)
        if m_c:
            _add(f"{base}/{m_c.group(1)}/list.htm")
        # Sudy hex: /xx/yy/c1234a5678/page.htm
        # JCMS: /art/2025/1/2/art_16434_999.html -> /col/col16434/index.html
        m_art = re.search(r"/art_(\d+)_\d+\.htm", path, re.I)
        if m_art:
            _add(f"{base}/col/col{m_art.group(1)}/index.html")
        # VSB list page directly
        if path.endswith((".htm", ".html", ".jhtml")) and any(k in path.lower() for k in ("list", "index", "zlnb", "zlbg", "jyzl", "bkjx")):
            _add(u)
        # Parent directory if not a binary/upload path
        if not any(k in path.lower() for k in ("/__local/", "/_upload/", "/upload", "/download", "/attachment", "/virtual_attach", "/info/")):
            parent = path.rsplit("/", 1)[0] + "/"
            if len(parent) > 1:
                _add(f"{base}{parent}")
        # Always include host root for xxgk/jwc/pgzx/fzgh subdomains
        if any(sub in host for sub in ("xxgk", "gk.", "gongkai", "jwc.", "pgzx", "zlgl", "zlpj", "fzgh", "jy.", "career.", "job.")):
            _add(f"{base}/")

    return seeds[:5]


def _download_intact_fast(sess: requests.Session, url: str, referer: str = "") -> tuple[int, bytes, str]:
    try:
        hdrs = {"User-Agent": UA}
        if referer:
            hdrs["Referer"] = referer
        r = sess.get(url, headers=hdrs, timeout=(8, 40), verify=False, allow_redirects=True)
        raw = r.content
        if r.status_code == 200 and raw[:4] == b"%PDF" and b"%%EOF" not in raw[-4096:]:
            # One clean retry with longer timeout if truncated!
            r2 = sess.get(url, headers=hdrs, timeout=(10, 75), verify=False, allow_redirects=True)
            if r2.status_code == 200 and len(r2.content) > len(raw):
                raw = r2.content
        return r.status_code, raw, r.url
    except Exception:
        return 0, b"", url


def _crawl_uni(
    uni: str,
    grp: str,
    rinfo: dict[str, Any],
    seed_urls: list[str],
    missing_yrs: set[int],
    t1_dest: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    tier = rinfo.get("uni_tier", "Regular_Undergrad" if grp == "UG" else "Vocational")
    prov = rinfo.get("province", "")
    root_dom = (rinfo.get("root_domain") or "").lower().strip()
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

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
            uni, grp, tier, prov, fu, raw, f"{uni} {yr_pre or ''} {hint}",
            t1_dest, pdf_dir, doc_dir,
        )
        if rec:
            ry = int(rec["cohort_year"])
            if ry in missing_yrs and ry not in found_yrs:
                hits.append(rec)
                found_yrs.add(ry)

    def _scan_page(url: str, depth: int, hint_title: str = "") -> None:
        if url in seen_pages or depth > 2 or len(seen_pages) > 16 or not (missing_yrs - found_yrs):
            return
        seen_pages.add(url)
        code, raw, _, fu = _http_get(sess, url, timeout=(6, 14))
        if code != 200 or not raw:
            return
        if raw[:4] == b"%PDF" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
            rec = save_and_parse_extended(
                uni, grp, tier, prov, fu, raw, f"{uni} {hint_title}",
                t1_dest, pdf_dir, doc_dir,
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
        soup = BeautifulSoup(html, "html.parser")
        ptitle = (soup.title.get_text(" ", strip=True) if soup.title else "") + " " + hint_title
        yr_page = _infer_year(ptitle, fu) or 0

        if depth >= 1 or any(k in ptitle for k in REPORT_KW):
            for _, pu, plbl in _extract_hidden_binary_urls(html, fu):
                _try_file(pu, f"{plbl} {ptitle}", fu, yr_page)

        articles: list[tuple[int, str, str]] = []
        navs: list[tuple[str, str]] = []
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
                if any(k in txt for k in REPORT_KW) or any(k in ptitle for k in REPORT_KW):
                    _try_file(full, f"{txt} {ptitle}", fu, yr_page)
                continue
            if any(k in txt for k in REPORT_KW):
                yr_l = _infer_year(txt, full) or 0
                if yr_l and yr_l not in missing_yrs:
                    continue
                prio = 4 if yr_l in (2025, 2024) else 2
                articles.append((prio, full, txt))
            elif depth == 0 and any(k in txt for k in ("教学质量", "质量报告", "质量年报", "就业质量", "信息公开")) and len(txt) <= 22:
                navs.append((full, txt))

        articles.sort(key=lambda x: -x[0])
        for _, link, txt in articles[:6]:
            if not (missing_yrs - found_yrs):
                break
            _scan_page(link, depth + 1, txt)

        if depth == 0 and (missing_yrs - found_yrs):
            for link, txt in navs[:3]:
                _scan_page(link, depth + 1, txt)

    for s in seed_urls:
        if not (missing_yrs - found_yrs):
            break
        _scan_page(s, 0)

    return hits


def main() -> None:
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for d in (UG_PDF_DIR, UG_DOC_DIR, VOC_PDF_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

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

    # Group proven Tier-1 source_urls from 2023-2025 per school
    proven_urls: dict[str, list[str]] = {}
    for r in panel:
        u = r["uni_name_cn"]
        y = int(r["cohort_year"])
        if y in (2023, 2024, 2025) and is_t1(r.get("extraction_method", "")):
            src = (r.get("source_url") or "").strip()
            if src.startswith("http") and "tech.net.cn" not in src.lower():
                proven_urls.setdefault(u, []).append(src)

    tasks: list[tuple[str, str, dict, list[str], set[int]]] = []
    for u, urls in proven_urls.items():
        if u in done_unis or u not in reg_map:
            continue
        rinfo = reg_map[u]
        grp = "UG" if rinfo.get("level") == "本科" else "VOC"
        miss = {y for y in (2024, 2025) if (u, y) not in t1_dest}
        if not miss:
            continue
        seeds = _derive_parent_seeds(urls)
        if seeds:
            tasks.append((u, grp, rinfo, seeds, miss))

    print(
        f"[AB6 PROVEN SIBLING-YEAR BLITZ] {len(tasks)} proven-portal universities "
        f"(UG={sum(1 for t in tasks if t[1]=='UG')}, VOC={sum(1 for t in tasks if t[1]=='VOC')}) missing 2024 or 2025!",
        flush=True,
    )

    lock = threading.Lock()
    stats: Counter[str] = Counter()
    done_cnt = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        futs = {ex.submit(_crawl_uni, *t, t1_dest): t[0] for t in tasks}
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
                                f"  [AB6-HIT] {rec['uni_name_cn']} ({rec['group']}) {rec['cohort_year']} | "
                                f"{rec['status']} | dest={m.get('dest_rate')} | {rec.get('source_url', '')[-55:]}",
                                flush=True,
                            )
                if done_cnt % 60 == 0 or done_cnt == len(tasks):
                    print(
                        f"  [AB6 PROG] {done_cnt}/{len(tasks)} | elapsed={time.time() - t0:.0f}s | stats={dict(stats)}",
                        flush=True,
                    )

    print(f"[AB6 COMPLETE in {time.time() - t0:.1f}s] stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
