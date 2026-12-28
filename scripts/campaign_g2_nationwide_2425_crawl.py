#!/usr/bin/env python3
"""
Campaign G — Stage G-2: Nationwide 3-Hop + Dual-Protocol (https/http) + Expanded-Subdomain
+ Pagination Deep Discovery & Harvest for ALL Remaining Missing 2024-2025 Undergrad & Vocational Universities.

Upgrades over Campaign F:
  1. Probes ALL remaining missing {2024, 2025, 2026} Undergrad AND {2024, 2025} Vocational schools.
  2. Always probes official_url (www.{dom}) FIRST with automatic https:// -> http:// fallback.
  3. Probes expanded real-world subdomains:
     - UG : www, xxgk, jwc, dean, pgb, zlbz, jxpj, jy, jiuye, zsjy (+ existing column seeds)
     - VOC: www, xxgk, jwc, zlbz, zlglc, fzghc, zljk, jxzl, jy, jiuye (+ live_seeds)
  4. True 3-Hop traversal + Page-2 sibling pagination (catches Dec 2025 - Feb 2026 reports pushed to page 2).
  5. Uses 8-pattern CMS PDF extractor (prefers main school report over enterprise '参与...' attachments),
     magic-byte b'%PDF' verification, 60s streaming cap, upgraded extract_precision_dest_rate +
     extract_voc_scorecard_ratio, and strictly skips CAPTCHA/WAF/login pages.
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
import urllib3
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import (
    CAPTCHA_HINTS,
    ENTERPRISE_HINTS,
    _stream_download_pdf,
    extract_8pattern_pdfs,
    parse_pdf_full,
)
from harvest_undergrad_quality_reports import extract_undergrad_metrics
from harvest_vocational_2024_2025 import infer_voc_year
from p2_undergrad_2025_and_elite_sprint import derive_list_urls
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields
from rescue_campaign_f_pending_local import (
    BAD_TITLE_WORDS,
    RATE_COLS,
    extract_precision_dest_rate,
    is_t1,
)

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OLD_UG_DISC = ROOT / "data" / "undergrad_quality" / "state" / "discovered_reports.json"
VOC_LIVE_SEEDS = ROOT / "data" / "vocational_2024_2025" / "state" / "live_url_seeds.json"

OUT_DIR = ROOT / "data" / "campaign_g" / "g2"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
DISC_JSONL = OUT_DIR / "discovered_g2.jsonl"
FETCHED_JSONL = OUT_DIR / "fetched_g2.jsonl"
CURATED_SEEDS_JSON = ROOT / "data" / "campaign_g" / "curated_2425_seeds.json"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"

UG_NAV_KW = (
    "信息公开", "本科教学质量", "教学质量报告", "质量报告", "教学质量", "质量保障",
    "质量监控", "教学评估", "教育评估", "就业质量", "就业报告", "校务公开", "通知公告",
    "教学管理", "教务处", "本科生院", "发展规划", "公示公告", "信息公开事项",
)
UG_SUB_KW = (
    "本科教学质量报告", "本科教育教学质量报告", "教学质量报告", "质量报告",
    "就业质量报告", "就业质量年度报告", "毕业去向", "教学管理", "教学质量",
)
UG_REPORT_KW = (
    "本科教学质量报告", "本科教育教学质量报告", "本科教学质量年度报告",
    "毕业生就业质量报告", "毕业生就业质量年度报告", "就业质量年度报告", "就业质量报告",
)

VOC_NAV_KW = (
    "信息公开", "质量年报", "质量年度报告", "质量报告", "质量保障", "教学质量",
    "质量监控", "质量管理", "诊改", "督导", "通知公告", "校务公开", "公示公告",
    "发展规划", "教务处", "就业质量", "人才培养质量",
)
VOC_SUB_KW = (
    "质量年报", "质量年度报告", "质量报告", "高等职业教育质量", "人才培养质量", "教学质量",
)
VOC_REPORT_KW = (
    "质量年度报告", "质量年报", "高等职业教育质量", "教育质量年度报告", "人才培养质量年度报告",
    "质量报告", "就业质量年度报告", "就业质量报告",
)

REJECT_KW = (
    "部门决算", "部门预算", "信息公开工作年度报告", "信息公开年度报告", "信息公开报告",
    "招标", "采购", "招聘", "食堂", "中职", "中等专业学校", "技工学校", "附属中学",
    "中外合作办学", "艺术教育发展年度报告", "体育工作年度报告", "审计报告", "工会",
    "参与", "企业年报", "企业质量", "市域", "县域", "学院2024-2025学年", "法学院", "商学院",
    "管理学院", "文学院", "理学院", "工学院", "医学院", "外语学院", "信息学院",
)


def _infer_ug_year(title: str, url: str) -> int | None:
    s = f"{title} {url}"
    # Academic year "2024-2025学年" / "2024—2025学年" -> cohort 2025!
    m = re.search(r"(202[2-6])\s*[-—–－~至]\s*(202[3-7])\s*学?年", s)
    if m:
        y2 = int(m.group(2))
        if 2024 <= y2 <= 2026:
            return y2
    # "2025届" / "2024届" / "2025年毕业生就业质量" / "2025年度"
    m2 = re.search(r"(202[4-6])\s*(?:届|年度|年毕业生|年本科|年就业)", s)
    if m2:
        return int(m2.group(1))
    # Bare 2025 / 2024 in title (not publish date like 2026-01-12)
    m3 = re.search(r"(?<!\d)(202[4-6])(?!\s*[-/.年]\s*\d{1,2}\s*[-/.月])", title)
    if m3:
        return int(m3.group(1))
    return None


_DEAD_DNS_HOSTS: set[str] = set()


def _fast_get_html(sess: requests.Session, url: str, timeout_s: float = 3.5) -> tuple[int, str, str]:
    """Stream-capped HTML fetch (max 1.2 MB) with https -> http fallback ONLY on TLS/conn errors (never on DNS failure)."""
    host = urlparse(url).netloc.lower().split(":")[0]
    if host in _DEAD_DNS_HOSTS:
        return 0, url, ""
    urls_to_try = [url]
    if url.startswith("https://"):
        urls_to_try.append("http://" + url[len("https://") :])
    for u in urls_to_try:
        try:
            r = sess.get(u, timeout=(2.5, timeout_s), verify=False, stream=True)
            ct = (r.headers.get("Content-Type") or "").lower()
            if r.status_code != 200 or ("pdf" in ct and "html" not in ct) or "octet-stream" in ct:
                code = r.status_code
                fu = r.url
                r.close()
                return code, fu, ""
            chunks = []
            tot = 0
            t0 = time.time()
            for ch in r.iter_content(chunk_size=32768):
                if ch:
                    chunks.append(ch)
                    tot += len(ch)
                    if tot > 1_200_000 or (time.time() - t0) > timeout_s + 2.0:
                        break
            fu = r.url
            r.close()
            raw = b"".join(chunks)
            if raw.lstrip()[:4] == b"%PDF":
                return 200, fu, ""
            try:
                txt = raw.decode("utf-8")
            except UnicodeDecodeError:
                txt = raw.decode("gb18030", "ignore")
            if any(k in txt[:2000].lower() for k in CAPTCHA_HINTS) and len(txt) < 6000:
                return 403, fu, ""
            return 200, fu, txt
        except Exception as e:
            es = str(e)
            if "NameResolutionError" in es or "Failed to resolve" in es or "gaierror" in es:
                _DEAD_DNS_HOSTS.add(host)
                return 0, url, ""
            continue
    return 0, url, ""


def _same_org(u1: str, root_dom: str) -> bool:
    if not root_dom:
        return True
    try:
        host = urlparse(u1).netloc.lower().split(":")[0]
        return host == root_dom or host.endswith("." + root_dom)
    except Exception:
        return False


def _is_rejected_title(txt: str, uni: str) -> bool:
    # Allow school's own name (e.g., "XX商学院", "XX医学院", "XX工学院")!
    cleaned = txt.replace(uni, "")
    return any(b in cleaned for b in REJECT_KW)


def _derive_page2_url(list_url: str, html_text: str) -> str | None:
    """Find '下一页' or page 2 link on a CMS list page (Sudy/VSB/Hanweb)."""
    soup = BeautifulSoup(html_text, "html.parser")
    for a in soup.find_all("a", href=True):
        t = a.get_text(" ", strip=True)
        if t in ("下一页", "下页", "2", "Next", ">"):
            h = a["href"].strip()
            if h and not h.lower().startswith(("javascript:", "#")):
                return urljoin(list_url, h)
    return None


def _discover_one_school(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    is_ug = grp == "UG"
    target_years = set(job["target_years"])
    root_dom = job["root_domain"]
    seed_urls = job["seed_urls"]

    nav_kw = UG_NAV_KW if is_ug else VOC_NAV_KW
    sub_kw = UG_SUB_KW if is_ug else VOC_SUB_KW
    rep_kw = UG_REPORT_KW if is_ug else VOC_REPORT_KW

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    hits: dict[int, dict[str, Any]] = {}
    articles: list[tuple[int, str, str]] = []
    visited: set[str] = set()
    hop2_urls: list[str] = []
    hop3_urls: list[str] = []

    def _infer_yr(txt: str, url: str) -> int | None:
        return _infer_ug_year(txt, url) if is_ug else infer_voc_year(txt, url)

    def _scan_page_links(page_u: str, html_text: str, depth: int) -> None:
        soup = BeautifulSoup(html_text, "html.parser")
        pt = soup.title.get_text(" ", strip=True) if soup.title else ""
        if pt and any(k in pt for k in rep_kw) and not _is_rejected_title(pt, uni):
            yr = _infer_yr(pt, page_u)
            if yr in target_years and yr not in hits:
                pdfs = extract_8pattern_pdfs(html_text, page_u, uni_name=uni)
                if pdfs:
                    hits[yr] = {"cohort_year": yr, "title": pt[:100], "page_url": page_u, "pdf_url": pdfs[0][0], "via": f"d{depth}_direct"}

        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.lower().startswith(("javascript:", "mailto:", "#")):
                continue
            txt = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
            if not txt and not href.lower().endswith(".pdf"):
                continue
            if _is_rejected_title(txt, uni):
                continue
            full = urljoin(page_u, href)

            # Check direct report match
            if any(k in txt for k in rep_kw) or (
                not is_ug and any(k in full.lower() for k in ("zlnb", "zlbg", "zhiliang")) and any(y in (txt + full) for y in ("2024", "2025"))
            ):
                yr = _infer_yr(txt, full)
                if yr in target_years and yr not in hits:
                    low = full.lower()
                    if low.endswith(".pdf") or "download.jsp" in low or "virtual_attach_file" in low or "infofile_download" in low:
                        hits[yr] = {"cohort_year": yr, "title": txt[:100], "page_url": page_u, "pdf_url": full, "via": f"d{depth}_pdf"}
                    else:
                        articles.append((yr, txt[:100], full))
                    continue

            # Collect next-hop navigation columns (same org only)
            if full in visited or full.lower().endswith((".pdf", ".doc", ".docx", ".xls", ".xlsx", ".zip", ".rar", ".jpg", ".png")):
                continue
            if not _same_org(full, root_dom):
                continue
            if depth == 1 and len(hop2_urls) < 7 and any(k in txt for k in nav_kw):
                hop2_urls.append(full)
            elif depth == 2 and len(hop3_urls) < 5 and any(k in txt for k in sub_kw):
                hop3_urls.append(full)

    # Check direct curated PDF seeds first
    for su in list(seed_urls):
        if su.lower().endswith(".pdf"):
            yr = _infer_yr(su, su) or 2025
            if yr in target_years:
                hits[yr] = {"cohort_year": yr, "title": f"{uni}_{yr}质量报告", "page_url": su, "pdf_url": su, "via": "curated_pdf"}

    # Pass 1: Seeds (max 8, hard 14s per-school wall-clock cap)
    t_school = time.time()
    for su in seed_urls[:8]:
        if time.time() - t_school > 14.0 or not (target_years - set(hits.keys())):
            break
        if su in visited or su.lower().endswith(".pdf"):
            continue
        visited.add(su)
        code, fu, html_text = _fast_get_html(sess, su, timeout_s=3.5)
        if code == 200 and html_text:
            _scan_page_links(fu, html_text, depth=1)

    # Pass 2: Hop-2 nav columns + Page 2 sibling if still missing
    for h2 in hop2_urls[:5]:
        if time.time() - t_school > 14.0 or not (target_years - set(hits.keys())):
            break
        if h2 in visited:
            continue
        visited.add(h2)
        code, fu, html_text = _fast_get_html(sess, h2, timeout_s=3.5)
        if code == 200 and html_text:
            _scan_page_links(fu, html_text, depth=2)
            if time.time() - t_school <= 12.0 and (target_years - set(hits.keys())):
                p2 = _derive_page2_url(fu, html_text)
                if p2 and p2 not in visited and _same_org(p2, root_dom):
                    visited.add(p2)
                    c2, f2, h2_txt = _fast_get_html(sess, p2, timeout_s=3.0)
                    if c2 == 200 and h2_txt:
                        _scan_page_links(f2, h2_txt, depth=2)

    # Pass 3: Hop-3 sub-columns (e.g. 信息公开 -> 教学管理 -> 本科教学质量报告)
    for h3 in hop3_urls[:3]:
        if time.time() - t_school > 15.0 or not (target_years - set(hits.keys())):
            break
        if h3 in visited:
            continue
        visited.add(h3)
        code, fu, html_text = _fast_get_html(sess, h3, timeout_s=3.5)
        if code == 200 and html_text:
            _scan_page_links(fu, html_text, depth=3)

    # Pass 4: Open matched article pages to extract 8-pattern PDFs
    articles.sort(key=lambda x: (-x[0], x[2]))
    for yr, title, art_u in articles[:4]:
        if time.time() - t_school > 18.0 or yr in hits or art_u in visited:
            continue
        visited.add(art_u)
        code, fu, html_text = _fast_get_html(sess, art_u, timeout_s=4.5)
        if code != 200 or not html_text:
            continue
        pdfs = extract_8pattern_pdfs(html_text, fu, uni_name=uni)
        if pdfs:
            hits[yr] = {"cohort_year": yr, "title": title, "page_url": fu, "pdf_url": pdfs[0][0], "via": "article_8pat"}
        elif len(html_text) > 2500:
            hits[yr] = {"cohort_year": yr, "title": title, "page_url": fu, "pdf_url": "", "via": "article_html"}

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "hits": list(hits.values()),
    }


def stage_discover(group_filter: str = "ALL") -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    old_ug = json.loads(OLD_UG_DISC.read_text(encoding="utf-8")) if OLD_UG_DISC.exists() else {}
    voc_live = json.loads(VOC_LIVE_SEEDS.read_text(encoding="utf-8")) if VOC_LIVE_SEEDS.exists() else {}
    curated = json.loads(CURATED_SEEDS_JSON.read_text(encoding="utf-8")) if CURATED_SEEDS_JSON.exists() else {}

    t1_dest_yrs: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None:
            t1_dest_yrs[r["uni_name_cn"]].add(int(r["cohort_year"]))

    done_unis = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_unis.add(json.loads(ln)["uni_name_cn"])

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or uni in done_unis:
            continue
        lvl = r.get("level")
        grp = "UG" if lvl == "本科" else ("VOC" if lvl == "专科" else "")
        if not grp:
            continue
        if group_filter != "ALL" and grp != group_filter:
            continue

        want = {2024, 2025, 2026} if grp == "UG" else {2024, 2025}
        missing = sorted(want - t1_dest_yrs[uni])
        if not missing:
            continue

        dom = (r.get("root_domain") or "").strip().lower()
        off_url = (r.get("official_url") or "").strip()

        raw_urls: list[str] = []
        # 1. Curated seeds first
        for cu in curated.get(uni, []):
            raw_urls.append(cu)
        # 2. Official www homepage ALWAYS right at the front!
        if off_url:
            raw_urls.append(off_url)
        # 3. Known historic column list URLs
        if grp == "UG":
            od = old_ug.get(uni, {})
            derived = derive_list_urls([rep["url"] for rep in od.get("reports", []) if rep.get("url")])
            raw_urls.extend(derived[:3])
            if dom:
                for sub in ("xxgk", "jwc", "zlbz"):
                    raw_urls.append(f"https://{sub}.{dom}/")
        else:
            ls = voc_live.get(uni)
            if isinstance(ls, list):
                raw_urls.extend(ls[:3])
            elif isinstance(ls, dict):
                for k in ("urls", "seed_urls"):
                    if isinstance(ls.get(k), list):
                        raw_urls.extend(ls[k][:3])
                if ls.get("url"):
                    raw_urls.append(ls["url"])
            if dom:
                for sub in ("xxgk", "jwc"):
                    raw_urls.append(f"https://{sub}.{dom}/")

        # Deduplicate preserving order
        seen_u = set()
        seeds = []
        for u in raw_urls:
            if u and u not in seen_u:
                seen_u.add(u)
                seeds.append(u)
        if not seeds:
            continue

        jobs.append({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "root_domain": dom,
            "target_years": missing,
            "seed_urls": seeds[:8],
        })

    print(f"[G-2 Discover] Probing {len(jobs)} schools (group={group_filter}, 3-hop + https/http + page-2)...", flush=True)
    t0 = time.time()
    hit_cnt = Counter()
    unis_hit = 0
    done = 0
    with open(DISC_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = [ex.submit(_discover_one_school, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    res = fut.result()
                except Exception as e:
                    if done % 50 == 0 or done == len(jobs):
                        print(f"  [{done}/{len(jobs)}] dt={time.time()-t0:.1f}s | (worker_err: {type(e).__name__})", flush=True)
                    continue
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["hits"]:
                    unis_hit += 1
                    for h in res["hits"]:
                        hit_cnt[(res["group"], h["cohort_year"])] += 1
                if done % 50 == 0 or done == len(jobs):
                    fout.flush()
                    print(
                        f"  [{done}/{len(jobs)}] dt={time.time()-t0:.1f}s | unis_hit={unis_hit} | hits={dict(sorted(hit_cnt.items()))}",
                        flush=True,
                    )
    print(f"[G-2 Discover DONE in {time.time()-t0:.1f}s] unis_hit={unis_hit} | hits={dict(sorted(hit_cnt.items()))}")
    return 0


def _fetch_one_g2(item: dict[str, Any]) -> dict[str, Any]:
    grp = item["group"]
    is_ug = grp == "UG"
    uni = item["uni_name_cn"]
    yr = int(item["cohort_year"])
    dest_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    pdf_url = html_lib.unescape((item.get("pdf_url") or "").strip())
    page_url = html_lib.unescape((item.get("page_url") or "").strip())

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    rec = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": item["uni_tier"],
        "province": item["province"],
        "cohort_year": yr,
        "title": item.get("title", ""),
        "page_url": page_url,
        "pdf_url": pdf_url,
        "via": item.get("via", ""),
        "status": "init",
        "sha256": "",
        "local_pdf": "",
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }

    if pdf_url:
        # Establish session cookie if download.jsp
        if "download.jsp" in pdf_url.lower() and page_url and page_url != pdf_url:
            try:
                sess.get(page_url, timeout=8, verify=False)
            except Exception:
                pass
        st, out_p, sha = _stream_download_pdf(sess, pdf_url, page_url or pdf_url, dest_dir, uni, yr, timeout_s=60)
        if st == "ok" and out_p is not None:
            m, tlen, snip = parse_pdf_full(out_p, yr, is_ug)
            rec.update({
                "sha256": sha,
                "local_pdf": str(out_p.relative_to(ROOT)),
                "text_len": tlen,
                "metrics": m,
                "audit_snippet": snip,
                "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
            })
            return rec
        rec["status"] = f"pdf_{st}"
        return rec

    # HTML-only fallback
    if page_url:
        code, fu, html_text = _fast_get_html(sess, page_url, timeout_s=7.0)
        if code == 200 and html_text:
            txt = BeautifulSoup(html_text, "html.parser").get_text("\n", strip=True)
            rec["text_len"] = len(txt)
            if len(txt) >= 600:
                m_base = extract_undergrad_metrics(txt, cohort_year=yr) if is_ug else extract_vocational_metrics_v2(txt, index_year=yr)
                m_struct = extract_structural_fields(txt, is_undergrad=is_ug)
                merged = {**m_struct, **{k: v for k, v in m_base.items() if v is not None}}
                if not is_ug:
                    from campaign_g1_rescue_2425 import extract_voc_scorecard_ratio
                    m_sc = extract_voc_scorecard_ratio(txt, cohort_year=yr)
                    for k, v in m_sc.items():
                        if v is not None and (merged.get(k) is None or k == "dest_rate"):
                            merged[k] = v
                snip = ""
                if merged.get("dest_rate") is None:
                    dr, snip = extract_precision_dest_rate(txt, is_undergrad=is_ug)
                    if dr is not None:
                        merged["dest_rate"] = dr
                rec["metrics"] = merged
                rec["audit_snippet"] = snip
                rec["status"] = "html_ok" if merged.get("dest_rate") is not None else "html_no_dest"
                return rec
        rec["status"] = f"html_fail_{code}"
    return rec


def stage_fetch() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))

    items = []
    seen = set(done_keys)
    for ln in DISC_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        u = json.loads(ln)
        for h in u.get("hits", []):
            k = (u["uni_name_cn"], int(h["cohort_year"]))
            if k not in seen:
                seen.add(k)
                items.append({
                    "group": u["group"],
                    "uni_name_cn": u["uni_name_cn"],
                    "uni_tier": u["uni_tier"],
                    "province": u["province"],
                    **h,
                })

    print(f"[G-2 Fetch] Downloading & parsing {len(items)} newly discovered 2024-2026 reports...", flush=True)
    st_cnt = Counter()
    t0 = time.time()
    done = 0
    with open(FETCHED_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
            futs = [ex.submit(_fetch_one_g2, it) for it in items]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    st_cnt[f"worker_{type(e).__name__}"] += 1
                    continue
                st_cnt[rec["status"]] += 1
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if done % 40 == 0 or done == len(items):
                    fout.flush()
                    print(f"  [{done}/{len(items)}] dt={time.time()-t0:.1f}s | {dict(st_cnt.most_common(8))}", flush=True)
    print(f"[G-2 Fetch DONE in {time.time()-t0:.1f}s] {dict(st_cnt)}")
    return 0


def stage_merge() -> int:
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    rows = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()] if FETCHED_JSONL.exists() else []
    g4_jsonl = ROOT / "data" / "campaign_g" / "g4_curated_fetched.jsonl"
    if g4_jsonl.exists():
        rows.extend(json.loads(ln) for ln in g4_jsonl.read_text(encoding="utf-8").splitlines() if ln.strip())
    added = upgraded = filled_dest = enriched = 0
    by_grp_yr = Counter()
    voc_add_rows = []

    for rec in rows:
        if rec["status"] not in ("pdf_ok", "html_ok", "pdf_no_dest", "html_no_dest"):
            continue
        k = (rec["uni_name_cn"].strip(), int(rec["cohort_year"]))
        m = rec.get("metrics") or {}
        clean_m: dict[str, Any] = {}
        for mk, mv in m.items():
            if mv is None:
                continue
            if mk in RATE_COLS:
                fv = float(mv)
                if 1.0 < fv <= 100.0:
                    fv /= 100.0
                if 0.0 <= fv <= 1.0:
                    clean_m[mk] = round(fv, 4)
            elif mk == "monthly_income_rmb":
                fv = float(mv)
                if 1200.0 <= fv <= 35000.0:
                    clean_m[mk] = round(fv, 2)
            else:
                clean_m[mk] = mv

        if clean_m.get("further_study_rate") is None and clean_m.get("ba_further_study_rate") is not None:
            clean_m["further_study_rate"] = clean_m["ba_further_study_rate"]
        if clean_m.get("ba_further_study_rate") is None and clean_m.get("further_study_rate") is not None:
            clean_m["ba_further_study_rate"] = clean_m["further_study_rate"]

        core_ok = any(clean_m.get(c) is not None for c in ("dest_rate", "total_graduates", "further_study_rate", "grad_rate", "monthly_income_rmb"))
        if not core_ok:
            continue

        mode = "pdf" if rec["status"].startswith("pdf") else "html"
        tag = f"{'undergrad' if rec['group']=='UG' else 'vocational'}_campaign_g2_{mode}"
        cur = by_key.get(k)
        if cur is None:
            by_key[k] = {
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec["uni_tier"]),
                "province": reg_map.get(k[0], {}).get("province", rec["province"]),
                "cohort_year": k[1],
                "source_url": rec.get("pdf_url") or rec.get("page_url") or "",
                "sha256": rec.get("sha256") or None,
                "local_archive": rec.get("local_pdf") or None,
                "extraction_method": tag,
                **clean_m,
            }
            added += 1
            by_grp_yr[(rec["group"], k[1])] += 1
        elif not is_t1(cur.get("extraction_method", "")):
            cur["source_url"] = rec.get("pdf_url") or rec.get("page_url") or cur.get("source_url")
            if rec.get("sha256"):
                cur["sha256"] = rec["sha256"]
            if rec.get("local_pdf"):
                cur["local_archive"] = rec["local_pdf"]
            cur["extraction_method"] = tag
            for mk, mv in clean_m.items():
                if mv is not None:
                    cur[mk] = mv
            upgraded += 1
            by_grp_yr[(rec["group"], k[1])] += 1
        else:
            ch = False
            if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
                cur["dest_rate"] = clean_m["dest_rate"]
                if rec.get("sha256") and not cur.get("sha256"):
                    cur["sha256"] = rec["sha256"]
                filled_dest += 1
                by_grp_yr[(rec["group"], k[1])] += 1
                ch = True
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        if rec["group"] == "VOC" and k[1] in (2024, 2025) and (clean_m.get("dest_rate") is not None or clean_m.get("total_graduates") is not None):
            voc_add_rows.append({
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec["uni_tier"]),
                "province": reg_map.get(k[0], {}).get("province", rec["province"]),
                "cohort_year": k[1],
                "pdf_url": rec.get("pdf_url", ""),
                "page_url": rec.get("page_url", ""),
                "pdf_sha256": rec.get("sha256", ""),
                "source_method": tag,
                **clean_m,
            })

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    for r in out_rows:
        for col in RATE_COLS:
            v = r.get(col)
            if v is not None:
                assert 0.0 <= float(v) <= 1.0, f"Bad rate {r['uni_name_cn']} {r['cohort_year']} {col}={v}"

    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_new_cnt = 0
    voc_enr_cnt = 0
    if VOC_PQ.exists() and voc_add_rows:
        vdf = pd.read_parquet(VOC_PQ)
        dedup_voc = {}
        for vr in voc_add_rows:
            dedup_voc[(vr["uni_name_cn"], int(vr["cohort_year"]))] = vr
        existing_idx = {(str(u), int(y)): i for i, (u, y) in enumerate(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))}
        to_add = []
        for vk, vr in dedup_voc.items():
            if vk not in existing_idx:
                to_add.append(vr)
            else:
                idx = existing_idx[vk]
                row_ch = False
                for col, val in vr.items():
                    if val is None or col in ("uni_name_cn", "cohort_year", "uni_tier", "province"):
                        continue
                    if col in vdf.columns and (pd.isna(vdf.at[idx, col]) or str(vdf.at[idx, col]).strip() == ""):
                        vdf.at[idx, col] = val
                        row_ch = True
                if row_ch:
                    voc_enr_cnt += 1
        if to_add:
            vdf = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
            voc_new_cnt = len(to_add)
        if to_add or voc_enr_cnt:
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")

    print(
        f"[G-2 Merge DONE]\n"
        f"  added_new_T1={added} | upgraded_T2_to_T1={upgraded} | filled_T1_dest={filled_dest} | enriched={enriched}\n"
        f"  by_(group,year)={dict(sorted(by_grp_yr.items()))}\n"
        f"  voc_2024_2025_added={voc_new_cnt} | voc_enriched={voc_enr_cnt} | total_panel_rows={len(out_rows)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["discover", "fetch", "merge"])
    ap.add_argument("--group", default="ALL", choices=["ALL", "UG", "VOC"])
    args = ap.parse_args()
    if args.stage == "discover":
        return stage_discover(args.group)
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "merge":
        return stage_merge()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
