#!/usr/bin/env python3
"""
Campaign H-3: dnspython Pre-Filtered Untapped Subdomain Discovery Blitz across ALL 2,638 MOE-Eligible Schools.
Previously untouched official first-party subdomains:
  - Employment Centers: jiuye, jy, jyzx, zsjy, zjc, career, job
  - Quality / Evaluation / Planning / Academic: zlb, zlgl, zlpg, pgzx, fzgh, dean, jw, dd, zlgc
Targets:
  - Undergrad (1,237 schools): ALL missing Tier-1 years in 2018-2026 (both Employment Quality & Teaching Quality reports)
  - Vocational (1,401 schools): ALL missing Tier-1 years in 2024-2025 (+ 2018-2023 for Zero-T1 schools)
Stages:
  --stage dns       Fast dnspython A-record pre-filter (~30s for ~40k hostnames)
  --stage discover  2-hop live portal crawl (only verified-live subdomains)
  --stage fetch     Stream-download & SHA-256 verify + CJK-despace upgraded parse
  --stage merge     Clean merge into Master Panel + Vocational 2024-2025 export tables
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
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import dns.resolver
import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf, extract_8pattern_pdfs
from campaign_h2_historical_url_rescue import parse_pdf_upgraded, parse_text_upgraded
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_h" / "h3"
LIVE_DNS_JSON = OUT_DIR / "h3_live_subdomains.json"
DISC_JSONL = OUT_DIR / "h3_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "h3_fetched.jsonl"
UG_PDF_DIR = ROOT / "data" / "campaign_h" / "h3_ug_pdfs"
VOC_PDF_DIR = ROOT / "data" / "campaign_h" / "h3_voc_pdfs"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"

UNTAPPED_SUBS = (
    "jiuye", "jy", "jyzx", "zsjy", "zjc", "career", "job",
    "zlb", "zlgl", "zlpg", "pgzx", "fzgh", "dean", "jw", "dd", "zlgc",
)

NAV_KWS = (
    "质量报告", "质量年报", "质量年度报告", "就业质量", "就业报告", "就业年报",
    "本科教学质量", "高等职业教育质量", "人才培养质量", "教学质量",
    "信息公开", "通知公告", "新闻动态", "公示", "年度报告", "毕业生就业",
    "数据报告", "质量监控", "评估", "督导",
)

BAD_TITLE_KWS = (
    "编制工作", "编制通知", "启动会", "部署会", "招标", "采购", "竞价", "成交公告",
    "中标", "磋商", "询价", "招聘公告", "公开招聘", "博士后", "奖学金",
    "中等职业", "中职", "成人教育", "继续教育", "留学生", "研究生教育质量",
    "研究生就业质量", "艺术教育", "体育工作", "美育", "信息公开工作年度报告",
    "财务", "决算", "预算", "党建", "工会", "图书", "法治",
)


def _check_host_dns(host: str) -> str | None:
    res = dns.resolver.Resolver(configure=True)
    res.timeout = 1.5
    res.lifetime = 2.0
    try:
        ans = res.resolve(host, "A")
        if ans:
            return host
    except Exception:
        return None
    return None


def stage_dns() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}

    # Collect unique root domains & check wildcard DNS per root_domain!
    dom_to_unis: dict[str, list[str]] = defaultdict(list)
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig:
            continue
        dom = (r.get("root_domain") or "").strip().lower()
        if dom and "." in dom:
            dom_to_unis[dom].append(uni)

    # Filter out wildcard DNS domains (where random nonexistent subdomain resolves!)
    print(f"[H-3 DNS] Checking wildcard DNS on {len(dom_to_unis)} unique root domains...", flush=True)
    t0 = time.time()
    wildcard_doms = set()
    wild_hosts = [(dom, f"zz-nonexist-98765.{dom}") for dom in dom_to_unis]
    with concurrent.futures.ThreadPoolExecutor(max_workers=120) as ex:
        futs = {ex.submit(_check_host_dns, wh): dom for dom, wh in wild_hosts}
        for fut in concurrent.futures.as_completed(futs):
            dom = futs[fut]
            try:
                if fut.result():
                    wildcard_doms.add(dom)
            except Exception:
                pass
    print(f"  Wildcard DNS domains filtered out: {len(wildcard_doms)} (dt={time.time()-t0:.1f}s)", flush=True)

    candidates = []
    for dom in dom_to_unis:
        if dom in wildcard_doms:
            continue
        for sub in UNTAPPED_SUBS:
            candidates.append((dom, sub, f"{sub}.{dom}"))

    print(f"[H-3 DNS] Resolving {len(candidates)} untapped subdomain A-records (140 threads)...", flush=True)
    t1 = time.time()
    live_by_dom: dict[str, list[str]] = defaultdict(list)
    done = 0
    hits = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=140) as ex:
        futs = {ex.submit(_check_host_dns, h): (dom, sub, h) for dom, sub, h in candidates}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            dom, sub, h = futs[fut]
            try:
                if fut.result():
                    live_by_dom[dom].append(h)
                    hits += 1
            except Exception:
                pass
            if done % 5000 == 0 or done == len(candidates):
                print(f"  [DNS {done}/{len(candidates)}] dt={time.time()-t1:.1f}s | live_hosts={hits} | live_doms={len(live_by_dom)}", flush=True)

    # Sort subdomains per domain keeping priority order
    sub_rank = {s: i for i, s in enumerate(UNTAPPED_SUBS)}
    out = {}
    for dom, hs in live_by_dom.items():
        out[dom] = sorted(hs, key=lambda x: sub_rank.get(x.split(".")[0], 99))
    LIVE_DNS_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[H-3 DNS DONE in {time.time()-t0:.1f}s] live_hosts={hits} across {len(out)} domains -> {LIVE_DNS_JSON}", flush=True)
    return 0


def detect_report_year(title: str, href: str, is_ug: bool) -> int | None:
    s = f"{title} {href}"
    if any(b in title for b in BAD_TITLE_KWS):
        return None
    if is_ug:
        has_kw = any(k in title for k in ("本科教学质量", "教学质量报告", "教学质量年度", "就业质量", "毕业生就业", "质量年度报告"))
    else:
        has_kw = any(k in title for k in ("高等职业教育质量", "职业教育质量", "质量年度报告", "质量年报", "质量报告", "就业质量", "毕业生就业"))
    if not has_kw:
        return None

    # Academic year pattern: 2023-2024学年 -> cohort 2024
    m_ay = re.search(r"(201[7-9]|202[0-5])\s*[-—–～~至/]\s*(201[8-9]|202[0-6])\s*学年", s)
    if m_ay:
        return int(m_ay.group(2))
    # Explicit graduation / annual report year
    m_yr = re.search(r"(201[8-9]|202[0-6])\s*(?:届|年度|年)?\s*(?:毕业生|高等职业|职业教育|本科|就业质量|质量年)", s)
    if m_yr:
        return int(m_yr.group(1))
    m_par = re.search(r"[（(]\s*(201[8-9]|202[0-6])\s*(?:年度|年)?\s*[）)]", s)
    if m_par:
        return int(m_par.group(1))
    return None


def _fast_html(sess: requests.Session, url: str, timeout_s: float = 5.5) -> tuple[int, str, str]:
    urls = [url]
    if url.startswith("https://"):
        urls.append("http://" + url[8:])
    for u in urls:
        try:
            r = sess.get(u, timeout=(3.5, timeout_s), verify=False, allow_redirects=True)
            if r.status_code in (403, 404, 410, 412):
                return r.status_code, r.url, ""
            if r.status_code != 200:
                continue
            raw = r.content[:400_000]
            if raw[:4] == b"%PDF":
                return 200, r.url, "__RAW_PDF__"
            for enc in ("utf-8", "gb18030", "gbk"):
                try:
                    return 200, r.url, raw.decode(enc)
                except UnicodeDecodeError:
                    continue
            return 200, r.url, raw.decode("utf-8", "ignore")
        except Exception:
            continue
    return 0, url, ""


def _discover_one(job: dict[str, Any]) -> dict[str, Any]:
    grp = job["group"]
    is_ug = grp == "UG"
    uni = job["uni_name_cn"]
    want = set(job["target_years"])
    hosts = job["live_hosts"]
    t_start = time.time()
    DEADLINE = 15.0

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    hits_by_yr: dict[int, dict[str, Any]] = {}
    visited_pages: set[str] = set()

    def scan_page_links(page_url: str, html_text: str, depth: int) -> list[str]:
        soup = BeautifulSoup(html_text, "html.parser")
        nav_links: list[tuple[int, str]] = []
        for a in soup.find_all("a", href=True):
            href = html_lib.unescape((a.get("href") or "").strip())
            if not href or href.startswith(("javascript:", "#", "mailto:", "tel:")):
                continue
            txt = (a.get_text(" ", strip=True) or a.get("title") or "").strip()
            if not txt:
                continue
            full_u = urljoin(page_url, href)
            if full_u in visited_pages:
                continue

            yr = detect_report_year(txt, href, is_ug)
            if yr is not None and yr in want and yr not in hits_by_yr:
                is_pdf_direct = ".pdf" in full_u.lower() or "download.jsp" in full_u.lower() or "virtual_attach_file" in full_u.lower()
                hits_by_yr[yr] = {
                    "cohort_year": yr,
                    "title": txt[:120],
                    "page_url": page_url if is_pdf_direct else full_u,
                    "pdf_url": full_u if is_pdf_direct else "",
                    "via": f"h3_d{depth}_{urlparse(page_url).netloc.split('.')[0]}",
                }
                continue

            if depth == 0 and any(k in txt for k in NAV_KWS) and not any(b in txt for b in BAD_TITLE_KWS):
                # Same root domain check
                if job["root_domain"] in urlparse(full_u).netloc.lower():
                    prio = 0 if any(k in txt for k in ("质量报告", "质量年报", "就业质量", "质量年度报告")) else 1
                    nav_links.append((prio, full_u))

        nav_links.sort(key=lambda x: x[0])
        return [u for _, u in nav_links[:6]]

    for h in hosts[:8]:
        if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
            break
        seed_u = f"https://{h}/"
        if seed_u in visited_pages:
            continue
        visited_pages.add(seed_u)
        code, fu, html_text = _fast_html(sess, seed_u, timeout_s=5.0)
        if code != 200 or not html_text or html_text == "__RAW_PDF__":
            continue
        sub_pages = scan_page_links(fu, html_text, depth=0)
        for sp in sub_pages:
            if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
                break
            if sp in visited_pages:
                continue
            visited_pages.add(sp)
            c2, fu2, h2 = _fast_html(sess, sp, timeout_s=5.0)
            if c2 == 200 and h2 and h2 != "__RAW_PDF__":
                scan_page_links(fu2, h2, depth=1)

    # Resolve detail pages to embedded PDFs quickly
    final_hits = []
    for yr in sorted(hits_by_yr):
        hit = hits_by_yr[yr]
        if not hit["pdf_url"] and hit["page_url"] and (time.time() - t_start < DEADLINE + 5.0):
            c3, fu3, h3 = _fast_html(sess, hit["page_url"], timeout_s=6.0)
            if h3 == "__RAW_PDF__":
                hit["pdf_url"] = fu3
            elif c3 == 200 and h3:
                hit["page_url"] = fu3
                pdfs = extract_8pattern_pdfs(h3, fu3)
                if pdfs:
                    first = pdfs[0]
                    hit["pdf_url"] = html_lib.unescape(first[0] if isinstance(first, (tuple, list)) else str(first))
        final_hits.append(hit)

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "root_domain": job["root_domain"],
        "live_hosts_checked": len(hosts[:8]),
        "hits": final_hits,
    }


def stage_discover() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if not LIVE_DNS_JSON.exists():
        print("ERROR: Run --stage dns first!", file=sys.stderr)
        return 1
    live_dns = json.loads(LIVE_DNS_JSON.read_text(encoding="utf-8"))
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    t1_dest_yrs: dict[str, set[int]] = defaultdict(set)
    t1_any_yrs: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            u = r["uni_name_cn"].strip()
            y = int(r["cohort_year"])
            t1_any_yrs[u].add(y)
            if r.get("dest_rate") is not None:
                t1_dest_yrs[u].add(y)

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
        dom = (r.get("root_domain") or "").strip().lower()
        live_hosts = live_dns.get(dom, [])
        if not live_hosts:
            continue
        lvl = r.get("level")
        grp = "UG" if lvl == "本科" else ("VOC" if lvl == "专科" else "")
        if not grp:
            continue

        if grp == "UG":
            want = set(range(2018, 2027))
        else:
            want = {2024, 2025} if t1_any_yrs[uni] else set(range(2018, 2026))
        missing = sorted(want - t1_dest_yrs[uni])
        if not missing:
            continue

        jobs.append({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "root_domain": dom,
            "target_years": missing,
            "live_hosts": live_hosts,
        })

    print(f"[H-3 Discover] Probing {len(jobs)} schools with verified-live untapped subdomains...", flush=True)
    t0 = time.time()
    hit_cnt = Counter()
    unis_hit = 0
    done = 0
    with open(DISC_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = [ex.submit(_discover_one, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    res = fut.result()
                except Exception as e:
                    if done % 60 == 0 or done == len(jobs):
                        print(f"  [{done}/{len(jobs)}] dt={time.time()-t0:.1f}s | (worker_err: {type(e).__name__})", flush=True)
                    continue
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["hits"]:
                    unis_hit += 1
                    for h in res["hits"]:
                        hit_cnt[(res["group"], h["cohort_year"])] += 1
                if done % 60 == 0 or done == len(jobs):
                    fout.flush()
                    print(
                        f"  [{done}/{len(jobs)}] dt={time.time()-t0:.1f}s | unis_hit={unis_hit} | tot_hits={sum(hit_cnt.values())} | 24-25={{UG24:{hit_cnt[('UG',2024)]}, UG25:{hit_cnt[('UG',2025)]}, VOC24:{hit_cnt[('VOC',2024)]}, VOC25:{hit_cnt[('VOC',2025)]}}}",
                        flush=True,
                    )
    print(f"[H-3 Discover DONE in {time.time()-t0:.1f}s] unis_hit={unis_hit} | hits={dict(sorted(hit_cnt.items()))}", flush=True)
    return 0


def _fetch_one_h3(item: dict[str, Any]) -> dict[str, Any]:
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
        if "download.jsp" in pdf_url.lower() and page_url and page_url != pdf_url:
            try:
                sess.get(page_url, timeout=7, verify=False)
            except Exception:
                pass
        st, out_p, sha = _stream_download_pdf(sess, pdf_url, page_url or pdf_url, dest_dir, uni, yr, timeout_s=65)
        if st == "ok" and out_p is not None:
            m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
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

    if page_url:
        code, fu, h = _fast_html(sess, page_url, timeout_s=7.0)
        if code == 200 and h and h != "__RAW_PDF__":
            if "createimage.jsp" in h.lower():
                rec["status"] = "skipped_captcha"
                return rec
            txt = BeautifulSoup(h, "html.parser").get_text("\n", strip=True)
            rec["text_len"] = len(txt)
            if len(txt) >= 600:
                m, snip = parse_text_upgraded(txt, yr, is_ug)
                rec["metrics"] = m
                rec["audit_snippet"] = snip
                rec["status"] = "html_ok" if m.get("dest_rate") is not None else "html_no_dest"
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

    print(f"[H-3 Fetch] Downloading & parsing {len(items)} newly discovered official reports...", flush=True)
    st_cnt = Counter()
    t0 = time.time()
    done = 0
    with open(FETCHED_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            futs = [ex.submit(_fetch_one_h3, it) for it in items]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    st_cnt[f"worker_{type(e).__name__}"] += 1
                    continue
                st_cnt[rec["status"]] += 1
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if done % 50 == 0 or done == len(items):
                    fout.flush()
                    print(f"  [{done}/{len(items)}] dt={time.time()-t0:.1f}s | {dict(st_cnt.most_common(8))}", flush=True)
    print(f"[H-3 Fetch DONE in {time.time()-t0:.1f}s] {dict(st_cnt)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCHED_JSONL.exists():
        return 0
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    rows = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]

    added = upgraded = filled_dest = enriched = 0
    by_gy = Counter()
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
        if not any(clean_m.get(c) is not None for c in ("dest_rate", "total_graduates", "further_study_rate", "grad_rate", "monthly_income_rmb")):
            continue

        mode = "pdf" if rec["status"].startswith("pdf") else "html"
        tag = f"{'undergrad' if rec['group']=='UG' else 'vocational'}_campaign_h3_{mode}"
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
            by_gy[(rec["group"], k[1])] += 1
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
            by_gy[(rec["group"], k[1])] += 1
        else:
            ch = False
            if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
                cur["dest_rate"] = clean_m["dest_rate"]
                if rec.get("sha256") and not cur.get("sha256"):
                    cur["sha256"] = rec["sha256"]
                filled_dest += 1
                by_gy[(rec["group"], k[1])] += 1
                ch = True
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        if rec["group"] == "VOC" and k[1] in (2024, 2025):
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

    if VOC_PQ.exists() and voc_add_rows:
        vdf = pd.read_parquet(VOC_PQ)
        dedup_voc = {(vr["uni_name_cn"], int(vr["cohort_year"])): vr for vr in voc_add_rows}
        existing_idx = {(str(u), int(y)): i for i, (u, y) in enumerate(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))}
        to_add = []
        enr_v = 0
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
                    enr_v += 1
        if to_add:
            vdf = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
        if to_add or enr_v:
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            print(f"  [H-3 VOC Table] added={len(to_add)} enriched={enr_v} total={len(vdf)}", flush=True)

    print(
        f"[H-3 Merge DONE]\n"
        f"  added={added} | upgraded={upgraded} | filled_dest={filled_dest} | enriched={enriched}\n"
        f"  by_(group,year)={dict(sorted(by_gy.items()))} | total_panel={len(out_rows)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["dns", "discover", "fetch", "merge"])
    args = ap.parse_args()
    if args.stage == "dns":
        return stage_dns()
    if args.stage == "discover":
        return stage_discover()
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "merge":
        return stage_merge()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
