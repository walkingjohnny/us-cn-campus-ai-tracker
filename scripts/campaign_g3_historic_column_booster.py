#!/usr/bin/env python3
"""
Campaign G — Stage G-3: Historic Sibling-Column & bysjy.com.cn Booster!
Uses the 5,870 verified deep historic report URLs from:
  - data/undergrad_quality/state/discovered_edu_reports.json (1,276 UG schools)
  - data/vocational_2024_2025/state/mined_2022_2023_official_urls.json (1,150 VOC schools)
  - data/vocational_2024_2025/state/dxsbb_voc_live_urls.json (301 VOC schools)

For every school still missing 2024 or 2025 Tier-1, derives exact parent/sibling column URLs
(Sudy `/cXXXXaYYYY/page.htm -> /XXXX/list.htm`, `bysjy.com.cn/detail/news?type_id=T -> /module/news?type_id=T`
& `/module/getnewslist?type_id=T`, parent directory `index.htm`/`list.htm`, and self-reported `年报公开网址`),
probes those exact columns, and appends every newly discovered 2024-2026 report directly into
data/campaign_g/g2/discovered_g2.jsonl for unified download, extraction, and archiving.
"""
from __future__ import annotations

import concurrent.futures
import json
import pathlib
import re
import sys
import time
import urllib3
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse

import requests
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import extract_8pattern_pdfs
from campaign_g2_nationwide_2425_crawl import (
    UG_REPORT_KW,
    VOC_REPORT_KW,
    _fast_get_html,
    _infer_ug_year,
    _is_rejected_title,
)
from harvest_vocational_2024_2025 import infer_voc_year
from p2_undergrad_2025_and_elite_sprint import derive_list_urls
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"

UG_DISC_PATH = ROOT / "data" / "undergrad_quality" / "state" / "discovered_edu_reports.json"
VOC_MINED_PATH = ROOT / "data" / "vocational_2024_2025" / "state" / "mined_2022_2023_official_urls.json"
VOC_DXSBB_PATH = ROOT / "data" / "vocational_2024_2025" / "state" / "dxsbb_voc_live_urls.json"

G2_DISC_JSONL = ROOT / "data" / "campaign_g" / "g2" / "discovered_g2.jsonl"
G3_DISC_JSONL = ROOT / "data" / "campaign_g" / "g2" / "discovered_g3.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"


def derive_exact_columns(urls: list[str]) -> list[str]:
    """Derive high-precision parent/sibling list URLs from historic report URLs."""
    cols: list[str] = []
    seen = set()

    def _add(u: str) -> None:
        if u and u.startswith("http") and u not in seen:
            seen.add(u)
            cols.append(u)

    for u in derive_list_urls(urls):
        _add(u)

    for u in urls:
        if not u or not u.startswith("http"):
            continue
        pu = urlparse(u)
        host = pu.netloc.lower()
        path = pu.path or ""

        # 1. bysjy.com.cn (云就业): /detail/news?id=...&type_id=13281 -> /module/news?type_id=13281
        if "bysjy.com.cn" in host:
            qs = parse_qs(pu.query)
            tid = (qs.get("type_id") or [""])[0]
            if tid:
                _add(f"{pu.scheme}://{pu.netloc}/module/news?type_id={tid}")
                _add(f"{pu.scheme}://{pu.netloc}/module/getnewslist?type_id={tid}&page=1&count=20")
            else:
                _add(f"{pu.scheme}://{pu.netloc}/")
            continue

        # 2. Sudy /2023/1215/c5436a247046/page.htm -> /5436/list.htm
        m_sudy = re.search(r"/c(\d+)a\d+/page\.htm", path, re.I)
        if m_sudy:
            _add(f"{pu.scheme}://{pu.netloc}/{m_sudy.group(1)}/list.htm")

        # 3. Direct folder/column URLs (non-PDF, non-article leaf)
        if not path.lower().endswith(".pdf"):
            if path.endswith(("/", "list.htm", "index.htm", "index.html", "index.shtml", "index.jhtml")):
                _add(u)
            else:
                # Parent directory index
                parent = path.rsplit("/", 1)[0]
                if parent and parent not in ("", "/info", "/detail"):
                    _add(f"{pu.scheme}://{pu.netloc}{parent}/")
                    _add(f"{pu.scheme}://{pu.netloc}{parent}/index.htm")
        else:
            # Even from a direct historic PDF URL on a non-registry domain, keep the site root!
            _add(f"{pu.scheme}://{pu.netloc}/")

    return cols[:6]


def _probe_one_g3(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    grp = job["group"]
    is_ug = grp == "UG"
    target_years = set(job["target_years"])
    col_urls = job["col_urls"]
    rep_kw = UG_REPORT_KW if is_ug else VOC_REPORT_KW

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    hits: dict[int, dict[str, Any]] = {}
    articles: list[tuple[int, str, str]] = []
    visited: set[str] = set()

    def _infer_yr(txt: str, url: str) -> int | None:
        return _infer_ug_year(txt, url) if is_ug else infer_voc_year(txt, url)

    t_s = time.time()
    for cu in col_urls:
        if time.time() - t_s > 14.0 or not (target_years - set(hits.keys())):
            break
        if cu in visited:
            continue
        visited.add(cu)

        # Handle bysjy JSON API directly if getnewslist
        if "getnewslist" in cu:
            try:
                rj = sess.get(cu, timeout=6, verify=False)
                if rj.status_code == 200 and rj.text.strip().startswith("{"):
                    js = rj.json()
                    items = (js.get("data") or []) if isinstance(js.get("data"), list) else ((js.get("data") or {}).get("list") or [])
                    pu = urlparse(cu)
                    for it in items:
                        title = str(it.get("title") or "")
                        if _is_rejected_title(title, uni):
                            continue
                        if any(k in title for k in rep_kw) or ("就业质量" in title or "质量年度报告" in title or "质量报告" in title):
                            yr = _infer_yr(title, title)
                            if yr in target_years and yr not in hits:
                                nid = it.get("news_id") or it.get("id")
                                if nid:
                                    art_u = f"{pu.scheme}://{pu.netloc}/detail/news?id={nid}"
                                    articles.append((yr, title[:100], art_u))
            except Exception:
                pass
            continue

        code, fu, html_text = _fast_get_html(sess, cu, timeout_s=5.0)
        if code != 200 or not html_text:
            continue
        soup = BeautifulSoup(html_text, "html.parser")
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.lower().startswith(("javascript:", "mailto:", "#")):
                continue
            txt = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
            if not txt and not href.lower().endswith(".pdf"):
                continue
            if _is_rejected_title(txt, uni):
                continue
            full = urljoin(fu, href)
            if any(k in txt for k in rep_kw) or (
                not is_ug and any(k in full.lower() for k in ("zlnb", "zlbg", "zhiliang")) and any(y in (txt + full) for y in ("2024", "2025"))
            ):
                yr = _infer_yr(txt, full)
                if yr in target_years and yr not in hits:
                    low = full.lower()
                    if low.endswith(".pdf") or "download.jsp" in low or "virtual_attach_file" in low or "infofile_download" in low:
                        hits[yr] = {"cohort_year": yr, "title": txt[:100], "page_url": fu, "pdf_url": full, "via": "g3_col_pdf"}
                    else:
                        articles.append((yr, txt[:100], full))

    # Open matched article pages to extract 8-pattern PDFs
    articles.sort(key=lambda x: (-x[0], x[2]))
    for yr, title, art_u in articles[:5]:
        if yr in hits or art_u in visited:
            continue
        visited.add(art_u)
        code, fu, html_text = _fast_get_html(sess, art_u, timeout_s=6.0)
        if code != 200 or not html_text:
            continue
        pdfs = extract_8pattern_pdfs(html_text, fu, uni_name=uni)
        if pdfs:
            hits[yr] = {"cohort_year": yr, "title": title, "page_url": fu, "pdf_url": pdfs[0][0], "via": "g3_article_8pat"}
        elif len(html_text) > 2500:
            hits[yr] = {"cohort_year": yr, "title": title, "page_url": fu, "pdf_url": "", "via": "g3_article_html"}

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "hits": list(hits.values()),
    }


def main() -> int:
    t0 = time.time()
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    have_t1_dest: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None:
            have_t1_dest[r["uni_name_cn"]].add(int(r["cohort_year"]))

    # Also exclude (uni, yr) already discovered by G-2!
    already_disc: dict[str, set[int]] = defaultdict(set)
    if G2_DISC_JSONL.exists():
        for ln in G2_DISC_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            for h in o.get("hits", []):
                already_disc[o["uni_name_cn"]].add(int(h["cohort_year"]))

    ug_disc = json.loads(UG_DISC_PATH.read_text(encoding="utf-8")) if UG_DISC_PATH.exists() else {}
    voc_mined = json.loads(VOC_MINED_PATH.read_text(encoding="utf-8")) if VOC_MINED_PATH.exists() else {}
    voc_dxsbb = json.loads(VOC_DXSBB_PATH.read_text(encoding="utf-8")) if VOC_DXSBB_PATH.exists() else {}

    jobs = []
    for uni, r in reg_map.items():
        if uni in inelig:
            continue
        lvl = r.get("level")
        grp = "UG" if lvl == "本科" else ("VOC" if lvl == "专科" else "")
        if not grp:
            continue
        want = {2024, 2025, 2026} if grp == "UG" else {2024, 2025}
        missing = sorted(want - have_t1_dest[uni] - already_disc[uni])
        if not missing:
            continue

        raw_u: list[str] = []
        if grp == "UG":
            od = ug_disc.get(uni, {})
            for rep in od.get("reports", []):
                if rep.get("url"):
                    raw_u.append(rep["url"])
        else:
            raw_u.extend(voc_dxsbb.get(uni, []) or [])
            raw_u.extend(voc_mined.get(uni, []) or [])

        if not raw_u:
            continue
        col_urls = derive_exact_columns(raw_u)
        if not col_urls:
            continue
        jobs.append({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "target_years": missing,
            "col_urls": col_urls,
        })

    print(f"[G-3 Historic Column Booster] Probing exact historic columns for {len(jobs)} schools...", flush=True)
    hit_cnt = Counter()
    unis_hit = 0
    done = 0
    new_recs = []
    with open(G3_DISC_JSONL, "w", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=48) as ex:
            futs = [ex.submit(_probe_one_g3, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                res = fut.result()
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["hits"]:
                    unis_hit += 1
                    new_recs.append(res)
                    for h in res["hits"]:
                        hit_cnt[(res["group"], h["cohort_year"])] += 1
                if done % 200 == 0 or done == len(jobs):
                    fout.flush()
                    print(f"  [{done}/{len(jobs)}] dt={time.time()-t0:.1f}s | unis_hit={unis_hit} | hits={dict(sorted(hit_cnt.items()))}", flush=True)

    # Append new G-3 hits into G2_DISC_JSONL so G-2 --stage fetch downloads them seamlessly!
    if new_recs:
        with open(G2_DISC_JSONL, "a", encoding="utf-8") as fa:
            for rec in new_recs:
                fa.write(json.dumps(rec, ensure_ascii=False) + "\n")

    print(f"[G-3 Booster DONE in {time.time()-t0:.1f}s] +{unis_hit} schools | hits={dict(sorted(hit_cnt.items()))} (appended to discovered_g2.jsonl)", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
