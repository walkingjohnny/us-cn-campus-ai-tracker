#!/usr/bin/env python3
"""
Campaign G-4: Fetch, SHA-256 verify, and parse curated 2024-2025 official Elite 141
and Vocational URLs discovered via targeted Google Search (including Zero-T1 Elite breakthroughs),
and append clean parsed records into data/campaign_g/g2/fetched_g2.jsonl for unified merge & MinerU VLM.
"""
from __future__ import annotations

import html as html_lib
import json
import pathlib
import re
import sys
from collections import Counter
from urllib.parse import urljoin

import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import (
    _stream_download_pdf,
    extract_8pattern_pdfs,
    extract_voc_scorecard_ratio,
    parse_pdf_full,
)
from harvest_undergrad_quality_reports import extract_undergrad_metrics
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields
from rescue_campaign_f_pending_local import extract_precision_dest_rate

REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
CURATED_JSON = ROOT / "data" / "campaign_g" / "curated_elite_and_voc_booster.json"
OUT_JSONL = ROOT / "data" / "campaign_g" / "g4_curated_fetched.jsonl"
UG_PDF_DIR = ROOT / "data" / "campaign_g" / "g2" / "ug_pdfs"
VOC_PDF_DIR = ROOT / "data" / "campaign_g" / "g2" / "voc_pdfs"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"


def get_html(sess: requests.Session, url: str) -> tuple[int, str, str]:
    urls_to_try = [url]
    if url.startswith("https://"):
        urls_to_try.append("http://" + url[8:])
    last_code = 0
    for u in urls_to_try:
        try:
            r = sess.get(u, timeout=(8, 18), verify=False, allow_redirects=True)
            last_code = r.status_code
            if r.status_code != 200:
                continue
            raw = r.content
            for enc in ("utf-8", "gb18030", "gbk"):
                try:
                    return 200, r.url, raw.decode(enc)
                except UnicodeDecodeError:
                    continue
            return 200, r.url, raw.decode("utf-8", "ignore")
        except Exception:
            continue
    return last_code, url, ""


def resolve_list_to_detail(sess: requests.Session, list_url: str, yr: int, is_ug: bool) -> str:
    code, fu, h = get_html(sess, list_url)
    if code != 200 or not h:
        return list_url
    soup = BeautifulSoup(h, "html.parser")
    yr_pats = [f"{yr-1}-{yr}", f"{yr-1}—{yr}", f"{yr-1}～{yr}", f"{yr}年度", f"{yr}年", f"（{yr}）", f"({yr})", str(yr)]
    best = ""
    for a in soup.find_all("a", href=True):
        txt = a.get_text(" ", strip=True)
        href = html_lib.unescape(a["href"].strip())
        if not href or href.startswith(("javascript:", "#", "mailto:")):
            continue
        if any(k in txt for k in ("教学质量", "质量年度报告", "质量报告", "质量年报", "就业质量")):
            if any(yp in txt for yp in yr_pats):
                u = urljoin(fu, href)
                if u.lower().endswith(".pdf"):
                    return u
                if not best:
                    best = u
    return best or list_url


def main() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    entries = json.loads(CURATED_JSON.read_text(encoding="utf-8"))["entries"]
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    st_cnt = Counter()
    results = []
    for e in entries:
        grp = e["group"]
        is_ug = grp == "UG"
        uni = e["uni_name_cn"]
        yr = int(e["cohort_year"])
        rm = reg_map.get(uni, {})
        page_url = e.get("page_url", "")
        pdf_url = e.get("pdf_url", "")
        dest_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR

        # If page_url is a list/home page, resolve to target year detail/PDF
        if not pdf_url and page_url and any(x in page_url.lower() for x in ("list.htm", "index.html", "zhiliangnianbao", "zlndbg", "cdsu.edu.cn/")):
            resolved = resolve_list_to_detail(sess, page_url, yr, is_ug)
            if resolved.lower().endswith(".pdf"):
                pdf_url = resolved
            else:
                page_url = resolved

        # Extract embedded PDF from detail page
        html_text = ""
        http_code = 0
        if not pdf_url and page_url:
            http_code, fu, html_text = get_html(sess, page_url)
            if http_code == 200 and html_text:
                page_url = fu
                pdfs = extract_8pattern_pdfs(html_text, fu)
                if pdfs:
                    first = pdfs[0]
                    pdf_url = first[0] if isinstance(first, (tuple, list)) else str(first)

        rec = {
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": rm.get("uni_tier", ""),
            "province": rm.get("province", ""),
            "cohort_year": yr,
            "page_url": page_url,
            "pdf_url": pdf_url,
            "via": "g4_curated_search",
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
                    sess.get(page_url, timeout=8, verify=False)
                except Exception:
                    pass
            st, out_p, sha = _stream_download_pdf(sess, pdf_url, page_url or pdf_url, dest_dir, uni, yr, timeout_s=70)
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
                st_cnt[rec["status"]] += 1
                results.append(rec)
                print(f"  [G-4] {uni} {yr} ({grp}): {rec['status']} dest={m.get('dest_rate')} grads={m.get('total_graduates')} tlen={tlen}", flush=True)
                continue
            rec["status"] = f"pdf_{st}"

        # HTML fallback
        if html_text:
            txt = BeautifulSoup(html_text, "html.parser").get_text("\n", strip=True)
            rec["text_len"] = len(txt)
            if len(txt) >= 600:
                m1 = extract_undergrad_metrics(txt, cohort_year=yr) if is_ug else extract_vocational_metrics_v2(txt, index_year=yr)
                m2 = extract_structural_fields(txt, is_undergrad=is_ug)
                merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
                if not is_ug:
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
        st_cnt[rec["status"]] += 1
        results.append(rec)
        print(f"  [G-4] {uni} {yr} ({grp}): {rec['status']} dest={rec['metrics'].get('dest_rate')} grads={rec['metrics'].get('total_graduates')} tlen={rec['text_len']}", flush=True)

    with open(OUT_JSONL, "w", encoding="utf-8") as fout:
        for r in results:
            fout.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"[G-4 DONE] {dict(st_cnt)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
