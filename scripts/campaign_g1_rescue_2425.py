#!/usr/bin/env python3
"""
Campaign G — Stage G-1: High-ROI Rescue of ALL Already-Downloaded Local 2024-2026 PDFs
& Already-Discovered Failed/Timed-Out 2024-2026 Official URLs (~1,400+ URLs) + Beijing Gov Hub.

Key Fixes Over Previous Waves:
  1. Re-mines ALL local 2024-2026 PDFs across data/undergrad_quality/ & data/vocational_2024_2025/
     using upgraded extract_precision_dest_rate (℅, mid-sentence headers, tabular (%), same-clause guard)
     AND new 2024-2025 Vocational Scorecard Ratio extractor (毕业去向落实人数 / 毕业生人数).
  2. Fixes the 121 NOT_PDF & 108 STREAM_TIMEOUT & 552 html_no_pdf/no_pdf_link failures:
     - html.unescape(url) (&amp; -> &)
     - requests.Session() with Referer + browser UA
     - Checks raw magic bytes b'%PDF' regardless of Content-Type (recovers application/octet-stream PDFs!)
     - 75s streaming timeout (75 MB cap) to download large .gov.cn/.edu.cn PDFs cleanly
     - 8-pattern CMS PDF extractor (prefers main school PDF over enterprise '参与...' attachments)
     - Strictly respects CAPTCHA/login pages (never bypasses; immediately skips if HTML asks for verification code)
  3. Freshly harvests Beijing Municipal Education Commission 2024 & 2025 official vocational report hubs.
"""
from __future__ import annotations

import concurrent.futures
import hashlib
import html as html_lib
import json
import os
import pathlib
import re
import subprocess
import sys
import time
import urllib3
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import parse_qs, unquote, urljoin, urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from harvest_undergrad_quality_reports import extract_undergrad_metrics
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields
from rescue_campaign_f_pending_local import (
    BAD_TITLE_WORDS,
    RATE_COLS,
    _clean_pdf_text,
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

OUT_DIR = ROOT / "data" / "campaign_g"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
G1_JSONL = OUT_DIR / "g1_rescued.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"

CAPTCHA_HINTS = ("验证码", "请输入校验码", "captcha", "人机验证", "安全验证", "行为验证")
ENTERPRISE_HINTS = ("参与", "有限公司", "股份公司", "集团", "企业年报", "企业报告", "合作企业", "市域", "县域")


def extract_voc_scorecard_ratio(raw_text: str, cohort_year: int) -> dict[str, Any]:
    """
    Parse 2024-2025 MOE redesigned 表1 人才培养质量计分卡 where reports give:
      毕业生人数* | 人 | <yr-1> | <yr>
      毕业去向落实人数 | 人 | <yr-1> | <yr>
      其中：升学人数 | 人 | <yr-1> | <yr>
      毕业生本省去向落实率 | % | <yr-1> | <yr>
      月收入 | 元 | <yr-1> | <yr>
    """
    out: dict[str, Any] = {}
    if not raw_text or len(raw_text) < 200:
        return out
    clean = raw_text
    if "<table" in clean or "<td" in clean:
        clean = re.sub(r"</tr\s*>", "\n", clean, flags=re.I)
        clean = re.sub(r"<[^>]+>", " ", clean)
    clean = clean.replace("％", "%").replace("℅", "%").replace("：", ":").replace("，", ",")
    # Focus around 计分卡 if present to avoid false matches in body prose
    idx = clean.find("人才培养质量计分卡")
    if idx < 0:
        idx = clean.find("计分卡")
    seg = clean[idx : idx + 6000] if idx >= 0 else clean

    # Detect column order: e.g. "2023年 ... 2024年" or "2024年 ... 2025年" -> target is LAST column (index 1)
    # Or single-year column -> index 0
    yr_prev = str(cohort_year - 1)
    yr_cur = str(cohort_year)
    two_col = (yr_prev in seg[:600] and yr_cur in seg[:600])

    def _pick(nums: list[str], is_rate: bool = False) -> float | None:
        vals = []
        for s in nums:
            try:
                v = float(s.replace(",", ""))
                vals.append(v)
            except Exception:
                pass
        if not vals:
            return None
        if two_col and len(vals) >= 2:
            return vals[1]
        return vals[-1]

    # Normalize line-by-line within segment
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in seg.splitlines() if ln.strip()]
    joined = "\n".join(lines)

    # 1. 毕业生人数
    m_grad = re.search(r"毕业生(?:总)?人数\*?\s*人?\s*([\d,]+(?:\s+[\d,]+)?)", joined)
    grads = None
    if m_grad:
        g = _pick(re.findall(r"[\d,]+", m_grad.group(1)))
        if g and 50 <= g <= 40000:
            grads = int(g)
            out["total_graduates"] = grads

    # 2. 毕业去向落实人数
    m_emp = re.search(r"(?:毕业)?去向落实人数\*?\s*人?\s*([\d,]+(?:\s+[\d,]+)?)", joined)
    if m_emp and grads:
        e = _pick(re.findall(r"[\d,]+", m_emp.group(1)))
        if e and 30 <= e <= grads:
            ratio = round(e / grads * 100.0, 2)
            if 40.0 <= ratio <= 100.0:
                out["dest_rate"] = ratio

    # 3. 升学人数
    m_fs = re.search(r"(?:其中[:：]?)?(?:毕业生)?升学人数\*?\s*人?\s*([\d,]+(?:\s+[\d,]+)?)", joined)
    if m_fs and grads:
        f = _pick(re.findall(r"[\d,]+", m_fs.group(1)))
        if f is not None and 0 <= f <= grads:
            out["further_study_rate"] = round(f / grads * 100.0, 2)

    # 4. 本省去向落实率
    m_hp = re.search(r"本省去向落实率\*?\s*%?\s*([\d.]+%?(?:\s+[\d.]+%?)?)", joined)
    if m_hp:
        hp = _pick(re.findall(r"\d{1,3}(?:\.\d{1,2})?", m_hp.group(1)), is_rate=True)
        if hp and 5.0 <= hp <= 100.0:
            out["home_prov_emp_rate"] = round(hp, 2)

    # 5. 月收入
    m_inc = re.search(r"月收入\*?\s*元?\s*([\d,.]+(?:\s+[\d,.]+)?)", joined)
    if m_inc:
        inc = _pick(re.findall(r"\d{4,5}(?:\.\d{1,2})?", m_inc.group(1)))
        if inc and 1500.0 <= inc <= 25000.0:
            out["monthly_income_rmb"] = round(inc, 2)

    return out


def parse_pdf_full(pdf_path: pathlib.Path, cohort_year: int, is_undergrad: bool) -> tuple[dict[str, Any], int, str]:
    try:
        raw_txt = subprocess.check_output(
            ["pdftotext", str(pdf_path), "-"], stderr=subprocess.DEVNULL, timeout=22
        ).decode("utf-8", "ignore")
    except Exception:
        return {}, 0, ""

    if len(raw_txt.strip()) < 300:
        return {}, len(raw_txt), ""

    m_base = (
        extract_undergrad_metrics(raw_txt, cohort_year=cohort_year)
        if is_undergrad
        else extract_vocational_metrics_v2(raw_txt, index_year=cohort_year)
    )
    m_struct = extract_structural_fields(raw_txt, is_undergrad=is_undergrad)
    merged = {**m_struct, **{k: v for k, v in m_base.items() if v is not None}}

    snip = ""
    if not is_undergrad:
        m_sc = extract_voc_scorecard_ratio(raw_txt, cohort_year=cohort_year)
        for k, v in m_sc.items():
            if v is not None and (merged.get(k) is None or k == "dest_rate"):
                merged[k] = v

    if merged.get("dest_rate") is None:
        dr, snip = extract_precision_dest_rate(raw_txt, is_undergrad=is_undergrad)
        if dr is not None:
            merged["dest_rate"] = dr

    return merged, len(raw_txt), snip


def extract_8pattern_pdfs(html_text: str, base_url: str, uni_name: str = "") -> list[tuple[str, str]]:
    """8-pattern Chinese university CMS PDF extractor, prioritizing school report over enterprise attachments."""
    cands: list[tuple[int, str, str]] = []
    seen = set()

    def _add(raw_u: str, label: str, bonus: int = 0) -> None:
        u = html_lib.unescape(raw_u.strip())
        if not u or u.startswith(("javascript:", "mailto:", "#")):
            return
        # Unwrap pdfjs viewer.html?file=...
        if "viewer.html" in u.lower() and "file=" in u.lower():
            qs = parse_qs(urlparse(u).query)
            if qs.get("file"):
                u = unquote(qs["file"][0])
        full = urljoin(base_url, u)
        if full in seen:
            return
        seen.add(full)
        low_u = full.lower()
        low_l = (label or "").lower()
        # Reject enterprise / non-school attachments strongly
        if any(e in label for e in ENTERPRISE_HINTS) or any(e in unquote(full) for e in ENTERPRISE_HINTS):
            bonus -= 50
        if any(b in label for b in BAD_TITLE_WORDS):
            return
        if uni_name and uni_name[:4] in (label + unquote(full)):
            bonus += 15
        if any(k in label for k in ("质量年度报告", "质量报告", "质量年报", "本科教学质量", "就业质量")):
            bonus += 20
        if low_u.endswith(".pdf"):
            bonus += 10
        if "download.jsp" in low_u or "infofile_download" in low_u or "virtual_attach_file" in low_u:
            bonus += 5
        cands.append((bonus, full, label))

    soup = BeautifulSoup(html_text, "html.parser")
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        txt = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
        low = href.lower()
        if (
            low.endswith(".pdf")
            or ".pdf?" in low
            or "download.jsp" in low
            or "virtual_attach_file.vsb" in low
            or "infofile_download" in low
            or "downloadfile" in low
            or "viewer.html" in low
            or "_upload/article/files" in low
            or "/__local/" in low
        ):
            _add(href, txt, 5)

    for tag in soup.find_all(["iframe", "embed", "object"]):
        src = tag.get("src") or tag.get("data") or ""
        if src and (".pdf" in src.lower() or "viewer.html" in src.lower() or "pdf" in src.lower()):
            _add(src, "embed_pdf", 8)

    # Regex patterns in raw JS/HTML (strictly bounded to prevent ReDoS backtracking on minified JS)
    js_pats = [
        r'showVsbpdfIframe\s*\(\s*["\']([^"\'\s<>]{3,240})["\']',
        r'viewer\.html\?file=([^"\'&\s<>]{3,240})',
        r'["\']([^"\'\s<>]{0,160}(?:__local|_upload/article/files|upload/files?|attachment|P0202[456]|W0202[456])[^"\'\s<>]{0,160}\.pdf(?:\?[^"\'\s<>]{0,80})?)["\']',
        r'["\']([^"\'\s<>]{0,120}system/_content/download\.jsp\?[^"\'\s<>]{5,200})["\']',
        r'["\']([^"\'\s<>]{0,120}infoFile_download\?[^"\'\s<>]{3,160})["\']',
    ]
    for pat in js_pats:
        for m in re.finditer(pat, html_text, re.I):
            _add(m.group(1), "js_pdf", 6)

    cands.sort(key=lambda x: -x[0])
    return [(u, lbl) for score, u, lbl in cands if score > -30]


def _stream_download_pdf(sess: requests.Session, pdf_url: str, referer: str, dest_dir: pathlib.Path, uni: str, yr: int, timeout_s: int = 75) -> tuple[str, pathlib.Path | None, str]:
    """Stream-download up to 75 MB; verify raw %PDF magic bytes; skip CAPTCHA pages cleanly."""
    url = html_lib.unescape(pdf_url.strip())
    try:
        r = sess.get(
            url,
            timeout=(10, timeout_s),
            verify=False,
            stream=True,
            headers={"Referer": referer or url, "User-Agent": UA},
        )
        if r.status_code != 200:
            r.close()
            return f"http_{r.status_code}", None, ""
        chunks = []
        total = 0
        t_start = time.time()
        first = b""
        for ch in r.iter_content(chunk_size=65536):
            if not ch:
                continue
            if not first:
                first = ch[:512]
                if not first.lstrip()[:4].startswith(b"%PDF"):
                    # Check if HTML CAPTCHA/login page
                    sample_txt = first.decode("utf-8", "ignore")
                    r.close()
                    if any(k in sample_txt.lower() for k in CAPTCHA_HINTS):
                        return "skipped_captcha", None, ""
                    return "not_pdf_magic", None, ""
            chunks.append(ch)
            total += len(ch)
            if total > 75 * 1024 * 1024 or (time.time() - t_start) > timeout_s:
                r.close()
                return "stream_cap", None, ""
        r.close()
        raw = b"".join(chunks)
        if len(raw) < 5000:
            return "too_small", None, ""
        sha = hashlib.sha256(raw).hexdigest()
        safe_u = re.sub(r"[^\w\u4e00-\u9fff]+", "", uni)
        dest_dir.mkdir(parents=True, exist_ok=True)
        out_p = dest_dir / f"{safe_u}_{yr}_{sha[:8]}.pdf"
        if not out_p.exists():
            out_p.write_bytes(raw)
        return "ok", out_p, sha
    except Exception as e:
        return f"err_{type(e).__name__}", None, ""


def _rescue_one_url_job(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    is_ug = job["group"] == "UG"
    dest_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    page_url = html_lib.unescape((job.get("page_url") or "").strip())
    pdf_url = html_lib.unescape((job.get("pdf_url") or "").strip())

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    rec = {
        "group": job["group"],
        "source_bucket": job["bucket"],
        "uni_name_cn": uni,
        "uni_tier": job.get("uni_tier", ""),
        "province": job.get("province", ""),
        "cohort_year": yr,
        "title": job.get("title", ""),
        "page_url": page_url,
        "pdf_url": pdf_url,
        "status": "init",
        "sha256": "",
        "local_pdf": "",
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }

    # Step 1: If we have a page_url (or pdf_url that looks like an HTML page), fetch HTML first to establish session cookies + extract 8-pattern PDFs
    html_text = ""
    effective_page = page_url
    if not effective_page and pdf_url and not pdf_url.lower().endswith(".pdf") and "download.jsp" not in pdf_url.lower():
        effective_page = pdf_url

    cand_pdfs: list[tuple[str, str]] = []
    if pdf_url and (pdf_url.lower().endswith(".pdf") or "download.jsp" in pdf_url.lower() or "virtual_attach_file" in pdf_url.lower() or "infofile_download" in pdf_url.lower()):
        cand_pdfs.append((pdf_url, job.get("title", "")))

    if effective_page:
        try:
            rp = sess.get(effective_page, timeout=(8, 15), verify=False)
            if rp.status_code == 200:
                if rp.content[:4] == b"%PDF" and len(rp.content) > 5000:
                    # Wait — the "page_url" itself returned raw PDF!
                    sha = hashlib.sha256(rp.content).hexdigest()
                    safe_u = re.sub(r"[^\w\u4e00-\u9fff]+", "", uni)
                    dest_dir.mkdir(parents=True, exist_ok=True)
                    out_p = dest_dir / f"{safe_u}_{yr}_{sha[:8]}.pdf"
                    if not out_p.exists():
                        out_p.write_bytes(rp.content)
                    m, tlen, snip = parse_pdf_full(out_p, yr, is_ug)
                    rec.update({
                        "pdf_url": rp.url,
                        "sha256": sha,
                        "local_pdf": str(out_p.relative_to(ROOT)),
                        "text_len": tlen,
                        "metrics": m,
                        "audit_snippet": snip,
                        "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
                    })
                    return rec
                rp.encoding = rp.apparent_encoding or "utf-8"
                html_text = rp.text
                if any(k in html_text[:2500].lower() for k in CAPTCHA_HINTS) and len(html_text) < 6000:
                    rec["status"] = "skipped_captcha"
                    return rec
                found = extract_8pattern_pdfs(html_text, rp.url, uni_name=uni)
                for fu, flbl in found:
                    if fu not in [x[0] for x in cand_pdfs]:
                        cand_pdfs.append((fu, flbl))
        except Exception as e:
            if not cand_pdfs:
                rec["status"] = f"page_err_{type(e).__name__}"
                return rec

    # Step 2: Try top 2 candidate PDF URLs
    last_st = "no_pdf_cand"
    for cu, _lbl in cand_pdfs[:2]:
        st, out_p, sha = _stream_download_pdf(sess, cu, effective_page or cu, dest_dir, uni, yr, timeout_s=75)
        last_st = st
        if st == "ok" and out_p is not None:
            m, tlen, snip = parse_pdf_full(out_p, yr, is_ug)
            rec.update({
                "pdf_url": cu,
                "sha256": sha,
                "local_pdf": str(out_p.relative_to(ROOT)),
                "text_len": tlen,
                "metrics": m,
                "audit_snippet": snip,
                "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
            })
            return rec

    # Step 3: Official HTML text fallback (only if substantial .edu.cn/.gov.cn article text)
    if html_text and len(html_text) > 1500:
        txt = BeautifulSoup(html_text, "html.parser").get_text("\n", strip=True)
        if len(txt) >= 800:
            m_base = extract_undergrad_metrics(txt, cohort_year=yr) if is_ug else extract_vocational_metrics_v2(txt, index_year=yr)
            m_struct = extract_structural_fields(txt, is_undergrad=is_ug)
            merged = {**m_struct, **{k: v for k, v in m_base.items() if v is not None}}
            snip = ""
            if merged.get("dest_rate") is None:
                dr, snip = extract_precision_dest_rate(txt, is_undergrad=is_ug)
                if dr is not None:
                    merged["dest_rate"] = dr
            if merged.get("dest_rate") is not None:
                rec.update({
                    "status": "html_ok",
                    "text_len": len(txt),
                    "metrics": merged,
                    "audit_snippet": snip,
                })
                return rec

    rec["status"] = last_st
    return rec


def collect_beijing_gov_jobs(reg_map: dict[str, dict], have_t1_dest: set[tuple[str, int]]) -> list[dict[str, Any]]:
    """Harvest official Beijing Municipal Education Commission 2024 & 2025 vocational PDF hubs."""
    hubs = [
        (2024, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202503/t20250319_4038943.html"),
        (2025, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202605/t20260507_4639748.html"),
    ]
    bj_vocs = [u for u, r in reg_map.items() if r.get("province", "").startswith("北京") and r.get("level") == "专科"]
    # Also include newly upgraded Beijing vocational universities
    bj_all = [u for u, r in reg_map.items() if r.get("province", "").startswith("北京")]
    jobs = []
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    for yr, url in hubs:
        try:
            r = sess.get(url, timeout=20, verify=False)
            if r.status_code != 200:
                continue
            r.encoding = "utf-8"
            soup = BeautifulSoup(r.text, "html.parser")
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                if not href.lower().endswith(".pdf"):
                    continue
                txt = a.get_text(" ", strip=True)
                if any(e in txt for e in ENTERPRISE_HINTS):
                    continue
                # Match to official school name
                matched = None
                for u in bj_vocs + bj_all:
                    if u in txt or (u.replace("职业技术学院", "职业学院") in txt):
                        matched = u
                        break
                if not matched:
                    # Handle minor typos like "北京科技经管理学院" -> "北京科技经营管理学院"
                    for u in bj_all:
                        if len(u) >= 6 and u[:4] in txt and u[-2:] in txt:
                            matched = u
                            break
                if matched and (matched, yr) not in have_t1_dest:
                    jobs.append({
                        "group": "VOC" if reg_map[matched].get("level") == "专科" else "UG",
                        "bucket": "beijing_gov_hub",
                        "uni_name_cn": matched,
                        "uni_tier": reg_map[matched].get("uni_tier", ""),
                        "province": "北京",
                        "cohort_year": yr,
                        "title": txt[:100],
                        "page_url": url,
                        "pdf_url": urljoin(url, href),
                    })
        except Exception as e:
            print(f"  WARN Beijing hub {yr}: {e}", flush=True)
    return jobs


def main() -> int:
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    have_t1_dest = {
        k for k, r in by_key.items() if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    # ==== STEP 1: Zero-Network Local Disk Re-Mine of ALL Existing 2024-2026 PDFs ====
    local_rescued: list[dict[str, Any]] = []
    local_checked = 0
    seen_local = set()

    local_sources = [
        ("UG", ROOT / "data/undergrad_quality/state/fetched_reports.jsonl"),
        ("VOC", ROOT / "data/vocational_2024_2025/state/fetched_voc_2024_2025.jsonl"),
        ("VOC", ROOT / "data/vocational_2024_2025/campaign_f_deep/fetched_voc_f.jsonl"),
    ]
    for grp, jp in local_sources:
        if not jp.exists():
            continue
        is_ug = grp == "UG"
        for ln in jp.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            yr = int(r.get("cohort_year") or 0)
            if yr not in (2024, 2025, 2026):
                continue
            uni = (r.get("uni_name_cn") or "").strip()
            if not uni or uni in inelig or (uni, yr) in have_t1_dest or (uni, yr) in seen_local:
                continue
            lp = r.get("local_pdf") or ""
            if not lp:
                continue
            pdf_path = ROOT / lp
            if not pdf_path.exists():
                continue
            seen_local.add((uni, yr))
            local_checked += 1
            m, tlen, snip = parse_pdf_full(pdf_path, yr, is_ug)
            if m.get("dest_rate") is not None or m.get("total_graduates") is not None:
                local_rescued.append({
                    "group": grp,
                    "source_bucket": "local_remine",
                    "uni_name_cn": uni,
                    "uni_tier": reg_map.get(uni, {}).get("uni_tier", r.get("uni_tier", "")),
                    "province": reg_map.get(uni, {}).get("province", r.get("province", "")),
                    "cohort_year": yr,
                    "title": r.get("title", ""),
                    "page_url": r.get("url") or r.get("page_url") or "",
                    "pdf_url": r.get("pdf_url") or r.get("url") or "",
                    "sha256": r.get("sha256") or "",
                    "local_pdf": lp,
                    "status": "pdf_ok" if m.get("dest_rate") is not None else "pdf_struct",
                    "text_len": tlen,
                    "metrics": m,
                    "audit_snippet": snip,
                })
                if m.get("dest_rate") is not None:
                    have_t1_dest.add((uni, yr))

    local_dest_hits = sum(1 for x in local_rescued if x["metrics"].get("dest_rate") is not None)
    print(f"[G-1 Step 1 Local Re-Mine] Checked {local_checked} local 2024-2026 PDFs -> rescued dest_rate={local_dest_hits} (total w/ struct={len(local_rescued)})", flush=True)

    # ==== STEP 2: Collect ALL Failed/Incomplete 2024-2026 URLs + Beijing Gov Hub ====
    url_jobs: dict[tuple[str, int], dict[str, Any]] = {}

    for bj in collect_beijing_gov_jobs(reg_map, have_t1_dest):
        k = (bj["uni_name_cn"], int(bj["cohort_year"]))
        url_jobs[k] = bj

    def _add_failed_jsonl(grp: str, jp: pathlib.Path, bucket: str) -> None:
        if not jp.exists():
            return
        for ln in jp.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            yr = int(r.get("cohort_year") or 0)
            if yr not in (2024, 2025, 2026):
                continue
            uni = (r.get("uni_name_cn") or "").strip()
            if not uni or uni in inelig or (uni, yr) in have_t1_dest or (uni, yr) in url_jobs:
                continue
            title = r.get("title") or ""
            if any(b in title for b in BAD_TITLE_WORDS):
                continue
            st = r.get("status") or ""
            err = str(r.get("error") or "")
            # Skip known permanent 404s or already-downloaded local PDFs
            if st in ("pdf_http_404",) or err == "HTTP_404":
                continue
            if r.get("local_pdf") and (ROOT / r["local_pdf"]).exists():
                continue
            pu = (r.get("pdf_url") or "").strip()
            pg = (r.get("page_url") or r.get("url") or "").strip()
            if not pu and not pg:
                continue
            url_jobs[(uni, yr)] = {
                "group": grp,
                "bucket": bucket,
                "uni_name_cn": uni,
                "uni_tier": reg_map.get(uni, {}).get("uni_tier", r.get("uni_tier", "")),
                "province": reg_map.get(uni, {}).get("province", r.get("province", "")),
                "cohort_year": yr,
                "title": title,
                "page_url": pg,
                "pdf_url": pu,
            }

    _add_failed_jsonl("VOC", ROOT / "data/vocational_2024_2025/state/fetched_voc_2024_2025.jsonl", "voc_state_retry")
    _add_failed_jsonl("VOC", ROOT / "data/vocational_2024_2025/campaign_f_deep/fetched_voc_f.jsonl", "voc_f_retry")
    _add_failed_jsonl("UG", ROOT / "data/undergrad_quality/state/fetched_reports.jsonl", "ug_state_retry")
    _add_failed_jsonl("UG", ROOT / "data/undergrad_quality/campaign_f/fetched_f.jsonl", "ug_f_retry")

    jobs_list = list(url_jobs.values())
    b_cnt = Counter((j["group"], j["bucket"]) for j in jobs_list)
    print(f"[G-1 Step 2 URL Rescue] Total unique 2024-2026 URL jobs={len(jobs_list)} | breakdown={dict(b_cnt)}", flush=True)

    rescued_net: list[dict[str, Any]] = []
    st_cnt = Counter()
    with open(G1_JSONL, "w", encoding="utf-8") as fout:
        for rec in local_rescued:
            fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
        fout.flush()

        done = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            futs = [ex.submit(_rescue_one_url_job, j) for j in jobs_list]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                rec = fut.result()
                st_cnt[rec["status"]] += 1
                rescued_net.append(rec)
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if done % 80 == 0 or done == len(jobs_list):
                    fout.flush()
                    print(f"  [{done}/{len(jobs_list)}] dt={time.time()-t0:.1f}s | {dict(st_cnt.most_common(8))}", flush=True)

    # ==== STEP 3: Clean Merge into Master Panel & Vocational 2024-2025 Table ====
    all_cands = local_rescued + [r for r in rescued_net if r["status"] in ("pdf_ok", "html_ok", "pdf_no_dest")]
    added = upgraded = filled_dest = enriched = 0
    by_grp_yr = Counter()
    voc_add_rows = []

    for rec in all_cands:
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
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

        if clean_m.get("dest_rate") is None and clean_m.get("total_graduates") is None:
            continue

        tag = f"{'undergrad' if rec['group']=='UG' else 'vocational'}_campaign_g1_{rec['source_bucket']}"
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
    if VOC_PQ.exists() and voc_add_rows:
        vdf = pd.read_parquet(VOC_PQ)
        existing = set(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))
        to_add = [vr for vr in voc_add_rows if (vr["uni_name_cn"], int(vr["cohort_year"])) not in existing]
        if to_add:
            vdf2 = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
            vdf2.to_parquet(VOC_PQ, index=False)
            vdf2.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            voc_new_cnt = len(to_add)

    print(
        f"\n[CAMPAIGN G-1 DONE in {time.time()-t0:.1f}s]\n"
        f"  added_new_T1={added} | upgraded_T2_to_T1={upgraded} | filled_T1_dest={filled_dest} | enriched={enriched}\n"
        f"  by_(group,year)={dict(sorted(by_grp_yr.items()))}\n"
        f"  voc_2024_2025_added={voc_new_cnt} | total_panel_rows={len(out_rows)}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
