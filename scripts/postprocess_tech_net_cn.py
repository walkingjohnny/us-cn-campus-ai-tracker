#!/usr/bin/env python3
"""
postprocess_tech_net_cn.py
==========================
Post-harvest excellence pipeline for the 2011-2023 tech.net.cn full-universe archive:
  - Stage `retry-failed`: Gently retries transient failures (`art_fetch_failed`,
    `pdf_download_fail_*`) across 2012-2023 (and 2011 `art_fetch_failed`) with
    generous 150s streaming cap, uploads newly recovered PDFs to Google Drive,
    and updates yearly metrics/fulltext Parquets.
  - Stage `ocr-scanned`: Checkpointed local `RapidOCR` pass over
    `/tmp/tech_net_cn_staging/scanned_queue/*.pdf` (front pages 1-4 + last 3 pages
    covering MOE Appendix Scorecard), injecting recovered OCR text into yearly
    fulltext Parquets.
  - Stage `reparse-and-consolidate`: Uniform upgraded `extract_vocational_metrics_v2()`
    across ALL 13 years (fixing 2023 early 6 provinces + 2012-2020 standalone `就业率`
    phrasing), regenerating yearly & master 2011-2023 Parquet/CSV/Audit deliverables,
    and uploading updated master tables to Google Drive.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import zipfile
from pathlib import Path
from typing import Any

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from harvest_tech_net_cn_all import (  # noqa: E402
    ALL_YEARS,
    GDRIVE_FOLDERS_JSON,
    GDRIVE_LEDGER_JSON,
    GDRIVE_TABLES_SUBFOLDER,
    HEADERS,
    INDEX_CSV,
    OUT_DIR,
    STAGING_ROOT,
    STATE_DIR,
    YEARLY_DIR,
    _clean_pct,
    _last_num_on_line,
    gdrive_run,
    get_ocr_engine,
)

OCR_JSONL = STATE_DIR / "ocr_scanned_results.jsonl"
SCANNED_QUEUE_DIR = STAGING_ROOT / "scanned_queue"


def _val_near_line(lines: list[str], idx: int, lo: float, hi: float, lookahead: int = 3) -> float | None:
    """Finds a numeric value on lines[idx] first, then looks ahead up to 3 lines for OCR/wrapped table cells."""
    v = _last_num_on_line(lines[idx], lo, hi)
    if v is not None:
        return v
    for step in range(1, lookahead + 1):
        if idx + step >= len(lines):
            break
        nxt = lines[idx + step].strip()
        if not nxt:
            continue
        # Skip pure unit tokens or row index tokens (e.g. "人", "%", "元")
        if nxt in ("人", "%", "％", "元", "个", "项", "门", "万元"):
            continue
        # Stop lookahead if we already entered the next Chinese metric label (4+ CJK chars without pure number)
        if len(re.findall(r"[\u4e00-\u9fff]", nxt)) >= 4 and not re.match(r"^\d+(?:\.\d+)?$", nxt):
            break
        v2 = _last_num_on_line(nxt, lo, hi)
        if v2 is not None:
            return v2
    return None


def extract_vocational_metrics_v2(text: str, index_year: int) -> dict[str, Any]:
    """
    Upgraded standardized MOE Vocational Quality Annual Report parser (v2):
      1. Priority 1: MOE Appendix Scorecard (`表 1 人才培养质量计分卡` — LAST occurrence),
         handling both horizontal `pdftotext -layout` rows and vertical `RapidOCR` cells.
      2. Priority 2: Full-text narrative extraction including 2011-2020 standalone `就业率`
         phrasing (excluding `对口/留省/省内/本地/创业/升学/专业就业率`) and graduate/employed counts.
    """
    out: dict[str, Any] = {
        "detected_cohort_year": None,
        "has_scorecard": int("计分卡" in text),
        "total_graduates": None,
        "full_time_students": None,
        "dest_rate": None,
        "home_prov_emp_rate": None,
        "major_match_rate": None,
        "monthly_income_rmb": None,
        "employer_satisfaction": None,
        "further_study_rate": None,
        "soe_emp_rate": None,
        "it_tech_ind_rate": None,
    }
    if not text or len(text) < 60:
        return out

    compact = re.sub(r"[ \t]+", " ", text)

    # Detect explicit graduating cohort year (e.g., 2023届 / 2020届)
    m_coh = re.findall(r"(201\d|202[0-5])\s*届", compact[:35000])
    if m_coh:
        cands = [int(y) for y in m_coh if index_year - 2 <= int(y) <= index_year]
        if cands:
            out["detected_cohort_year"] = max(cands)

    # --- PRIORITY 1: MOE Appendix Scorecard (`表 1 计分卡` / `人才培养质量计分卡`) ---
    sc_idx = compact.rfind("计分卡")
    if sc_idx != -1:
        sc_block = compact[sc_idx : sc_idx + 4800]
        sc_lines = [ln.strip() for ln in sc_block.splitlines() if ln.strip()]
        sc_grads = None
        sc_placed = None
        sc_fs = None
        for i_ln, s in enumerate(sc_lines):
            if ("毕业生人数" in s or "毕业生总数" in s) and "升学" not in s and "落实" not in s and sc_grads is None:
                v = _val_near_line(sc_lines, i_ln, 100, 35000)
                if v is not None:
                    sc_grads = int(round(v))
            elif ("毕业去向落实人数" in s or "就业人数" in s) and "升学" not in s and "产业" not in s and sc_placed is None:
                v = _val_near_line(sc_lines, i_ln, 80, 35000)
                if v is not None:
                    sc_placed = int(round(v))
            elif ("毕业生升学人数" in s or "专升本人数" in s or "升入本科人数" in s) and sc_fs is None:
                v = _val_near_line(sc_lines, i_ln, 1, 20000)
                if v is not None:
                    sc_fs = int(round(v))
            elif ("本省去向落实率" in s or "留省" in s or "省内就业" in s or "本地就业" in s) and out["home_prov_emp_rate"] is None:
                v = _val_near_line(sc_lines, i_ln, 5.0, 100.0)
                if v is not None:
                    out["home_prov_emp_rate"] = round(v / 100.0, 4)
            elif ("月收入" in s) and out["monthly_income_rmb"] is None:
                v = _val_near_line(sc_lines, i_ln, 1500.0, 18000.0)
                if v is not None:
                    out["monthly_income_rmb"] = round(v, 1)
            elif ("毕业去向落实率" in s or "就业率" in s) and "本省" not in s and "留" not in s and "对口" not in s and out["dest_rate"] is None:
                v = _val_near_line(sc_lines, i_ln, 50.0, 100.0)
                if v is not None:
                    out["dest_rate"] = round(v / 100.0, 4)
            elif ("专业对口" in s or "专业相关" in s) and out["major_match_rate"] is None:
                v = _val_near_line(sc_lines, i_ln, 10.0, 100.0)
                if v is not None:
                    out["major_match_rate"] = round(v / 100.0, 4)
            elif ("用人单位满意度" in s) and out["employer_satisfaction"] is None:
                v = _val_near_line(sc_lines, i_ln, 50.0, 100.0)
                if v is not None:
                    out["employer_satisfaction"] = round(v / 100.0, 4)

        if sc_grads is not None:
            out["total_graduates"] = sc_grads
            if out["dest_rate"] is None and sc_placed is not None and 0.50 <= (sc_placed / sc_grads) <= 1.005:
                out["dest_rate"] = round(min(sc_placed / sc_grads, 1.0), 4)
            if out["further_study_rate"] is None and sc_fs is not None and 0.005 <= (sc_fs / sc_grads) <= 0.85:
                out["further_study_rate"] = round(sc_fs / sc_grads, 4)

    # --- PRIORITY 2: Full-Text Narrative Extraction ---
    if out["total_graduates"] is None:
        grad_pats = [
            r"(?:应届|全日制|高职|普通)?毕业生(?:总数|总计|人数|共计|共|规模)?(?:为|达|有|约|：|:)?\s*(\d{3,5})\s*(?:人|名)",
            r"共有(?:高职|全日制|应届)?毕业生\s*(\d{3,5})\s*(?:人|名)",
            r"20[12]\d\s*届(?:高职|专科|全日制)?毕业生(?:共|有|人数为|总数为|合计)?\s*(\d{3,5})\s*(?:人|名)",
        ]
        for pat in grad_pats:
            for m in re.finditer(pat, compact):
                n = int(m.group(1))
                if 100 <= n <= 35000:
                    out["total_graduates"] = n
                    break
            if out["total_graduates"] is not None:
                break

    for pat in [
        r"全日制(?:高职|专科|普通)?在校生(?:规模|人数|总数|达|共|有|约|为|：|:)?\s*(\d{3,5})\s*(?:人|名)",
        r"全日制在校生数[^\d]{0,12}(\d{3,5})",
    ]:
        m = re.search(pat, compact[:60000])
        if m:
            n = int(m.group(1))
            if 300 <= n <= 60000:
                out["full_time_students"] = n
                break

    if out["dest_rate"] is None:
        dest_pats = [
            r"(?:总体|年终|年度|最终|毕业生|应届毕业生|高职毕业生|学校|学院|我校|我院)毕业去向落实率(?:为|达|达到|稳定在|保持在|高达|约|：|:|\s)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"毕业去向落实率(?:为|达|达到|稳定在|保持在|高达|约|：|:|\s)\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"(?:年终|总体|最终|年度|毕业生|应届毕业生|高职毕业生|学院|学校|我校|我院|全院|全校)就业率(?:为|达|达到|稳定在|保持在|高达|约|：|:|\s)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"(?:初次|年底|毕业半年后)就业率(?:为|达|达到|稳定在|保持在|高达|约|：|:|\s)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"就业去向落实率(?:为|达|达到|约|：|:|\s)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"去向落实率[^\d%\n]{0,18}(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"毕业生就业率[^\d%\n]{0,18}(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"落实率为\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            # Standalone `就业率` (explicitly excluding sub-rates like 对口/省内/留省/本地/创业/升学/专业就业率)
            r"(?<![对口省内本地留省创业升学专业口率均])就业率(?:为|达|达到|稳定在|保持在|高达|约|：|:|\s)\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"(?<![对口省内本地留省创业升学专业口率均])就业率[^\d%\n]{0,14}(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
        ]
        for pat in dest_pats:
            for m in re.finditer(pat, compact):
                ctx_before = compact[max(0, m.start() - 10) : m.start()]
                if any(bad in ctx_before for bad in ("对口", "留省", "省内", "本地", "本省", "区域", "创业", "专业", "困难", "建档", "贫困", "农村", "平均")):
                    continue
                v = _clean_pct(m.group(1), 50.0, 100.0)
                if v is not None:
                    out["dest_rate"] = v
                    break
            if out["dest_rate"] is not None:
                break

    if out["dest_rate"] is None and out["total_graduates"] is not None:
        m_emp = re.search(r"(?:已就业|实现就业|就业人数|毕业去向落实人数)(?:为|达|共|有|：|:)?\s*(\d{2,5})\s*(?:人|名)", compact[:40000])
        if m_emp:
            emp_n = int(m_emp.group(1))
            ratio = emp_n / out["total_graduates"]
            if 0.55 <= ratio <= 1.005:
                out["dest_rate"] = round(min(ratio, 1.0), 4)

    if out["home_prov_emp_rate"] is None:
        for pat in [
            r"(?:留省|省内|本省|留在.{1,4}省|本地|留.{1,3})就业(?:率|比例|占比)(?:为|达|达到|约|：|:)?\s*(\d{1,3}(?:\.\d{1,2})?)\s*[%％]",
            r"毕业生(?:省内|本省|本地)就业(?:率|比例)?[^\d%\n]{0,16}(\d{1,3}(?:\.\d{1,2})?)\s*[%％]",
        ]:
            m = re.search(pat, compact)
            if m:
                v = _clean_pct(m.group(1), 5.0, 100.0)
                if v is not None:
                    out["home_prov_emp_rate"] = v
                    break

    if out["major_match_rate"] is None:
        for pat in [
            r"(?:专业对口率|就业对口率|专业相关度|工作与专业相关度)(?:为|达|达到|约|：|:)?\s*(\d{1,3}(?:\.\d{1,2})?)\s*[%％]",
            r"对口就业率(?:为|达|达到|约|：|:)?\s*(\d{1,3}(?:\.\d{1,2})?)\s*[%％]",
        ]:
            m = re.search(pat, compact)
            if m:
                v = _clean_pct(m.group(1), 10.0, 100.0)
                if v is not None:
                    out["major_match_rate"] = v
                    break

    if out["monthly_income_rmb"] is None:
        for pat in [
            r"(?:毕业半年后|毕业生|平均|初次就业)?月(?:均)?收入(?:为|达|达到|约|：|:)?\s*(\d{4,5}(?:\.\d{1,2})?)\s*元",
            r"(?:平均|起薪|初次)月薪(?:为|达|达到|约|：|:)?\s*(\d{4,5}(?:\.\d{1,2})?)\s*元",
        ]:
            m = re.search(pat, compact)
            if m:
                try:
                    inc = float(m.group(1))
                    if 1500.0 <= inc <= 18000.0:
                        out["monthly_income_rmb"] = round(inc, 1)
                        break
                except Exception:
                    pass

    if out["employer_satisfaction"] is None:
        m_sat = re.search(r"用人单位(?:总体|综合)?满意度(?:为|达|达到|约|：|:)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]", compact)
        if m_sat:
            out["employer_satisfaction"] = _clean_pct(m_sat.group(1), 50.0, 100.0)

    if out["further_study_rate"] is None:
        m_fs = re.search(r"(?:专升本|升学|升本)(?:比例|占比|率)(?:为|达|达到|约|：|:)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", compact)
        if m_fs:
            out["further_study_rate"] = _clean_pct(m_fs.group(1), 0.5, 85.0)

    m_soe = re.search(r"国有企业[^\d%\n]{0,20}(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", compact)
    if m_soe:
        out["soe_emp_rate"] = _clean_pct(m_soe.group(1), 0.5, 90.0)

    m_it = re.search(r"信息传输[、,，]?软件和信息技术服务业[^\d%\n]{0,20}(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", compact)
    if m_it:
        out["it_tech_ind_rate"] = _clean_pct(m_it.group(1), 0.5, 70.0)

    return out


def stage_retry_failed(workers: int = 12, max_runtime: int = 400, years: list[int] | None = None) -> dict[str, Any]:
    """Retries transient failures across selected years with generous timeouts."""
    folders = json.loads(GDRIVE_FOLDERS_JSON.read_text(encoding="utf-8"))
    subfolders = folders.get("subfolders", {})
    gdrive_ledger = json.loads(GDRIVE_LEDGER_JSON.read_text(encoding="utf-8"))

    tls = threading.local()

    def get_sess() -> requests.Session:
        if not hasattr(tls, "s"):
            s = requests.Session()
            s.headers.update(HEADERS)
            adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
            s.mount("https://", adapter)
            s.mount("http://", adapter)
            tls.s = s
        return tls.s

    t0 = time.time()
    total_recovered = 0
    total_attempted = 0
    per_year_rec: dict[str, int] = {}

    for yr in (years or ALL_YEARS):
        if time.time() - t0 > max_runtime:
            print(f"[Retry Checkpoint] Wall-clock budget reached before year {yr}", flush=True)
            break
        m_path = YEARLY_DIR / f"tech_net_cn_metrics_{yr}.parquet"
        t_path = YEARLY_DIR / f"tech_net_cn_fulltext_{yr}.parquet"
        m_df = pd.read_parquet(m_path)
        t_df = pd.read_parquet(t_path)

        if yr == 2011:
            retry_mask = m_df["status"].isin(["art_fetch_failed"])
        else:
            retry_mask = m_df["status"].isin(["art_fetch_failed", "pdf_download_fail_200", "pdf_download_fail_err"])

        cand_idx = m_df[retry_mask].index.tolist()
        if not cand_idx:
            continue

        total_attempted += len(cand_idx)
        retry_dir = STAGING_ROOT / "retry" / str(yr)
        shutil.rmtree(retry_dir, ignore_errors=True)
        retry_dir.mkdir(parents=True, exist_ok=True)

        rows_to_try = [(idx, m_df.loc[idx].to_dict()) for idx in cand_idx]

        def retry_one(item: tuple[int, dict[str, Any]]) -> tuple[int, dict[str, Any] | None, str | None, str]:
            idx, row = item
            sess = get_sess()
            art_url = str(row["art_url"])
            pdf_url = str(row["pdf_url"]) if pd.notna(row.get("pdf_url")) and str(row.get("pdf_url")).startswith("http") else None
            school = str(row["school_name"])
            reg = str(row["region"])
            art_id = str(row["art_id"])

            if not pdf_url:
                for att in range(3):
                    try:
                        r = sess.get(art_url, timeout=(12, 25))
                        r.encoding = "utf-8"
                        if r.status_code != 200:
                            time.sleep(1.5 * (att + 1))
                            continue
                        m_pdf = re.search(r'["\']([^"\']*?\.pdf(?:\?[^"\']*)?)["\']', r.text, re.I) or re.search(r'([^\s"\'<>]+\.pdf)', r.text, re.I)
                        if m_pdf:
                            raw_rel = m_pdf.group(1).strip()
                            pdf_url = raw_rel if raw_rel.startswith("http") else urllib.parse.urljoin("https://www.tech.net.cn/column_rcpy/", raw_rel)
                            sp = urllib.parse.urlsplit(pdf_url)
                            clean_path = urllib.parse.quote(urllib.parse.unquote(sp.path), safe="/:@!$&'()*+,;=-._~")
                            pdf_url = urllib.parse.urlunsplit((sp.scheme, sp.netloc, clean_path, sp.query, sp.fragment))
                            break
                        else:
                            m_doc = re.search(r'["\']([^"\']*?\.docx?)["\']', r.text, re.I)
                            return idx, None, None, ("doc_only" if m_doc else "no_pdf_link")
                    except Exception:
                        time.sleep(2.0 * (att + 1))
                if not pdf_url:
                    return idx, None, None, "art_fetch_failed"

            raw_bytes = None
            last_http = None
            for att in range(2):
                try:
                    dl_t0 = time.time()
                    with sess.get(pdf_url, timeout=(12, 35), stream=True) as r2:
                        last_http = r2.status_code
                        if r2.status_code == 404:
                            break
                        if r2.status_code != 200:
                            time.sleep(2.0)
                            continue
                        ct = (r2.headers.get("Content-Type") or "").lower()
                        if "text/html" in ct:
                            # Soft-404 HTML homepage redirect on tech.net.cn
                            return idx, None, None, "soft_404_html"
                        chunks = []
                        aborted = False
                        for ch in r2.iter_content(chunk_size=131072):
                            if ch:
                                chunks.append(ch)
                            if time.time() - dl_t0 > 140:
                                aborted = True
                                break
                        if not aborted:
                            data = b"".join(chunks)
                            if len(data) >= 2048 and b"%PDF" in data[:1024]:
                                raw_bytes = data
                                break
                            elif b"<!DOCTYPE html" in data[:256] or b"<html" in data[:256]:
                                return idx, None, None, "soft_404_html"
                except Exception:
                    time.sleep(2.0)

            if not raw_bytes:
                return idx, None, None, f"pdf_download_fail_{last_http or 'err'}"

            sha = hashlib.sha256(raw_bytes).hexdigest()
            safe_school = re.sub(r"[^\w\u4e00-\u9fff-]+", "_", school)[:45]
            pdf_fname = f"{yr}_{reg}_{safe_school}_{art_id}_{sha[:8]}.pdf"
            pdf_path = retry_dir / pdf_fname
            pdf_path.write_bytes(raw_bytes)

            full_text = ""
            ext_mode = "pdftotext"
            try:
                p_res = subprocess.run(["pdftotext", "-layout", str(pdf_path), "-"], capture_output=True, text=True, timeout=35)
                full_text = p_res.stdout or ""
            except Exception:
                ext_mode = "pdftotext_timeout"

            if len(full_text.strip()) < 300:
                ext_mode = "scanned_deferred"
                SCANNED_QUEUE_DIR.mkdir(parents=True, exist_ok=True)
                shutil.copy2(pdf_path, SCANNED_QUEUE_DIR / pdf_fname)

            metrics = extract_vocational_metrics_v2(full_text, yr)
            upd = {
                "pdf_url": pdf_url,
                "status": "ok",
                "file_size_bytes": len(raw_bytes),
                "sha256": sha,
                "pdf_filename": pdf_fname,
                "text_chars": len(full_text),
                "extraction_mode": ext_mode,
                **metrics,
            }
            return idx, upd, full_text, "ok"

        recovered_this_yr = 0
        status_updates = 0
        with ThreadPoolExecutor(max_workers=workers) as ex:
            for idx, upd, ftxt, new_status in ex.map(retry_one, rows_to_try):
                if upd is not None:
                    for k, v in upd.items():
                        m_df.at[idx, k] = v
                    for k in ("pdf_url", "status", "file_size_bytes", "sha256", "pdf_filename", "text_chars", "extraction_mode"):
                        t_df.at[idx, k] = upd[k]
                    t_df.at[idx, "full_text"] = ftxt
                    recovered_this_yr += 1
                elif new_status != m_df.at[idx, "status"]:
                    m_df.at[idx, "status"] = new_status
                    t_df.at[idx, "status"] = new_status
                    status_updates += 1

        ok_pdfs = sorted(retry_dir.glob("*.pdf"))
        if ok_pdfs:
            zip_name = f"{yr}_补抓恢复_{len(ok_pdfs)}份.zip"
            zip_path = STAGING_ROOT / "retry" / zip_name
            with zipfile.ZipFile(zip_path, mode="w", compression=zipfile.ZIP_STORED) as zf:
                for fp in ok_pdfs:
                    zf.write(fp, arcname=fp.name)
            up_res = gdrive_run(["mutate", "upload", str(zip_path), "--parent", subfolders[str(yr)]])
            fid = up_res.get("id")
            gdrive_ledger[f"{yr}__补抓恢复"] = {
                "year": yr,
                "region": "补抓恢复",
                "zip_name": zip_name,
                "n_pdfs": len(ok_pdfs),
                "zip_bytes": zip_path.stat().st_size,
                "gdrive_file_id": fid,
                "gdrive_url": f"https://drive.google.com/file/d/{fid}/view" if fid else None,
                "uploaded_at_epoch": int(time.time()),
            }
            for idx in cand_idx:
                if m_df.at[idx, "status"] == "ok" and pd.isna(m_df.at[idx, "gdrive_file_id"]):
                    m_df.at[idx, "gdrive_zip_name"] = zip_name
                    m_df.at[idx, "gdrive_file_id"] = fid
                    t_df.at[idx, "gdrive_zip_name"] = zip_name
                    t_df.at[idx, "gdrive_file_id"] = fid
            zip_path.unlink(missing_ok=True)

        shutil.rmtree(retry_dir, ignore_errors=True)
        if recovered_this_yr > 0 or status_updates > 0:
            m_df.to_parquet(m_path, index=False, compression="zstd")
            t_df.to_parquet(t_path, index=False, compression="zstd")
            GDRIVE_LEDGER_JSON.write_text(json.dumps(gdrive_ledger, ensure_ascii=False, indent=2), encoding="utf-8")

        total_recovered += recovered_this_yr
        per_year_rec[str(yr)] = recovered_this_yr
        print(f"  [Retry {yr}] tried={len(cand_idx):3d} -> recovered={recovered_this_yr:3d} (status_clarified={status_updates:3d})", flush=True)

    res = {"total_attempted": total_attempted, "total_recovered": total_recovered, "per_year": per_year_rec}
    print(f"[Retry Summary] {json.dumps(res, ensure_ascii=False)}", flush=True)
    return res


def _get_pdf_pages(pdf_path: Path) -> int:
    try:
        r = subprocess.run(["pdfinfo", str(pdf_path)], capture_output=True, text=True, timeout=15)
        m = re.search(r"Pages:\s*(\d+)", r.stdout or "")
        if m:
            return int(m.group(1))
    except Exception:
        pass
    return 6


def _ocr_one_pdf_worker(pdf_path_str: str) -> dict[str, Any]:
    """Worker-safe fast grayscale RapidOCR targeting MOE Appendix Scorecard (2018-2023) or Ch.1 employment pages."""
    pdf_path = Path(pdf_path_str)
    fname = pdf_path.name
    try:
        yr = int(fname[:4])
    except Exception:
        yr = 2020
    n_pages = _get_pdf_pages(pdf_path)
    tmp_dir = Path(tempfile.mkdtemp(prefix="tech_ocr_fb_"))
    try:
        engine = get_ocr_engine()
        chunks: list[str] = []
        found_scorecard = False

        if yr >= 2018 and n_pages > 6:
            # MOE Appendix Table 1 (人才培养质量计分卡) typically sits 3-7 pages from the end
            b_start = max(1, n_pages - 7)
            subprocess.run(
                ["pdftoppm", "-png", "-gray", "-r", "95", "-f", str(b_start), "-l", str(n_pages), str(pdf_path), str(tmp_dir / "back")],
                capture_output=True,
                timeout=35,
            )
            back_imgs = sorted(tmp_dir.glob("back*.png"))
            extra_after_sc = 0
            for img_p in back_imgs:
                res, _ = engine(str(img_p))
                if res:
                    txt = "\n".join(str(x[1]) for x in res if len(x) >= 2)
                    chunks.append(txt)
                    if "计分卡" in txt or ("毕业去向落实" in txt and "毕业生人数" in txt):
                        found_scorecard = True
                        extra_after_sc = 1
                        continue
                if found_scorecard:
                    if extra_after_sc > 0:
                        extra_after_sc -= 1
                    else:
                        break

        if not found_scorecard:
            # Fallback / pre-2018: OCR content pages 3..min(7, n_pages) (skipping cover & TOC)
            f_start = 3 if n_pages >= 5 else 1
            f_end = min(n_pages, f_start + 3)
            subprocess.run(
                ["pdftoppm", "-png", "-gray", "-r", "95", "-f", str(f_start), "-l", str(f_end), str(pdf_path), str(tmp_dir / "front")],
                capture_output=True,
                timeout=35,
            )
            for img_p in sorted(tmp_dir.glob("front*.png")):
                res, _ = engine(str(img_p))
                if res:
                    txt = "\n".join(str(x[1]) for x in res if len(x) >= 2)
                    chunks.append(txt)
                    if ("毕业去向落实率" in txt or "就业率" in txt) and ("%" in txt or "％" in txt):
                        break

        full_txt = "\n\n".join(chunks)
        return {"pdf_filename": fname, "ocr_chars": len(full_txt), "ocr_text": full_txt}
    except Exception:
        return {"pdf_filename": fname, "ocr_chars": 0, "ocr_text": ""}
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def stage_ocr_scanned(max_runtime: int = 400) -> dict[str, Any]:
    """Runs checkpointed 2-core local RapidOCR on deferred scanned PDFs (2023->2012) and injects into yearly Parquets."""
    from concurrent.futures import ProcessPoolExecutor, as_completed

    STATE_DIR.mkdir(parents=True, exist_ok=True)
    done_map: dict[str, str] = {}
    if OCR_JSONL.exists():
        for ln in OCR_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                obj = json.loads(ln)
                done_map[obj["pdf_filename"]] = obj["ocr_text"]

    # Prioritize: (0) 2023 scanned PDFs, (1) uncovered MOE schools, (2) remaining 2022..2012 descending
    panel_path = ROOT / "config" / "cn_uni_employment_panel.json"
    covered_unis = {r["uni_name_cn"] for r in json.loads(panel_path.read_text(encoding="utf-8"))} if panel_path.exists() else set()

    def _prio_key(p: Path):
        parts = p.name.split("_")
        yr_str = parts[0] if parts else "0000"
        sch = parts[2] if len(parts) >= 3 else ""
        is_2023 = 0 if yr_str == "2023" else 1
        is_uncov = 0 if sch not in covered_unis else 1
        return (is_2023, is_uncov, -int(yr_str) if yr_str.isdigit() else 0, p.name)

    pdfs = sorted(SCANNED_QUEUE_DIR.glob("*.pdf"), key=_prio_key) if SCANNED_QUEUE_DIR.exists() else []
    todo = [p for p in pdfs if p.name not in done_map]
    print(f"[OCR Scanned] queue={len(pdfs)} | already_done={len(done_map)} | todo={len(todo)}", flush=True)

    t0 = time.time()
    processed_this_run = 0
    hit_checkpoint = False

    if todo:
        # Process in small batches of 4 across 2 CPU cores so wall-clock checkpointing stays super responsive
        with OCR_JSONL.open("a", encoding="utf-8") as fout, ProcessPoolExecutor(max_workers=2) as pool:
            idx = 0
            while idx < len(todo):
                if time.time() - t0 > max_runtime:
                    hit_checkpoint = True
                    print(f"[OCR Checkpoint] Wall-clock budget ({max_runtime}s) reached after {processed_this_run} PDFs. Run again to finish.", flush=True)
                    break
                batch = todo[idx : idx + 4]
                idx += len(batch)
                futs = [pool.submit(_ocr_one_pdf_worker, str(p)) for p in batch]
                for fut in as_completed(futs):
                    rec = fut.result()
                    fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    fout.flush()
                    done_map[rec["pdf_filename"]] = rec["ocr_text"]
                    processed_this_run += 1
                print(
                    f"  [OCR Progress] +{processed_this_run} this run | total={len(done_map)}/{len(pdfs)} "
                    f"({time.time()-t0:.1f}s) | last={batch[-1].name[:42]}",
                    flush=True,
                )

    # Always inject all completed OCR texts into yearly fulltext Parquets after every wave!
    injected = 0
    for yr in ALL_YEARS:
        t_path = YEARLY_DIR / f"tech_net_cn_fulltext_{yr}.parquet"
        if not t_path.exists():
            continue
        t_df = pd.read_parquet(t_path)
        changed = False
        for idx_r, row in t_df[t_df["extraction_mode"] == "scanned_deferred"].iterrows():
            fn = row.get("pdf_filename")
            if fn and fn in done_map:
                ocr_txt = done_map[fn]
                if len(ocr_txt.strip()) > len(str(row.get("full_text") or "").strip()):
                    t_df.at[idx_r, "full_text"] = ocr_txt
                    t_df.at[idx_r, "text_chars"] = len(ocr_txt)
                t_df.at[idx_r, "extraction_mode"] = "rapidocr_front_back"
                changed = True
                injected += 1
        if changed:
            t_df.to_parquet(t_path, index=False, compression="zstd")

    status_tag = "CHECKPOINT" if hit_checkpoint else "COMPLETE"
    print(f"[OCR {status_tag}] Injected {injected} OCR texts into yearly fulltext Parquets (total_done={len(done_map)}/{len(pdfs)}).", flush=True)
    return {"status": status_tag, "processed_this_run": processed_this_run, "total_done": len(done_map), "total_queue": len(pdfs), "injected": injected}


def stage_reparse_and_consolidate(upload_gdrive: bool = True) -> dict[str, Any]:
    """Re-parses ALL 13 years uniformly with v2 parser, saves yearly + master tables, and uploads to Google Drive."""
    metric_cols = [
        "detected_cohort_year", "has_scorecard", "total_graduates", "full_time_students",
        "dest_rate", "home_prov_emp_rate", "major_match_rate", "monthly_income_rmb",
        "employer_satisfaction", "further_study_rate", "soe_emp_rate", "it_tech_ind_rate",
    ]
    all_yearly_metrics: list[pd.DataFrame] = []

    for yr in ALL_YEARS:
        m_path = YEARLY_DIR / f"tech_net_cn_metrics_{yr}.parquet"
        t_path = YEARLY_DIR / f"tech_net_cn_fulltext_{yr}.parquet"
        m_df = pd.read_parquet(m_path)
        t_df = pd.read_parquet(t_path)

        before_dest = int(m_df["dest_rate"].notna().sum())
        # Sync text_chars & extraction_mode from fulltext (post-OCR)
        m_df["text_chars"] = t_df["text_chars"].values
        m_df["extraction_mode"] = t_df["extraction_mode"].values
        m_df["status"] = t_df["status"].values

        parsed_rows = [
            extract_vocational_metrics_v2(txt if isinstance(txt, str) else "", yr)
            for txt in t_df["full_text"].tolist()
        ]
        p_df = pd.DataFrame(parsed_rows)
        for col in metric_cols:
            m_df[col] = p_df[col].values

        m_df.to_parquet(m_path, index=False, compression="zstd")
        after_dest = int(m_df["dest_rate"].notna().sum())
        print(f"  [Reparse {yr}] rows={len(m_df):4d} | ok={int((m_df['status']=='ok').sum()):4d} | dest_rate: {before_dest:4d} -> {after_dest:4d} ({after_dest-before_dest:+d})", flush=True)
        all_yearly_metrics.append(m_df)

    df = pd.concat(all_yearly_metrics, ignore_index=True)
    df = df.drop_duplicates(subset=["index_year", "region", "report_type", "school_name", "art_url"])
    df = df.sort_values(["index_year", "region", "report_type", "school_name"], ascending=[False, True, True, True]).reset_index(drop=True)

    master_pq = OUT_DIR / "tech_net_cn_all_2011_2023_metrics.parquet"
    master_csv = OUT_DIR / "tech_net_cn_all_2011_2023_metrics.csv"
    df.to_parquet(master_pq, index=False, compression="zstd")
    df.to_csv(master_csv, index=False, encoding="utf-8-sig")

    ok_df = df[df["status"] == "ok"]
    sch_ok = ok_df[ok_df["report_type"] == "school"]
    audit = {
        "total_indexed_rows": int(len(df)),
        "total_ok_pdfs": int(len(ok_df)),
        "school_ok_pdfs": int(len(sch_ok)),
        "provincial_ok_pdfs": int(len(ok_df[ok_df["report_type"] == "provincial"])),
        "unique_schools_with_pdf": int(sch_ok["school_name"].nunique()),
        "total_pdf_gb": round(float(ok_df["file_size_bytes"].sum()) / (1024 ** 3), 2),
        "non_null_metrics_school": {
            col: int(sch_ok[col].notna().sum())
            for col in ["total_graduates", "full_time_students", "dest_rate", "home_prov_emp_rate", "major_match_rate", "monthly_income_rmb", "employer_satisfaction", "further_study_rate", "soe_emp_rate", "it_tech_ind_rate"]
        },
        "extraction_modes_ok": ok_df["extraction_mode"].value_counts().to_dict(),
        "status_breakdown": df["status"].value_counts().to_dict(),
        "by_year": {
            str(yr): {
                "total_rows": int(len(g)),
                "ok_pdfs": int((g["status"] == "ok").sum()),
                "school_ok": int(((g["status"] == "ok") & (g["report_type"] == "school")).sum()),
                "dest_rate_parsed": int(g["dest_rate"].notna().sum()),
                "graduates_parsed": int(g["total_graduates"].notna().sum()),
                "income_parsed": int(g["monthly_income_rmb"].notna().sum()),
                "pdf_gb": round(float(g["file_size_bytes"].sum()) / (1024 ** 3), 2),
            }
            for yr, g in df.groupby("index_year")
        },
    }
    audit_path = OUT_DIR / "tech_net_cn_all_2011_2023_audit.json"
    audit_path.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    if upload_gdrive and GDRIVE_FOLDERS_JSON.exists():
        folders = json.loads(GDRIVE_FOLDERS_JSON.read_text(encoding="utf-8"))
        tbl_fid = folders.get("subfolders", {}).get(GDRIVE_TABLES_SUBFOLDER)
        if tbl_fid:
            for up_file in [master_pq, master_csv, audit_path, INDEX_CSV, GDRIVE_LEDGER_JSON]:
                if up_file.exists():
                    r = gdrive_run(["mutate", "upload", str(up_file), "--parent", tbl_fid])
                    print(f"  [GDrive Master Upload] {up_file.name} -> ID={r.get('id')}", flush=True)

    print("\n=== MASTER 2011-2023 AUDIT SUMMARY ===")
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return audit


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["retry-failed", "ocr-scanned", "reparse-and-consolidate"], required=True)
    ap.add_argument("--years", type=str, default="", help="Optional comma-separated years for retry-failed")
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--max-runtime", type=int, default=400)
    ap.add_argument("--no-gdrive", action="store_true")
    args = ap.parse_args()

    years = [int(x.strip()) for x in args.years.split(",") if x.strip()] if args.years else None

    if args.stage == "retry-failed":
        stage_retry_failed(workers=args.workers, max_runtime=args.max_runtime, years=years)
    elif args.stage == "ocr-scanned":
        stage_ocr_scanned(max_runtime=args.max_runtime)
    elif args.stage == "reparse-and-consolidate":
        stage_reparse_and_consolidate(upload_gdrive=not args.no_gdrive)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
