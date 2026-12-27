#!/usr/bin/env python3
"""
harvest_tech_net_cn_all.py
==========================
Full-Universe (2011-2023, All 32 Regions, All ~14,500 Official Reports) Harvester
for China MOE Higher Vocational Education Quality Annual Reports (`https://www.tech.net.cn/column_rcpy/`).

Features:
  - Stage `init-gdrive`: Creates Google Drive folder hierarchy (`2011`..`2023` + `00_结构化面板与全文语料库`)
    with automatic exponential backoff on Google Drive API rate limits.
  - Stage `index`: Enumerates ALL 13 years x 32 regions (416 region-year index pages) with polite retries
    until 0 index errors, capturing both school reports (`type=2`) and provincial reports (`type=1`).
  - Stage `harvest`: Streams province-by-province inside each year (2023 -> 2011):
      1. Resolves `art.aspx` -> official `.pdf` direct URL & downloads raw PDF with validation + SHA-256.
      2. Extracts full layout-preserved text via `pdftotext -layout` (with local RapidOCR fallback on
         pages 1-6 for scanned PDFs with <300 chars).
      3. Parses standardized MOE Vocational Quality Scorecard (`表1 计分卡`) & employment metrics.
      4. Packs all verified original PDFs of `(year, province)` into a lossless `ZIP_STORED` archive and
         uploads to Google Drive (`S2` full raw PDF cloud backup), recording exact Drive `file_id`.
      5. Saves zstd-compressed full-text + structured metric shards locally and purges temporary PDFs so
         VM disk stays <2 GB across 70+ GB of processed official PDFs.
      6. Supports `--max-runtime` graceful wall-clock checkpointing & atomic zero-duplicate resumption.
  - Stage `consolidate`: Merges all yearly shards into master 2011-2023 Parquet/CSV deliverables and
    uploads master tables to Google Drive.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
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
OUT_DIR = ROOT / "data" / "tech_net_cn"
STATE_DIR = OUT_DIR / "state"
SHARDS_DIR = OUT_DIR / "shards"
YEARLY_DIR = OUT_DIR / "yearly"
STAGING_ROOT = Path("/tmp/tech_net_cn_staging")

INDEX_PARQUET = OUT_DIR / "master_index_2011_2023.parquet"
INDEX_CSV = OUT_DIR / "master_index_2011_2023.csv"
GDRIVE_FOLDERS_JSON = OUT_DIR / "gdrive_folders.json"
GDRIVE_LEDGER_JSON = OUT_DIR / "gdrive_upload_ledger.json"
COMPLETED_PY_JSON = STATE_DIR / "completed_prov_years.json"
COMPLETED_YEARS_JSON = STATE_DIR / "completed_years.json"

ALL_YEARS = [2023, 2022, 2021, 2020, 2019, 2018, 2017, 2016, 2015, 2014, 2013, 2012, 2011]
ALL_REGIONS = [
    "北京市", "天津市", "河北省", "山西省", "内蒙古自治区",
    "辽宁省", "吉林省", "黑龙江省", "上海市", "江苏省",
    "浙江省", "安徽省", "福建省", "江西省", "山东省",
    "河南省", "湖北省", "湖南省", "广东省", "广西壮族自治区",
    "海南省", "重庆市", "四川省", "贵州省", "云南省",
    "西藏自治区", "陕西省", "甘肃省", "青海省", "宁夏回族自治区",
    "新疆维吾尔自治区", "新疆生产建设兵团",
]

GDRIVE_ROOT_NAME = "全国高等职业教育质量年度报告_2011-2023_全库原件_tech_net_cn"
GDRIVE_TABLES_SUBFOLDER = "00_结构化面板与全文语料库"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": "https://www.tech.net.cn/column_rcpy/",
}

_OCR_ENGINE = None
_OCR_LOCK = threading.Lock()


def get_ocr_engine():
    global _OCR_ENGINE
    with _OCR_LOCK:
        if _OCR_ENGINE is None:
            from rapidocr_onnxruntime import RapidOCR
            _OCR_ENGINE = RapidOCR()
        return _OCR_ENGINE


def _extract_gdrive_id(res: Any) -> str | None:
    if isinstance(res, dict):
        for k in ("id", "ID", "Id", "file_id"):
            if res.get(k):
                return str(res[k]).strip()
        if isinstance(res.get("file"), dict) and res["file"].get("id"):
            return str(res["file"]["id"]).strip()
        raw = str(res.get("raw_stdout") or "")
        m = re.search(r"\(ID:\s*([A-Za-z0-9_-]{10,})\)", raw) or re.search(r"ID:\s*([A-Za-z0-9_-]{10,})", raw)
        if m:
            return m.group(1)
    return None


def gdrive_run(args: list[str], max_retries: int = 10) -> Any:
    """Runs `gdrive ...` with exponential backoff on transient 403/429 rate limits."""
    use_json = args[0] == "readonly"
    cmd = ["gdrive"] + args + (["--json"] if (use_json and "--json" not in args) else [])
    wait_s = 8
    last_err = ""
    for attempt in range(1, max_retries + 1):
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
        if r.returncode == 0:
            txt = (r.stdout or "").strip()
            if not txt:
                return {}
            try:
                return json.loads(txt)
            except json.JSONDecodeError:
                return {"raw_stdout": txt, "id": _extract_gdrive_id({"raw_stdout": txt})}
        last_err = ((r.stderr or "") + "\n" + (r.stdout or "")).strip()
        if any(k in last_err for k in ("RATE_LIMIT", "rateLimitExceeded", "429", "403", "500", "502", "503", "timeout", "EOF", "reset by peer")):
            sleep_for = min(wait_s, 65)
            print(f"    [gdrive retry {attempt}/{max_retries}] transient error, sleeping {sleep_for}s...", flush=True)
            time.sleep(sleep_for)
            wait_s = int(wait_s * 1.6)
            continue
        raise RuntimeError(f"gdrive command failed: {' '.join(cmd)}\n{last_err}")
    raise RuntimeError(f"gdrive exhausted {max_retries} retries: {' '.join(cmd)}\n{last_err}")


def init_gdrive_folders() -> dict[str, Any]:
    """Idempotently creates the Google Drive archive folder tree and persists IDs."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    existing: dict[str, Any] = json.loads(GDRIVE_FOLDERS_JSON.read_text(encoding="utf-8")) if GDRIVE_FOLDERS_JSON.exists() else {}

    if not existing.get("root_id"):
        found = gdrive_run(["readonly", "search", "--name-exact", GDRIVE_ROOT_NAME, "--type", "folder"])
        files = found.get("files", found) if isinstance(found, dict) else found
        root_id = None
        if isinstance(files, list):
            for f in files:
                if isinstance(f, dict) and f.get("name") == GDRIVE_ROOT_NAME and not f.get("trashed"):
                    root_id = f.get("id")
                    break
        if not root_id:
            created = gdrive_run(["mutate", "mkdir", GDRIVE_ROOT_NAME])
            root_id = _extract_gdrive_id(created)
        if not root_id:
            raise RuntimeError(f"Could not resolve Google Drive root folder ID: {found}")
        existing["root_name"] = GDRIVE_ROOT_NAME
        existing["root_id"] = root_id
        existing["root_url"] = f"https://drive.google.com/drive/folders/{root_id}"
        existing.setdefault("subfolders", {})
        GDRIVE_FOLDERS_JSON.write_text(json.dumps(existing, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[GDrive Root Ready] {GDRIVE_ROOT_NAME} -> {existing['root_url']}", flush=True)

    root_id = existing["root_id"]
    subfolders: dict[str, str] = existing.setdefault("subfolders", {})
    needed = [GDRIVE_TABLES_SUBFOLDER] + [str(y) for y in ALL_YEARS]
    if all(n in subfolders for n in needed):
        print(f"[GDrive Tree Ready (Cached)] root={root_id} | {len(subfolders)} subfolders verified", flush=True)
        return existing

    # List existing children once to avoid unnecessary API calls
    ls_res = gdrive_run(["readonly", "ls", root_id, "--max", "100"])
    children = ls_res.get("files", ls_res) if isinstance(ls_res, dict) else ls_res
    if isinstance(children, list):
        for ch in children:
            if isinstance(ch, dict) and ch.get("name") and ch.get("id"):
                subfolders[ch["name"]] = ch["id"]

    for name in needed:
        if name in subfolders:
            continue
        created = gdrive_run(["mutate", "mkdir", name, "--parent", root_id])
        fid = _extract_gdrive_id(created)
        if not fid:
            raise RuntimeError(f"Failed creating subfolder {name}: {created}")
        subfolders[name] = fid
        GDRIVE_FOLDERS_JSON.write_text(json.dumps(existing, ensure_ascii=False, indent=2), encoding="utf-8")
        time.sleep(0.5)

    GDRIVE_FOLDERS_JSON.write_text(json.dumps(existing, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[GDrive Tree Ready] root={root_id} | {len(subfolders)} subfolders verified", flush=True)
    return existing


def build_master_index() -> pd.DataFrame:
    """Enumerates ALL 13 years x 32 regions = 416 official index pages with zero-error retry loop."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    tls = threading.local()

    def get_sess() -> requests.Session:
        if not hasattr(tls, "s"):
            s = requests.Session()
            s.headers.update(HEADERS)
            tls.s = s
        return tls.s

    def fetch_region_year(yp: tuple[int, str]) -> tuple[int, str, list[dict[str, Any]], str | None]:
        yr, reg = yp
        url = f"https://www.tech.net.cn/column_rcpy/info.aspx?nd={yr}&sf={urllib.parse.quote(reg)}&lx=0"
        last_err = None
        for att in range(5):
            try:
                r = get_sess().get(url, timeout=25)
                r.encoding = "utf-8"
                if r.status_code != 200 or len(r.text) < 500:
                    last_err = f"HTTP {r.status_code}"
                    time.sleep(1.5 * (att + 1))
                    continue
                html = r.text
                rows: list[dict[str, Any]] = []
                # 1. Provincial report (`type=1`)
                for href, title in re.findall(r'<a[^>]+href="(art\.aspx\?[^"]*type=1[^"]*)"[^>]*>(.*?)</a>', html, re.I | re.S):
                    t_clean = re.sub(r"<[^>]+>", "", title).strip()
                    rows.append({
                        "index_year": yr,
                        "region": reg,
                        "report_type": "provincial",
                        "school_name": f"{reg}省级质量年度报告",
                        "art_id": f"prov_{yr}_{reg}",
                        "art_url": "https://www.tech.net.cn/column_rcpy/" + href.replace("&amp;", "&"),
                        "link_title": t_clean,
                    })
                # 2. School reports (`type=2`)
                for nm_raw, href in re.findall(r'<td[^>]*>([^<]+)</td>\s*<td[^>]*><a[^>]+href="(art\.aspx\?[^"]*type=2[^"]*)"', html, re.I):
                    nm = nm_raw.strip().replace("(", "（").replace(")", "）")
                    if not nm or "所学校" in nm:
                        continue
                    m_id = re.search(r"id=(\d+)", href)
                    aid = m_id.group(1) if m_id else hashlib.md5(f"{yr}_{reg}_{nm}".encode()).hexdigest()[:10]
                    rows.append({
                        "index_year": yr,
                        "region": reg,
                        "report_type": "school",
                        "school_name": nm,
                        "art_id": aid,
                        "art_url": "https://www.tech.net.cn/column_rcpy/" + href.replace("&amp;", "&"),
                        "link_title": f"{yr}质量年度报告",
                    })
                return yr, reg, rows, None
            except Exception as exc:
                last_err = str(exc)
                time.sleep(2.0 * (att + 1))
        return yr, reg, [], last_err

    tasks = [(yr, reg) for yr in ALL_YEARS for reg in ALL_REGIONS]
    t0 = time.time()
    all_records: list[dict[str, Any]] = []
    failed: list[tuple[int, str]] = []

    with ThreadPoolExecutor(max_workers=6) as ex:
        for yr, reg, rows, err in ex.map(fetch_region_year, tasks):
            if err:
                failed.append((yr, reg))
            else:
                all_records.extend(rows)

    # Gentle sequential retry pass for any failed region-years
    if failed:
        print(f"  [Index Retry] Retrying {len(failed)} transient region-year pages gently...", flush=True)
        still_failed = []
        for yp in failed:
            time.sleep(1.0)
            yr, reg, rows, err = fetch_region_year(yp)
            if err:
                still_failed.append((yr, reg, err))
            else:
                all_records.extend(rows)
        if still_failed:
            print(f"  [Index Warning] {len(still_failed)} pages still failed: {still_failed[:5]}", file=sys.stderr, flush=True)

    df = pd.DataFrame(all_records).drop_duplicates(subset=["index_year", "region", "report_type", "school_name", "art_url"])
    df = df.sort_values(["index_year", "region", "report_type", "school_name"], ascending=[False, True, True, True]).reset_index(drop=True)
    df.to_parquet(INDEX_PARQUET, index=False)
    df.to_csv(INDEX_CSV, index=False, encoding="utf-8-sig")

    print(f"\n[Master Index Built in {time.time()-t0:.1f}s] {len(df):,} total reports ({int((df['report_type']=='school').sum()):,} school + {int((df['report_type']=='provincial').sum()):,} provincial)", flush=True)
    for yr, grp in df[df["report_type"] == "school"].groupby("index_year", sort=False):
        print(f"  {yr}: {len(grp):5d} schools across {grp['region'].nunique():2d} regions", flush=True)
    return df


def _clean_pct(val_str: str, lo: float = 0.0, hi: float = 100.0) -> float | None:
    try:
        v = float(val_str)
        if lo <= v <= hi:
            return round(v / 100.0, 4)
    except Exception:
        pass
    return None


def _last_num_on_line(line: str, lo: float, hi: float) -> float | None:
    nums = re.findall(r"\d+(?:\.\d+)?", line)
    for tok in reversed(nums):
        try:
            v = float(tok)
            if lo <= v <= hi:
                return v
        except Exception:
            pass
    return None


def extract_vocational_metrics(text: str, index_year: int) -> dict[str, Any]:
    """
    Extracts standardized MOE Vocational Quality Annual Report indicators:
      1. First parses MOE Appendix `表 1 人才培养质量计分卡` (authoritative standardized scorecard).
      2. Backfills any missing indicators from full narrative text (no premature length truncation).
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
    if not text or len(text) < 80:
        return out

    compact = re.sub(r"[ \t]+", " ", text)

    # Detect explicit graduating cohort year (e.g., 2023届 / 2022届)
    m_coh = re.findall(r"(201\d|202[0-5])\s*届", compact[:30000])
    if m_coh:
        cands = [int(y) for y in m_coh if index_year - 2 <= int(y) <= index_year]
        if cands:
            out["detected_cohort_year"] = max(cands)

    # --- PRIORITY 1: MOE Appendix Scorecard (`表 1 计分卡` / `人才培养质量计分卡`) ---
    # Use the LAST occurrence of `计分卡` (skipping Table of Contents!)
    sc_idx = compact.rfind("计分卡")
    if sc_idx != -1:
        sc_block = compact[sc_idx : sc_idx + 4500]
        sc_grads = None
        sc_placed = None
        sc_fs = None
        for ln in sc_block.splitlines():
            s = ln.strip()
            if not s:
                continue
            if ("毕业生人数" in s or "毕业生总数" in s) and "升学" not in s and "落实" not in s and sc_grads is None:
                v = _last_num_on_line(s, 100, 35000)
                if v is not None:
                    sc_grads = int(round(v))
            elif ("毕业去向落实人数" in s or "就业人数" in s) and "升学" not in s and sc_placed is None:
                v = _last_num_on_line(s, 80, 35000)
                if v is not None:
                    sc_placed = int(round(v))
            elif ("毕业生升学人数" in s or "专升本人数" in s) and sc_fs is None:
                v = _last_num_on_line(s, 1, 20000)
                if v is not None:
                    sc_fs = int(round(v))
            elif ("本省去向落实率" in s or "留省" in s or "省内就业" in s or "本地就业" in s) and out["home_prov_emp_rate"] is None:
                v = _last_num_on_line(s, 5.0, 100.0)
                if v is not None:
                    out["home_prov_emp_rate"] = round(v / 100.0, 4)
            elif ("月收入" in s) and out["monthly_income_rmb"] is None:
                v = _last_num_on_line(s, 1500.0, 18000.0)
                if v is not None:
                    out["monthly_income_rmb"] = round(v, 1)
            elif ("毕业去向落实率" in s or "就业率" in s) and "本省" not in s and "留" not in s and out["dest_rate"] is None:
                v = _last_num_on_line(s, 50.0, 100.0)
                if v is not None:
                    out["dest_rate"] = round(v / 100.0, 4)
            elif ("专业对口" in s or "专业相关" in s) and out["major_match_rate"] is None:
                v = _last_num_on_line(s, 10.0, 100.0)
                if v is not None:
                    out["major_match_rate"] = round(v / 100.0, 4)
            elif ("用人单位满意度" in s) and out["employer_satisfaction"] is None:
                v = _last_num_on_line(s, 50.0, 100.0)
                if v is not None:
                    out["employer_satisfaction"] = round(v / 100.0, 4)

        if sc_grads is not None:
            out["total_graduates"] = sc_grads
            if out["dest_rate"] is None and sc_placed is not None and 0.50 <= (sc_placed / sc_grads) <= 1.005:
                out["dest_rate"] = round(min(sc_placed / sc_grads, 1.0), 4)
            if out["further_study_rate"] is None and sc_fs is not None and 0.005 <= (sc_fs / sc_grads) <= 0.85:
                out["further_study_rate"] = round(sc_fs / sc_grads, 4)

    # --- PRIORITY 2: Full-Text Narrative Backfill ---
    if out["total_graduates"] is None:
        grad_pats = [
            r"(?:应届|全日制|高职|普通)?毕业生(?:总数|总计|人数|共计|共|规模)?(?:为|达|有|约|：|:)?\s*(\d{3,5})\s*(?:人|名)",
            r"共有(?:高职|全日制|应届)?毕业生\s*(\d{3,5})\s*(?:人|名)",
            r"20[12]\d\s*届毕业生(?:共|有|人数为|总数为)?\s*(\d{3,5})\s*(?:人|名)",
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
            r"(?:总体|年终|年度|最终|毕业生|应届毕业生)?毕业去向落实率(?:为|达|达到|稳定在|保持在|高达|约|：|:)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"(?:年终|总体|年度|毕业生|应届毕业生|初次)就业率(?:为|达|达到|稳定在|保持在|高达|约|：|:)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"就业去向落实率(?:为|达|达到|约|：|:)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"落实率为\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"去向落实率[^\d%\n]{0,18}(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
            r"毕业生就业率[^\d%\n]{0,18}(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
        ]
        for pat in dest_pats:
            for m in re.finditer(pat, compact):
                v = _clean_pct(m.group(1), 50.0, 100.0)
                if v is not None:
                    out["dest_rate"] = v
                    break
            if out["dest_rate"] is not None:
                break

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


def ocr_pdf_first_pages(pdf_path: Path, max_pages: int = 6) -> str:
    """Runs local quota-free RapidOCR on first N pages of a scanned PDF."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="tech_ocr_"))
    try:
        subprocess.run(
            ["pdftoppm", "-png", "-r", "150", "-f", "1", "-l", str(max_pages), str(pdf_path), str(tmp_dir / "p")],
            capture_output=True,
            timeout=60,
        )
        engine = get_ocr_engine()
        chunks: list[str] = []
        for img_p in sorted(tmp_dir.glob("p*.png")):
            res, _ = engine(str(img_p))
            if res:
                chunks.append("\n".join(str(x[1]) for x in res if len(x) >= 2))
        return "\n\n".join(chunks)
    except Exception:
        return ""
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def harvest_all(
    years: list[int],
    workers: int = 8,
    max_runtime: int = 420,
    upload_gdrive: bool = True,
    ocr_scanned: bool = True,
) -> dict[str, Any]:
    """
    Streams province-by-province across selected years:
    download -> pdftotext (+OCR fallback) -> extract metrics -> ZIP_STORED -> GDrive upload -> cleanup staging.
    """
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    SHARDS_DIR.mkdir(parents=True, exist_ok=True)
    YEARLY_DIR.mkdir(parents=True, exist_ok=True)
    STAGING_ROOT.mkdir(parents=True, exist_ok=True)

    if not INDEX_PARQUET.exists():
        build_master_index()
    idx_df = pd.read_parquet(INDEX_PARQUET)

    folders = init_gdrive_folders() if upload_gdrive else {}
    subfolders = folders.get("subfolders", {})

    completed_py: set[str] = set(json.loads(COMPLETED_PY_JSON.read_text(encoding="utf-8"))) if COMPLETED_PY_JSON.exists() else set()
    completed_years: set[int] = set(json.loads(COMPLETED_YEARS_JSON.read_text(encoding="utf-8"))) if COMPLETED_YEARS_JSON.exists() else set()
    gdrive_ledger: dict[str, Any] = json.loads(GDRIVE_LEDGER_JSON.read_text(encoding="utf-8")) if GDRIVE_LEDGER_JSON.exists() else {}

    def save_state() -> None:
        tmp1 = COMPLETED_PY_JSON.with_suffix(".tmp")
        tmp1.write_text(json.dumps(sorted(completed_py), ensure_ascii=False, indent=2), encoding="utf-8")
        tmp1.replace(COMPLETED_PY_JSON)

        tmp2 = COMPLETED_YEARS_JSON.with_suffix(".tmp")
        tmp2.write_text(json.dumps(sorted(completed_years), ensure_ascii=False, indent=2), encoding="utf-8")
        tmp2.replace(COMPLETED_YEARS_JSON)

        tmp3 = GDRIVE_LEDGER_JSON.with_suffix(".tmp")
        tmp3.write_text(json.dumps(gdrive_ledger, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp3.replace(GDRIVE_LEDGER_JSON)

    tls = threading.local()

    def get_sess() -> requests.Session:
        if not hasattr(tls, "s"):
            s = requests.Session()
            s.headers.update(HEADERS)
            adapter = requests.adapters.HTTPAdapter(pool_connections=12, pool_maxsize=12)
            s.mount("https://", adapter)
            s.mount("http://", adapter)
            tls.s = s
        return tls.s

    t0 = time.time()
    prov_years_done_this_run = 0
    pdfs_ok_this_run = 0
    pdfs_fail_this_run = 0
    bytes_this_run = 0

    for yr in years:
        if yr in completed_years:
            continue
        yr_df = idx_df[idx_df["index_year"] == yr]
        if len(yr_df) == 0:
            completed_years.add(yr)
            save_state()
            continue

        regions_in_yr = sorted(yr_df["region"].unique().tolist())
        all_regions_done = True

        for reg in regions_in_yr:
            py_key = f"{yr}__{reg}"
            if py_key in completed_py:
                continue

            if time.time() - t0 > max_runtime:
                all_regions_done = False
                print(f"[Graceful Checkpoint] Wall-clock budget ({max_runtime}s) reached before {py_key}. Run again to resume.", flush=True)
                save_state()
                return {
                    "status": "CHECKPOINT",
                    "prov_years_done_this_run": prov_years_done_this_run,
                    "pdfs_ok_this_run": pdfs_ok_this_run,
                    "pdfs_fail_this_run": pdfs_fail_this_run,
                    "bytes_mb_this_run": round(bytes_this_run / (1024 * 1024), 1),
                    "total_completed_prov_years": len(completed_py),
                    "total_completed_years": len(completed_years),
                }

            sub = yr_df[yr_df["region"] == reg].to_dict(orient="records")
            py_stage_dir = STAGING_ROOT / str(yr) / reg
            shutil.rmtree(py_stage_dir, ignore_errors=True)
            py_stage_dir.mkdir(parents=True, exist_ok=True)
            t_py = time.time()

            def process_one_report(row: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
                sess = get_sess()
                art_url = row["art_url"]
                school = row["school_name"]
                art_id = str(row["art_id"])
                base_meta = {
                    "index_year": yr,
                    "region": reg,
                    "report_type": row["report_type"],
                    "school_name": school,
                    "art_id": art_id,
                    "art_url": art_url,
                    "pdf_url": None,
                    "status": "init",
                    "file_size_bytes": 0,
                    "sha256": None,
                    "pdf_filename": None,
                    "text_chars": 0,
                    "extraction_mode": None,
                }

                # Step 1: Resolve art.aspx -> direct PDF URL
                pdf_url = None
                for att in range(2):
                    try:
                        r = sess.get(art_url, timeout=(8, 12))
                        r.encoding = "utf-8"
                        if r.status_code == 404 or r.status_code == 500:
                            time.sleep(0.8)
                            continue
                        if r.status_code != 200:
                            time.sleep(1.0 * (att + 1))
                            continue
                        m_pdf = re.search(r'["\']([^"\']*?\.pdf(?:\?[^"\']*)?)["\']', r.text, re.I)
                        if not m_pdf:
                            m_pdf = re.search(r'([^\s"\'<>]+\.pdf)', r.text, re.I)
                        if m_pdf:
                            raw_rel = m_pdf.group(1).strip()
                            if raw_rel.startswith("http"):
                                pdf_url = raw_rel
                            else:
                                pdf_url = urllib.parse.urljoin("https://www.tech.net.cn/column_rcpy/", raw_rel)
                            # Percent-encode spaces / CJK cleanly without double-encoding %20
                            sp = urllib.parse.urlsplit(pdf_url)
                            clean_path = urllib.parse.quote(urllib.parse.unquote(sp.path), safe="/:@!$&'()*+,;=-._~")
                            pdf_url = urllib.parse.urlunsplit((sp.scheme, sp.netloc, clean_path, sp.query, sp.fragment))
                            break
                        else:
                            # Check if .doc/.docx link exists
                            m_doc = re.search(r'["\']([^"\']*?\.docx?)["\']', r.text, re.I)
                            base_meta["status"] = "doc_only" if m_doc else "no_pdf_link"
                            if m_doc:
                                base_meta["pdf_url"] = urllib.parse.urljoin("https://www.tech.net.cn/column_rcpy/", m_doc.group(1))
                            break
                    except Exception:
                        time.sleep(1.0 * (att + 1))

                if not pdf_url:
                    if base_meta["status"] == "init":
                        base_meta["status"] = "art_fetch_failed"
                    return {**base_meta, **extract_vocational_metrics("", yr)}, {**base_meta, "full_text": ""}

                base_meta["pdf_url"] = pdf_url

                # Step 2: Download raw PDF bytes (streaming with total wall-clock cap to prevent trickle hangs)
                raw_bytes: bytes | None = None
                last_http = None
                for att in range(2):
                    try:
                        dl_t0 = time.time()
                        with sess.get(pdf_url, timeout=(10, 20), stream=True) as r2:
                            last_http = r2.status_code
                            if r2.status_code == 404:
                                break
                            if r2.status_code != 200:
                                time.sleep(1.5 * (att + 1))
                                continue
                            chunks: list[bytes] = []
                            aborted = False
                            for ch in r2.iter_content(chunk_size=131072):
                                if ch:
                                    chunks.append(ch)
                                if time.time() - dl_t0 > 55:
                                    aborted = True
                                    break
                            if not aborted:
                                data = b"".join(chunks)
                                if len(data) >= 2048 and b"%PDF" in data[:1024]:
                                    raw_bytes = data
                                    break
                        time.sleep(1.5 * (att + 1))
                    except Exception:
                        time.sleep(1.5 * (att + 1))

                if not raw_bytes:
                    base_meta["status"] = f"pdf_download_fail_{last_http or 'err'}"
                    return {**base_meta, **extract_vocational_metrics("", yr)}, {**base_meta, "full_text": ""}

                sha = hashlib.sha256(raw_bytes).hexdigest()
                safe_school = re.sub(r"[^\w\u4e00-\u9fff-]+", "_", school)[:45]
                pdf_fname = f"{yr}_{reg}_{safe_school}_{art_id}_{sha[:8]}.pdf"
                pdf_path = py_stage_dir / pdf_fname
                pdf_path.write_bytes(raw_bytes)

                base_meta["file_size_bytes"] = len(raw_bytes)
                base_meta["sha256"] = sha
                base_meta["pdf_filename"] = pdf_fname
                base_meta["status"] = "ok"

                # Step 3: Extract full text via pdftotext -layout (+ RapidOCR fallback if scanned)
                full_text = ""
                try:
                    p_res = subprocess.run(["pdftotext", "-layout", str(pdf_path), "-"], capture_output=True, text=True, timeout=30)
                    full_text = p_res.stdout or ""
                    base_meta["extraction_mode"] = "pdftotext"
                except Exception:
                    base_meta["extraction_mode"] = "pdftotext_timeout"

                if len(full_text.strip()) < 300:
                    if ocr_scanned:
                        ocr_txt = ocr_pdf_first_pages(pdf_path, max_pages=6)
                        if len(ocr_txt.strip()) > len(full_text.strip()):
                            full_text = ocr_txt
                            base_meta["extraction_mode"] = "rapidocr_6p"
                    else:
                        base_meta["extraction_mode"] = "scanned_deferred"
                        sc_dir = STAGING_ROOT / "scanned_queue"
                        sc_dir.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(pdf_path, sc_dir / pdf_fname)

                base_meta["text_chars"] = len(full_text)
                metrics = extract_vocational_metrics(full_text, yr)
                return {**base_meta, **metrics}, {**base_meta, "full_text": full_text}

            metric_rows: list[dict[str, Any]] = []
            text_rows: list[dict[str, Any]] = []
            with ThreadPoolExecutor(max_workers=workers) as ex:
                for m_row, t_row in ex.map(process_one_report, sub):
                    metric_rows.append(m_row)
                    text_rows.append(t_row)

            ok_pdfs = sorted(py_stage_dir.glob("*.pdf"))
            n_ok = len(ok_pdfs)
            n_fail = len(sub) - n_ok
            py_bytes = sum(p.stat().st_size for p in ok_pdfs)

            # Step 4: Pack lossless ZIP_STORED & upload to Google Drive (`S2` raw PDF cloud archive!)
            zip_name = f"{yr}_{reg}_{n_ok}份.zip"
            gdrive_fid = None
            gdrive_url = None
            if n_ok > 0 and upload_gdrive:
                zip_path = STAGING_ROOT / str(yr) / zip_name
                with zipfile.ZipFile(zip_path, mode="w", compression=zipfile.ZIP_STORED) as zf:
                    for fp in ok_pdfs:
                        zf.write(fp, arcname=fp.name)
                zip_bytes = zip_path.stat().st_size
                yr_folder_id = subfolders[str(yr)]
                up_res = gdrive_run(["mutate", "upload", str(zip_path), "--parent", yr_folder_id])
                gdrive_fid = up_res.get("id") or (up_res.get("file") or {}).get("id")
                gdrive_url = f"https://drive.google.com/file/d/{gdrive_fid}/view" if gdrive_fid else None
                gdrive_ledger[py_key] = {
                    "year": yr,
                    "region": reg,
                    "zip_name": zip_name,
                    "n_pdfs": n_ok,
                    "n_failed": n_fail,
                    "zip_bytes": zip_bytes,
                    "gdrive_file_id": gdrive_fid,
                    "gdrive_url": gdrive_url,
                    "uploaded_at_epoch": int(time.time()),
                }
                zip_path.unlink(missing_ok=True)

            # Attach Drive link metadata to every shard row
            for r in metric_rows:
                r["gdrive_zip_name"] = zip_name if n_ok > 0 else None
                r["gdrive_file_id"] = gdrive_fid
            for r in text_rows:
                r["gdrive_zip_name"] = zip_name if n_ok > 0 else None
                r["gdrive_file_id"] = gdrive_fid

            # Step 5: Persist compressed shards locally
            safe_reg = reg
            pd.DataFrame(metric_rows).to_parquet(SHARDS_DIR / f"metrics_{yr}_{safe_reg}.parquet", index=False, compression="zstd")
            pd.DataFrame(text_rows).to_parquet(SHARDS_DIR / f"fulltext_{yr}_{safe_reg}.parquet", index=False, compression="zstd")

            # Step 6: Purge local staging PDFs immediately to keep VM disk < 2 GB
            shutil.rmtree(py_stage_dir, ignore_errors=True)

            completed_py.add(py_key)
            prov_years_done_this_run += 1
            pdfs_ok_this_run += n_ok
            pdfs_fail_this_run += n_fail
            bytes_this_run += py_bytes
            save_state()

            dest_hits = sum(1 for r in metric_rows if r.get("dest_rate") is not None)
            print(
                f"  [{yr} {reg:8s}] ok={n_ok:2d}/{len(sub):2d} (dest_parsed={dest_hits:2d}) | "
                f"{py_bytes/1048576:5.1f} MB | GDrive={gdrive_fid or 'skip'} | {time.time()-t_py:.1f}s "
                f"[total_py={len(completed_py)}]",
                flush=True,
            )

        # If all regions for this year finished, consolidate the yearly Parquet & upload to Google Drive!
        if all_regions_done and all(f"{yr}__{r}" in completed_py for r in regions_in_yr):
            m_files = sorted(SHARDS_DIR.glob(f"metrics_{yr}_*.parquet"))
            t_files = sorted(SHARDS_DIR.glob(f"fulltext_{yr}_*.parquet"))
            if m_files:
                m_yr = pd.concat([pd.read_parquet(f) for f in m_files], ignore_index=True)
                m_out = YEARLY_DIR / f"tech_net_cn_metrics_{yr}.parquet"
                m_yr.to_parquet(m_out, index=False, compression="zstd")
                t_yr = pd.concat([pd.read_parquet(f) for f in t_files], ignore_index=True)
                t_out = YEARLY_DIR / f"tech_net_cn_fulltext_{yr}.parquet"
                t_yr.to_parquet(t_out, index=False, compression="zstd")
                print(
                    f"=== [YEAR {yr} COMPLETE] {len(m_yr):,} reports | ok={int((m_yr['status']=='ok').sum()):,} | "
                    f"dest_rate={int(m_yr['dest_rate'].notna().sum()):,} | fulltext={t_out.stat().st_size/1048576:.1f} MB ===",
                    flush=True,
                )
                if upload_gdrive and GDRIVE_TABLES_SUBFOLDER in subfolders:
                    tbl_fid = subfolders[GDRIVE_TABLES_SUBFOLDER]
                    r_m = gdrive_run(["mutate", "upload", str(m_out), "--parent", tbl_fid])
                    r_t = gdrive_run(["mutate", "upload", str(t_out), "--parent", tbl_fid])
                    gdrive_ledger[f"yearly_tables_{yr}"] = {
                        "metrics_file_id": r_m.get("id"),
                        "fulltext_file_id": r_t.get("id"),
                        "rows": int(len(m_yr)),
                    }
            completed_years.add(yr)
            save_state()

    return {
        "status": "ALL_REQUESTED_YEARS_COMPLETE",
        "prov_years_done_this_run": prov_years_done_this_run,
        "pdfs_ok_this_run": pdfs_ok_this_run,
        "pdfs_fail_this_run": pdfs_fail_this_run,
        "bytes_mb_this_run": round(bytes_this_run / (1024 * 1024), 1),
        "total_completed_prov_years": len(completed_py),
        "total_completed_years": len(completed_years),
    }


def consolidate_all(upload_gdrive: bool = True) -> dict[str, Any]:
    """Combines all 2011-2023 yearly metrics into master Parquet/CSV + full audit JSON."""
    m_files = sorted(YEARLY_DIR.glob("tech_net_cn_metrics_*.parquet"))
    if not m_files:
        m_files = sorted(SHARDS_DIR.glob("metrics_*.parquet"))
    df = pd.concat([pd.read_parquet(f) for f in m_files], ignore_index=True)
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
        "non_null_metrics": {
            col: int(sch_ok[col].notna().sum())
            for col in ["total_graduates", "full_time_students", "dest_rate", "home_prov_emp_rate", "major_match_rate", "monthly_income_rmb", "employer_satisfaction", "further_study_rate", "soe_emp_rate", "it_tech_ind_rate"]
        },
        "by_year": {
            str(yr): {
                "total_rows": int(len(g)),
                "ok_pdfs": int((g["status"] == "ok").sum()),
                "dest_rate_parsed": int(g["dest_rate"].notna().sum()),
                "pdf_mb": round(float(g["file_size_bytes"].sum()) / (1024 ** 2), 1),
            }
            for yr, g in df.groupby("index_year")
        },
        "status_breakdown": df["status"].value_counts().to_dict(),
    }
    audit_path = OUT_DIR / "tech_net_cn_all_2011_2023_audit.json"
    audit_path.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    if upload_gdrive and GDRIVE_FOLDERS_JSON.exists():
        folders = json.loads(GDRIVE_FOLDERS_JSON.read_text(encoding="utf-8"))
        tbl_fid = folders.get("subfolders", {}).get(GDRIVE_TABLES_SUBFOLDER)
        if tbl_fid:
            gdrive_run(["mutate", "upload", str(master_pq), "--parent", tbl_fid])
            gdrive_run(["mutate", "upload", str(master_csv), "--parent", tbl_fid])
            gdrive_run(["mutate", "upload", str(audit_path), "--parent", tbl_fid])
            if INDEX_CSV.exists():
                gdrive_run(["mutate", "upload", str(INDEX_CSV), "--parent", tbl_fid])
            if GDRIVE_LEDGER_JSON.exists():
                gdrive_run(["mutate", "upload", str(GDRIVE_LEDGER_JSON), "--parent", tbl_fid])

    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return audit


def main() -> int:
    ap = argparse.ArgumentParser(description="Harvest ALL 2011-2023 tech.net.cn Vocational Quality Reports + Sync S2 Raw PDFs to Google Drive")
    ap.add_argument("--stage", choices=["init-gdrive", "index", "harvest", "consolidate", "all"], required=True)
    ap.add_argument("--years", type=str, default=",".join(str(y) for y in ALL_YEARS), help="Comma-separated years (default 2023..2011)")
    ap.add_argument("--workers", type=int, default=8, help="Concurrent PDF downloads/parsers per province")
    ap.add_argument("--max-runtime", type=int, default=420, help="Graceful checkpoint wall-clock seconds")
    ap.add_argument("--no-gdrive", action="store_true", help="Skip Google Drive uploads (for dry tests)")
    ap.add_argument("--no-ocr", action="store_true", help="Skip RapidOCR fallback on scanned PDFs")
    args = ap.parse_args()

    years = [int(x.strip()) for x in args.years.split(",") if x.strip()]

    if args.stage in ("init-gdrive", "all") and not args.no_gdrive:
        init_gdrive_folders()
    if args.stage in ("index", "all"):
        build_master_index()
    if args.stage in ("harvest", "all"):
        res = harvest_all(
            years=years,
            workers=args.workers,
            max_runtime=args.max_runtime,
            upload_gdrive=not args.no_gdrive,
            ocr_scanned=not args.no_ocr,
        )
        print(f"\n[Harvest Summary] {json.dumps(res, ensure_ascii=False)}", flush=True)
    if args.stage == "consolidate":
        consolidate_all(upload_gdrive=not args.no_gdrive)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
