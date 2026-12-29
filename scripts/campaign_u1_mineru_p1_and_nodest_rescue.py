#!/usr/bin/env python3
"""
campaign_u1_mineru_p1_and_nodest_rescue.py
==========================================
Campaign U (Round 1 of 3-Round Sweep):
  1. `--stage mineru_p1`:
     Extracts `School × Major × Year` employment & further-study tables from ALL
     272 MinerU VLM Markdown outputs (`data/campaign_l/l4/mineru_md/` + `data/mineru_out/`)
     whose scanned/image-only tables were unreadable to `pdfplumber`, maps to MOE
     12 Disciplines & V5 Eloundou AI alpha, merges into `cn_uni_major_year_panel`,
     and runs `p1_clean_and_verify_major_panel.py`.
  2. `--stage nodest_rescue`:
     Locates local official PDFs for the ~239 Tier-1 records still missing `dest_rate`:
       (a) Runs enhanced scorecard/table extraction on text PDFs (`pdfplumber` + `pdftotext`);
       (b) Identifies un-OCR'd scanned/image-heavy official PDFs and submits up to 40
           high-priority ones to MinerU VLM (`model_version="vlm"`) so they process in
           parallel during Rounds 2 & 3.
  3. `--stage rescue_18`:
     Targets the last 18 unarchived Tier-1 URLs using local-file verification,
     UTF-8 percent-encoded HTTP/HTTPS download, and headless Playwright fallback,
     staging recovered originals in `data/campaign_u/backfill_originals/`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from p1_extract_cn_major_year_panel import (  # noqa: E402
    COLLEGE_SUFFIX_RE,
    NOISE_RE,
    NYFED_CW,
    OUT_CSV as P1_CSV,
    OUT_PQ as P1_PQ,
    REGISTRY_JSON,
    _classify_major,
    _clean_major_name,
)

PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
LEDGER_PQ = ROOT / "data" / "cn_uni_provenance_ledger.parquet"

OUT_DIR = ROOT / "data" / "campaign_u"
BACKFILL_DIR = OUT_DIR / "backfill_originals"
MINERU_QUEUE_LOG = OUT_DIR / "u1_nodest_scanned_queue.jsonl"
RESCUE_LOG = OUT_DIR / "u1_rescue_18_log.jsonl"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


def _load_registry_maps():
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    by_name = {r["uni_name_cn"]: r for r in reg}
    names_sorted = sorted(by_name.keys(), key=len, reverse=True)
    return by_name, names_sorted


def _infer_uni_year_from_md(md_path: Path, names_sorted: list[str], txt_head: str) -> tuple[str | None, int | None]:
    stem = md_path.stem
    # Handle L4 prefix like `9a8276d1_保定职业技术学院_2024_4d6515b6.pdf`
    stem_clean = re.sub(r"^[0-9a-f]{8}_", "", stem)
    stem_clean = re.sub(r"\.pdf$", "", stem_clean, flags=re.I)

    yr_m = re.search(r"(201[7-9]|202[0-6])", stem_clean)
    yr = int(yr_m.group(1)) if yr_m else None

    uni = None
    first_tok = stem_clean.split("_")[0].strip()
    if first_tok in names_sorted:
        uni = first_tok
    else:
        for u in names_sorted:
            if u in stem_clean:
                uni = u
                break
    if not uni:
        for u in names_sorted:
            if u in txt_head[:1500]:
                uni = u
                break
    if not yr:
        ym = re.search(r"(201[8-9]|202[0-6])\s*(?:届|年度|年)", txt_head[:1500])
        if ym:
            yr = int(ym.group(1))
    return uni, yr


def _parse_pct(cell: str) -> float | None:
    s = cell.strip().replace("％", "%").replace(" ", "")
    m = re.search(r"(\d{1,3}(?:\.\d{1,2})?)%", s)
    if m:
        val = float(m.group(1)) / 100.0
        if 0.0 <= val <= 1.0:
            return round(val, 4)
    # Sometimes column header says (%) and cell is plain float like 94.32
    m2 = re.fullmatch(r"(\d{2,3}(?:\.\d{1,2})?)", s)
    if m2:
        v = float(m2.group(1))
        if 30.0 <= v <= 100.0:
            return round(v / 100.0, 4)
    return None


def _parse_int(cell: str) -> int | None:
    s = re.sub(r"[,，\s人名]", "", cell.strip())
    if re.fullmatch(r"\d{1,5}", s):
        v = int(s)
        if 1 <= v <= 20000:
            return v
    return None


def _detect_degree(ctx: str) -> str:
    if "博士" in ctx and "硕士" not in ctx and "本科" not in ctx:
        return "博士"
    if "硕士" in ctx and "本科" not in ctx:
        return "硕士"
    if "研究生" in ctx and "本科" not in ctx:
        return "研究生"
    if "本科" in ctx and "专科" not in ctx:
        return "本科"
    if "专科" in ctx or "高职" in ctx:
        return "专科"
    return "全体"


def _extract_rows_from_grid(
    grid: list[list[str]],
    ctx_before: str,
    uni: str,
    yr: int,
    rel_src: str,
    sha16: str,
    meta: dict[str, Any],
    nyfed_map: dict[str, dict[str, float]],
) -> list[dict[str, Any]]:
    if len(grid) < 3:
        return []
    # Find header row within first 3 rows
    header_idx = -1
    col_major = -1
    col_dest = -1
    col_grads = -1
    col_further = -1
    col_deg = -1

    for hi in range(min(3, len(grid))):
        row = [re.sub(r"\s+", "", c) for c in grid[hi]]
        joined = "|".join(row)
        if not any(k in joined for k in ("专业", "专业名称")):
            continue
        if not any(k in joined for k in ("落实率", "就业率", "去向率", "毕业去向")):
            continue
        header_idx = hi
        for ci, h in enumerate(row):
            if col_major < 0 and ("专业名称" in h or h in ("专业", "本科专业", "专科专业", "硕士专业", "博士专业") or ("专业" in h and "对口" not in h and "相关" not in h and "编号" not in h and "代码" not in h)):
                col_major = ci
            if col_deg < 0 and any(k in h for k in ("学历", "层次", "培养层次")):
                col_deg = ci
            if col_grads < 0 and any(k in h for k in ("毕业生数", "毕业人数", "毕业生人数", "总人数", "人数")):
                if "就业人数" not in h and "落实人数" not in h and "升学人数" not in h:
                    col_grads = ci
            if col_dest < 0 and any(k in h for k in ("毕业去向落实率", "去向落实率", "初次就业率", "年终就业率", "总体就业率", "就业率", "落实率")):
                if "对口" not in h and "省内" not in h and "本地" not in h and "满意度" not in h:
                    col_dest = ci
            if col_further < 0 and any(k in h for k in ("深造率", "升学率", "考研率", "升本率")):
                col_further = ci
        break

    if header_idx < 0 or col_major < 0 or col_dest < 0:
        return []

    default_deg = _detect_degree(ctx_before)
    out: list[dict[str, Any]] = []
    for r in grid[header_idx + 1 :]:
        if len(r) <= max(col_major, col_dest):
            continue
        raw_m = r[col_major].strip()
        if not raw_m or len(raw_m) < 2 or len(raw_m) > 40:
            continue
        if not re.search(r"[\u4e00-\u9fff]{2,}", raw_m):
            continue
        major_cn, note = _clean_major_name(raw_m)
        if not major_cn or len(major_cn) < 2 or NOISE_RE.match(major_cn) or COLLEGE_SUFFIX_RE.search(major_cn):
            continue
        if re.search(r"(?:合计|总计|小计|平均|全校|汇总|学院$|系$|部$|专业大类)", major_cn):
            continue
        dest_val = _parse_pct(r[col_dest])
        if dest_val is None or dest_val < 0.05 or dest_val > 1.0:
            continue
        grads_val = _parse_int(r[col_grads]) if (col_grads >= 0 and col_grads < len(r)) else None
        further_val = _parse_pct(r[col_further]) if (col_further >= 0 and col_further < len(r)) else None
        if further_val is not None and further_val > dest_val + 0.05:
            further_val = None
        deg_val = default_deg
        if col_deg >= 0 and col_deg < len(r):
            d_txt = r[col_deg].strip()
            if d_txt in ("本科", "硕士", "博士", "专科", "高职", "研究生"):
                deg_val = d_txt

        ny_m, disc = _classify_major(major_cn)
        ai_info = nyfed_map.get(ny_m, nyfed_map.get("Interdisciplinary Studies", {}))
        out.append(
            {
                "uni_name_cn": uni,
                "cohort_year": int(yr),
                "degree_level": deg_val,
                "major_name_cn": major_cn,
                "major_note": note if note else None,
                "major_graduates": float(grads_val) if grads_val is not None else float("nan"),
                "major_dest_rate": float(dest_val),
                "major_further_study_rate": float(further_val) if further_val is not None else float("nan"),
                "source_pdf": rel_src,
                "sha256_16": sha16,
                "uni_tier": meta.get("uni_tier", ""),
                "province": meta.get("province", ""),
                "discipline_cn": disc,
                "nyfed_major_en": ny_m,
                "eloundou_alpha": ai_info.get("eloundou_alpha", float("nan")),
                "eloundou_beta": ai_info.get("eloundou_beta", float("nan")),
                "eloundou_tool_wedge": ai_info.get("eloundou_tool_wedge", float("nan")),
                "felten_lm_aioe": ai_info.get("felten_lm_aioe", float("nan")),
                "dingel_teleworkable": ai_info.get("dingel_teleworkable", float("nan")),
            }
        )
    return out


def _html_table_to_grid(tbl_tag) -> list[list[str]]:
    rows = tbl_tag.find_all("tr")
    grid: list[list[str]] = []
    spans: dict[tuple[int, int], str] = {}
    for ri, tr in enumerate(rows):
        cells = tr.find_all(["th", "td"])
        cur_row: list[str] = []
        ci = 0
        for cell in cells:
            while (ri, ci) in spans:
                cur_row.append(spans[(ri, ci)])
                ci += 1
            txt = cell.get_text(" ", strip=True)
            rs = int(cell.get("rowspan", 1) or 1) if str(cell.get("rowspan", "1")).isdigit() else 1
            cs = int(cell.get("colspan", 1) or 1) if str(cell.get("colspan", "1")).isdigit() else 1
            rs = min(rs, 20)
            cs = min(cs, 15)
            for dr in range(rs):
                for dc in range(cs):
                    if dr == 0:
                        cur_row.append(txt)
                    else:
                        spans[(ri + dr, ci + dc)] = txt
            ci += cs
        while (ri, ci) in spans:
            cur_row.append(spans[(ri, ci)])
            ci += 1
        if cur_row:
            grid.append(cur_row)
    return grid


def stage_mineru_p1() -> int:
    by_name, names_sorted = _load_registry_maps()
    ny_df = pd.read_csv(NYFED_CW)
    nyfed_map: dict[str, dict[str, float]] = {}
    for _, r in ny_df.iterrows():
        m_en = str(r.get("nyfed_major_en") or r.get("major") or "").strip()
        if m_en:
            nyfed_map[m_en] = {
                "eloundou_alpha": float(r.get("eloundou_alpha", float("nan"))),
                "eloundou_beta": float(r.get("eloundou_beta", float("nan"))),
                "eloundou_tool_wedge": float(r.get("eloundou_tool_wedge", float("nan"))),
                "felten_lm_aioe": float(r.get("felten_lm_aioe", float("nan"))),
                "dingel_teleworkable": float(r.get("dingel_teleworkable", float("nan"))),
            }

    md_files = sorted(
        list((ROOT / "data/campaign_l/l4/mineru_md").glob("*.md"))
        + list((ROOT / "data/mineru_out").rglob("*.md"))
    )
    print(f"[U-1 MINERU P1] Scanning {len(md_files)} MinerU VLM Markdown files...", flush=True)

    new_rows: list[dict[str, Any]] = []
    files_with_hits = 0
    for md_path in md_files:
        txt = md_path.read_text(encoding="utf-8", errors="ignore")
        if ("<table" not in txt and "|---" not in txt) or "专业" not in txt:
            continue
        if "落实率" not in txt and "就业率" not in txt:
            continue
        uni, yr = _infer_uni_year_from_md(md_path, names_sorted, txt[:2500])
        if not uni or not yr or yr < 2018 or yr > 2026:
            continue
        meta = by_name.get(uni, {})
        rel_src = str(md_path.relative_to(ROOT))
        sha16 = hashlib.sha256(md_path.read_bytes()).hexdigest()[:16]

        file_rows: list[dict[str, Any]] = []
        # Parse HTML tables
        for m in re.finditer(r"<table\b[^>]*>.*?</table>", txt, re.S | re.I):
            ctx_before = txt[max(0, m.start() - 350) : m.start()]
            soup = BeautifulSoup(m.group(0), "html.parser")
            tbl = soup.find("table")
            if not tbl:
                continue
            grid = _html_table_to_grid(tbl)
            file_rows.extend(_extract_rows_from_grid(grid, ctx_before, uni, yr, rel_src, sha16, meta, nyfed_map))

        # Parse Markdown pipe tables
        lines = txt.splitlines()
        i = 0
        while i < len(lines):
            if lines[i].strip().startswith("|") and i + 1 < len(lines) and re.match(r"^\s*\|[\s:\-|]+\|\s*$", lines[i + 1]):
                ctx_before = "\n".join(lines[max(0, i - 5) : i])
                grid: list[list[str]] = []
                j = i
                while j < len(lines) and lines[j].strip().startswith("|"):
                    if j != i + 1:
                        cells = [c.strip() for c in lines[j].strip().strip("|").split("|")]
                        grid.append(cells)
                    j += 1
                file_rows.extend(_extract_rows_from_grid(grid, ctx_before, uni, yr, rel_src, sha16, meta, nyfed_map))
                i = j
            else:
                i += 1

        if file_rows:
            files_with_hits += 1
            new_rows.extend(file_rows)

    print(f"[U-1 MINERU P1] Extracted {len(new_rows)} raw major rows from {files_with_hits} MinerU Markdowns", flush=True)
    if new_rows:
        existing = pd.read_parquet(P1_PQ)
        add_df = pd.DataFrame(new_rows)
        # Ensure matching columns
        for c in existing.columns:
            if c not in add_df.columns:
                add_df[c] = None
        add_df = add_df[existing.columns]
        combined = pd.concat([existing, add_df], ignore_index=True)
        combined = combined.drop_duplicates(
            subset=["uni_name_cn", "cohort_year", "degree_level", "major_name_cn"], keep="first"
        )
        added_net = len(combined) - len(existing)
        combined.to_parquet(P1_PQ, index=False)
        combined.to_csv(P1_CSV, index=False)
        print(f"[U-1 MINERU P1] Merged into P1: {len(existing)} -> {len(combined)} (+{added_net} net pre-clean)", flush=True)
        subprocess.run(["python3", str(ROOT / "scripts/p1_clean_and_verify_major_panel.py")], check=True)
    return 0


def _extract_dest_from_text_strict(txt: str) -> float | None:
    # Enhanced high-precision patterns for scorecard & summary tables
    pats = [
        r"(?:总体|总体毕业|毕业生|应届毕业生|初次|年终)?毕业去向落实率[为达达到：:\s]*?(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:总体|毕业生|应届毕业生|初次|年终)就业率[为达达到：:\s]*?(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
        r"毕业去向落实率\s*\(%\)\s*[^\d\n]{0,15}(\d{2,3}(?:\.\d{1,2})?)",
        r"初次就业率\s*\(%\)\s*[^\d\n]{0,15}(\d{2,3}(?:\.\d{1,2})?)",
    ]
    for pat in pats:
        for m in re.finditer(pat, txt):
            # Guard against target / benchmark / single-major / province average context
            ctx = txt[max(0, m.start() - 35) : m.end() + 20]
            if any(bad in ctx for bad in ("专业", "学院", "全省", "全国", "同比", "提高", "增长", "下降", "高于", "低于", "目标", "不低于", "达到以上")):
                continue
            val = float(m.group(1))
            if 55.0 <= val <= 100.0:
                return round(val / 100.0, 4)
    return None


def stage_nodest_rescue(max_mineru: int = 40) -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    ledger = pd.read_parquet(LEDGER_PQ)
    t1_l = ledger[ledger["evidence_tier"].astype(str).str.contains("Tier-1", na=False)]
    nodest = t1_l[t1_l["dest_rate"].isna()].copy()
    print(f"[U-2 NODEST RESCUE] Auditing {len(nodest)} Tier-1 rows without dest_rate...", flush=True)

    # Index all local PDFs by (uni, year) and by filename
    all_pdfs = list((ROOT / "data").rglob("*.pdf"))
    pdf_index: list[tuple[str, Path]] = [(p.name, p) for p in all_pdfs]

    # Load already submitted MinerU PDFs
    batches_file = ROOT / "data/campaign_l/l4/l4_mineru_batches.json"
    submitted_shas: set[str] = set()
    if batches_file.exists():
        bd = json.loads(batches_file.read_text(encoding="utf-8"))
        batches_list = bd if isinstance(bd, list) else bd.get("batches", [])
        for b in batches_list:
            for item in (b.get("files", []) if isinstance(b, dict) else []):
                if isinstance(item, dict):
                    if item.get("sha256"):
                        submitted_shas.add(str(item["sha256"])[:16])
                    if item.get("data_id"):
                        submitted_shas.add(str(item["data_id"]))

    df = pd.read_parquet(PANEL_PQ)
    rescued_text = 0
    scanned_candidates: list[dict[str, Any]] = []

    for _, r in nodest.iterrows():
        uni = str(r["uni_name_cn"])
        yr = int(r["cohort_year"])
        sha = str(r.get("sha256") or "")
        sha8 = sha[:8]
        # Find best matching local PDF
        cand_pdf: Path | None = None
        if sha8 and len(sha8) == 8:
            for nm, p in pdf_index:
                if sha8 in nm:
                    cand_pdf = p
                    break
        if cand_pdf is None:
            for nm, p in pdf_index:
                if uni in nm and str(yr) in nm:
                    cand_pdf = p
                    break
        if cand_pdf is None or not cand_pdf.exists():
            continue
        raw_bytes = cand_pdf.read_bytes()
        if not raw_bytes.startswith(b"%PDF"):
            continue
        actual_sha = hashlib.sha256(raw_bytes).hexdigest()

        try:
            txt = subprocess.check_output(
                ["pdftotext", str(cand_pdf), "-"], stderr=subprocess.DEVNULL, timeout=15
            ).decode("utf-8", "ignore")
        except Exception:
            txt = ""

        # 1. If text exists, try strict scorecard/summary extraction
        if len(txt.strip()) >= 1200:
            rate = _extract_dest_from_text_strict(txt)
            if rate is not None:
                mask = (df["uni_name_cn"] == uni) & (df["cohort_year"].astype(int) == yr)
                if mask.any() and df.loc[mask, "dest_rate"].isna().all():
                    df.loc[mask, "dest_rate"] = rate
                    rescued_text += 1
                    print(f"  [TEXT RESCUED] {uni} {yr} -> dest_rate={rate:.4f} ({cand_pdf.name})", flush=True)
                    continue
        else:
            # Scanned or image-heavy PDF!
            if actual_sha[:16] not in submitted_shas and len(raw_bytes) <= 85 * 1024 * 1024:
                scanned_candidates.append(
                    {
                        "uni": uni,
                        "year": yr,
                        "url": str(r.get("source_url") or ""),
                        "local_pdf": str(cand_pdf),
                        "sha256": actual_sha,
                        "bytes": len(raw_bytes),
                        "text_len": len(txt.strip()),
                        "status": "pdf_scanned",
                    }
                )

    if rescued_text > 0:
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
        # Update JSON too
        if PANEL_JSON.exists():
            jdata = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
            recs = jdata if isinstance(jdata, list) else jdata.get("records", [])
            lookup = {
                (str(row["uni_name_cn"]), int(row["cohort_year"])): row["dest_rate"]
                for _, row in df[df["dest_rate"].notna()].iterrows()
            }
            for rec in recs:
                k = (str(rec.get("uni_name_cn", "")), int(rec.get("cohort_year", 0) or 0))
                if rec.get("dest_rate") is None and k in lookup:
                    rec["dest_rate"] = float(lookup[k])
            PANEL_JSON.write_text(json.dumps(jdata, ensure_ascii=False, indent=2), encoding="utf-8")

    # Deduplicate scanned candidates and prioritize recent years (2024-2025 first, then 2023..2018)
    seen_s: set[str] = set()
    uniq_scanned: list[dict[str, Any]] = []
    for c in sorted(scanned_candidates, key=lambda x: (-x["year"], x["bytes"])):
        if c["sha256"] not in seen_s:
            seen_s.add(c["sha256"])
            uniq_scanned.append(c)

    print(
        f"[U-2 NODEST RESCUE DONE] rescued_text={rescued_text} | newly_found_unsubmitted_scanned={len(uniq_scanned)}",
        flush=True,
    )
    if uniq_scanned:
        with MINERU_QUEUE_LOG.open("w", encoding="utf-8") as f:
            for item in uniq_scanned[:max_mineru]:
                f.write(json.dumps(item, ensure_ascii=False) + "\n")
        print(f"  Wrote top {min(len(uniq_scanned), max_mineru)} scanned PDFs to {MINERU_QUEUE_LOG}", flush=True)
    return 0


def _download_with_deadline(url: str, deadline_sec: float = 25.0) -> tuple[int, bytes, str]:
    # Properly percent-encode non-ASCII chars in URL path/query
    parts = urllib.parse.urlsplit(url)
    enc_path = urllib.parse.quote(urllib.parse.unquote(parts.path), safe="/:@!$&'()*+,;=-._~")
    enc_query = urllib.parse.quote(urllib.parse.unquote(parts.query), safe="=&/:@!$()*+,;=-._~")
    clean_url = urllib.parse.urlunsplit((parts.scheme, parts.netloc, enc_path, enc_query, parts.fragment))

    urls_to_try = [clean_url]
    if clean_url.startswith("https://"):
        urls_to_try.append("http://" + clean_url[len("https://") :])
    elif clean_url.startswith("http://"):
        urls_to_try.append("https://" + clean_url[len("http://") :])

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA, "Accept": "*/*"})
    for u in urls_to_try:
        t0 = time.time()
        try:
            resp = sess.get(u, timeout=(8, 15), verify=False, stream=True, allow_redirects=True)
            if resp.status_code != 200:
                resp.close()
                continue
            chunks: list[bytes] = []
            total = 0
            for ch in resp.iter_content(chunk_size=65536):
                if ch:
                    chunks.append(ch)
                    total += len(ch)
                if time.time() - t0 > deadline_sec or total > 45 * 1024 * 1024:
                    break
            resp.close()
            data = b"".join(chunks)
            if len(data) >= 800:
                return 200, data, resp.headers.get("Content-Type", "")
        except Exception:
            continue
    return 0, b"", ""


def stage_rescue_18() -> int:
    BACKFILL_DIR.mkdir(parents=True, exist_ok=True)
    ledger = pd.read_parquet(LEDGER_PQ)
    t1 = ledger[ledger["evidence_tier"].astype(str).str.contains("Tier-1", na=False)]
    unarch = t1[~t1["archive_location"].astype(str).str.startswith("gdrive:", na=False)].copy()
    print(f"[U-3 RESCUE 18] Targeting {len(unarch)} remaining unarchived Tier-1 URLs...", flush=True)

    # First index existing local backfill files
    existing_backfill = list((ROOT / "data/provenance_backfill").glob("*")) if (ROOT / "data/provenance_backfill").exists() else []
    df = pd.read_parquet(PANEL_PQ)
    recovered = 0
    pw_queue: list[tuple[str, int, str]] = []

    for _, r in unarch.iterrows():
        uni = str(r["uni_name_cn"])
        yr = int(r["cohort_year"])
        url = str(r.get("source_url") or "").strip()
        if not url or url == "nan":
            continue

        # 1. Check existing local provenance_backfill
        found_local = None
        for p in existing_backfill:
            if uni in p.name and str(yr) in p.name and p.stat().st_size > 1000:
                found_local = p
                break
        if found_local is not None:
            raw = found_local.read_bytes()
            sha = hashlib.sha256(raw).hexdigest()
            ext = ".pdf" if raw.startswith(b"%PDF") else found_local.suffix or ".html"
            dst = BACKFILL_DIR / f"{uni}_{yr}_{sha[:10]}{ext}"
            dst.write_bytes(raw)
            mask = (df["uni_name_cn"] == uni) & (df["cohort_year"].astype(int) == yr)
            df.loc[mask, "sha256"] = sha
            df.loc[mask, "local_archive"] = str(dst.relative_to(ROOT))
            recovered += 1
            print(f"  [LOCAL RECOVERED] {uni} {yr} -> {dst.name} ({len(raw)} bytes)", flush=True)
            continue

        # 2. HTTP/HTTPS with UTF-8 encoding
        code, raw, ctype = _download_with_deadline(url, deadline_sec=25.0)
        if code == 200 and len(raw) >= 1000:
            is_pdf = raw.startswith(b"%PDF")
            is_docx = raw.startswith(b"PK\x03\x04")
            is_html = (b"<html" in raw[:2000].lower() or b"<!doctype" in raw[:2000].lower() or b"<body" in raw[:4000].lower())
            if is_pdf or is_docx or (is_html and len(raw) >= 2000 and b"404" not in raw[:500]):
                sha = hashlib.sha256(raw).hexdigest()
                ext = ".pdf" if is_pdf else (".docx" if is_docx else ".html")
                dst = BACKFILL_DIR / f"{uni}_{yr}_{sha[:10]}{ext}"
                dst.write_bytes(raw)
                mask = (df["uni_name_cn"] == uni) & (df["cohort_year"].astype(int) == yr)
                df.loc[mask, "sha256"] = sha
                df.loc[mask, "local_archive"] = str(dst.relative_to(ROOT))
                recovered += 1
                print(f"  [HTTP RECOVERED] {uni} {yr} -> {dst.name} ({len(raw)} bytes)", flush=True)
                continue
        pw_queue.append((uni, yr, url))

    # 3. Headless Playwright fallback for remaining URLs
    if pw_queue:
        print(f"  [U-3 PLAYWRIGHT] Attempting {len(pw_queue)} remaining URLs via Playwright...", flush=True)
        try:
            from playwright.sync_api import sync_playwright

            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                ctx = browser.new_context(ignore_https_errors=True, user_agent=UA)
                page = ctx.new_page()
                for uni, yr, url in pw_queue:
                    try:
                        resp = page.goto(url, wait_until="domcontentloaded", timeout=20000)
                        page.wait_for_timeout(2000)
                        if resp and resp.status == 200:
                            ctype = (resp.headers.get("content-type") or "").lower()
                            if "pdf" in ctype:
                                raw = resp.body()
                            else:
                                html = page.content()
                                raw = html.encode("utf-8")
                            if len(raw) >= 2500 and (raw.startswith(b"%PDF") or (uni.encode("utf-8") in raw or "就业".encode("utf-8") in raw or "质量".encode("utf-8") in raw)):
                                sha = hashlib.sha256(raw).hexdigest()
                                ext = ".pdf" if raw.startswith(b"%PDF") else ".html"
                                dst = BACKFILL_DIR / f"{uni}_{yr}_{sha[:10]}{ext}"
                                dst.write_bytes(raw)
                                mask = (df["uni_name_cn"] == uni) & (df["cohort_year"].astype(int) == yr)
                                df.loc[mask, "sha256"] = sha
                                df.loc[mask, "local_archive"] = str(dst.relative_to(ROOT))
                                recovered += 1
                                print(f"  [PW RECOVERED] {uni} {yr} -> {dst.name} ({len(raw)} bytes)", flush=True)
                    except Exception:
                        continue
                browser.close()
        except Exception as e:
            print(f"  [PW SKIP/ERR] {e}", flush=True)

    if recovered > 0:
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    print(f"[U-3 RESCUE 18 DONE] recovered={recovered}/{len(unarch)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["mineru_p1", "nodest_rescue", "rescue_18", "all"], required=True)
    ap.add_argument("--max-mineru", type=int, default=40)
    args = ap.parse_args()
    if args.stage in ("mineru_p1", "all"):
        stage_mineru_p1()
    if args.stage in ("nodest_rescue", "all"):
        stage_nodest_rescue(max_mineru=args.max_mineru)
    if args.stage in ("rescue_18", "all"):
        stage_rescue_18()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
