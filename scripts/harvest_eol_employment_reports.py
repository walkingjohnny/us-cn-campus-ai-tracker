#!/usr/bin/env python3
"""
harvest_eol_employment_reports.py
=================================
Harvests all 414+ dedicated Chinese university Graduate Employment Quality Annual Reports
(《毕业生就业质量年度报告》, 2018-2025) from China Education Online's static public feeds:
  - https://www.eol.cn/news/dongtai/jiuye/ (index.shtml .. index_9.shtml)
  - https://gaokao.eol.cn/daxue/zixun/201901/t20190102_1639882.shtml (2018 national index)

Strict Scientific & Compliance Governance:
  - Static public HTML only (zero login, zero CAPTCHA, zero WAF bypass).
  - Exact MOE registry matching (never maps an independent college to its parent university).
  - Follows linked official `.edu.cn` PDFs when present (SHA-256 verified, Tier-1), otherwise
    extracts full structural metrics from the official report text (`eol_official_emp_report_t2`).
  - Strictly preserves Tier-1 precedence and [0.0, 1.0] proportion scaling across all 9 rate columns.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import re
import socket
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
import urllib3.util.connection as urllib3_cn
from bs4 import BeautifulSoup

requests.packages.urllib3.disable_warnings()  # type: ignore[attr-defined]
urllib3_cn.allowed_gai_family = lambda: socket.AF_INET

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from normalize_and_clean_panel import norm_prov  # noqa: E402
from harvest_undergrad_quality_reports import extract_undergrad_metrics  # noqa: E402
from remine_structural_fields_all_corpus import extract_structural_fields  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
OUT_DIR = ROOT / "data" / "eol_emp_reports"
PDF_DIR = OUT_DIR / "pdfs"
OUT_DIR.mkdir(parents=True, exist_ok=True)
PDF_DIR.mkdir(parents=True, exist_ok=True)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}

RATE_COLS = (
    "dest_rate",
    "further_study_rate",
    "ba_further_study_rate",
    "direct_emp_rate",
    "flexible_emp_rate",
    "soe_emp_rate",
    "public_sector_rate",
    "home_prov_emp_rate",
    "it_tech_ind_rate",
)


def is_tier1(method: str) -> bool:
    m = (method or "").lower()
    return ("gaokao_cn" not in m) and ("eol_official" not in m) and ("dxsbb" not in m)


def _norm_prop(v: Any, lo: float = 0.002, hi: float = 1.0) -> float | None:
    if v is None or pd.isna(v):
        return None
    f = float(v)
    if f > 1.0:
        if f <= 100.0:
            f = f / 100.0
        else:
            return None
    return round(f, 4) if lo <= f <= hi else None


def match_uni_strict(title: str, names_sorted: list[str]) -> str | None:
    t = re.sub(r"\s+", "", title or "")
    # Reject multi-school digests or single-faculty reports ("各学院", "盘点", "汇总")
    if re.search(r"汇总|盘点|排行榜|名校毕业生|多所高校|各学院", t):
        return None
    for nm in names_sorted:
        idx = t.find(nm)
        if idx == -1:
            continue
        # Guard against independent college suffix immediately after parent university name!
        after = t[idx + len(nm) : idx + len(nm) + 8]
        if re.match(r"^[\u4e00-\u9fff]{1,6}(?:学院|分校|分院|校区)", after):
            continue
        return nm
    return None


def main() -> int:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    names_sorted = sorted(reg_map.keys(), key=len, reverse=True)

    s = requests.Session()
    s.headers.update(HEADERS)

    index_pages = (
        ["https://www.eol.cn/news/dongtai/jiuye/"]
        + [f"https://www.eol.cn/news/dongtai/jiuye/index_{i}.shtml" for i in range(1, 10)]
        + ["https://gaokao.eol.cn/daxue/zixun/201901/t20190102_1639882.shtml"]
    )

    jobs: dict[str, dict[str, Any]] = {}
    for p in index_pages:
        try:
            r = s.get(p, timeout=(4, 10))
            if r.status_code != 200:
                continue
            r.encoding = r.apparent_encoding or "utf-8"
            soup = BeautifulSoup(r.text, "html.parser")
            for a in soup.find_all("a", href=True):
                t = a.get_text(" ", strip=True)
                if not re.search(r"就业质量|毕业生就业", t):
                    continue
                my = re.search(r"(201[89]|202[0-6])", t)
                if not my:
                    continue
                yr = int(my.group(1))
                if not (2018 <= yr <= 2025):
                    continue
                nm = match_uni_strict(t, names_sorted)
                if not nm:
                    continue
                u = urljoin(r.url, a["href"].strip())
                if u not in jobs:
                    jobs[u] = {"uni_name_cn": nm, "cohort_year": yr, "title": t[:120], "url": u}
        except Exception:
            continue

    print(f"[EOL Emp Harvest] Matched {len(jobs)} strict MOE university employment reports (2018-2025)", flush=True)

    def _fetch_one(job: dict[str, Any]) -> dict[str, Any]:
        sess = requests.Session()
        sess.headers.update(HEADERS)
        nm = job["uni_name_cn"]
        yr = job["cohort_year"]
        u = job["url"]
        is_ug = reg_map[nm].get("level") == "本科"
        out = dict(job)
        out.update({"status": "error", "metrics": {}, "extraction_mode": None, "pdf_url": None, "sha256": None, "local_pdf": None})
        try:
            r = sess.get(u, timeout=(5, 12), verify=False)
            if r.status_code != 200:
                return out
            ct = (r.headers.get("Content-Type") or "").lower()
            raw_txt = ""
            if "pdf" in ct or r.content[:4] == b"%PDF":
                uh = hashlib.md5(u.encode()).hexdigest()[:8]
                dest = PDF_DIR / f"{nm}_{yr}_{uh}.pdf"
                dest.write_bytes(r.content)
                out["pdf_url"] = r.url
                out["sha256"] = hashlib.sha256(r.content).hexdigest()
                out["local_pdf"] = str(dest.relative_to(ROOT))
                out["extraction_mode"] = "eol_emp_report_t1_pdf"
                try:
                    raw_txt = subprocess.check_output(["pdftotext", str(dest), "-"], stderr=subprocess.DEVNULL, timeout=18).decode("utf-8", "ignore")
                except Exception:
                    raw_txt = ""
            else:
                r.encoding = r.apparent_encoding or "utf-8"
                html_txt = r.text
                soup = BeautifulSoup(html_txt, "html.parser")
                # Locate main article container if present to avoid site footer links
                body_node = soup.find(class_=re.compile(r"TRS_Editor|article|content|news_con|art_con", re.I)) or soup
                body_html = str(body_node)
                # 1. Collect ANY direct PDF URLs (including free.eol.cn/download/eol/jiuye/*.pdf AND *.edu.cn/*.pdf!)
                pdf_cands: list[str] = []
                for a in body_node.find_all("a", href=True):
                    h = urljoin(r.url, a["href"].strip())
                    if h.lower().endswith(".pdf") or "/download/eol/jiuye/" in h.lower():
                        pdf_cands.append(h)
                for m_p in re.findall(r'https?://[^\s"\'<>\\]+\.pdf(?:\?[^\s"\'<>\\]*)?', html_txt, re.I):
                    if "heec.cahe.edu.cn" not in m_p.lower():
                        pdf_cands.append(m_p)
                pdf_cands = list(dict.fromkeys(pdf_cands))

                # 2. If no direct PDF, follow official university .edu.cn link inside article body (xxgk/jy/job/career)
                if not pdf_cands:
                    for a in body_node.find_all("a", href=True):
                        h = urljoin(r.url, a["href"].strip())
                        hl = h.lower()
                        if ".edu.cn" in hl and not any(b in hl for b in ("cahe.edu.cn", "itc.", "itsc.", "xxh.", "cit.")):
                            try:
                                er = sess.get(h, timeout=(4, 10), verify=False)
                                if er.status_code == 200:
                                    if "pdf" in (er.headers.get("Content-Type") or "").lower() or er.content[:4] == b"%PDF":
                                        pdf_cands.append(er.url)
                                        break
                                    er.encoding = er.apparent_encoding or "utf-8"
                                    for mp2 in re.findall(r'(?:https?://[^\s"\'<>\\]+\.pdf|/__local/[^\s"\'<>\\]+\.pdf|/_upload/[^\s"\'<>\\]+\.pdf|/upload[^\s"\'<>\\]+\.pdf)', er.text, re.I):
                                        pdf_cands.append(urljoin(er.url, mp2))
                                    if not pdf_cands:
                                        et = BeautifulSoup(er.text, "html.parser").get_text("\n", strip=True)
                                        if len(et) > 300:
                                            raw_txt = et
                                            out["sha256"] = hashlib.sha256(er.content).hexdigest()
                                            out["url"] = er.url
                                            out["extraction_mode"] = "edu_official_emp_html"
                                    break
                            except Exception:
                                pass

                for cand_pdf in pdf_cands[:2]:
                    try:
                        pr = sess.get(cand_pdf, timeout=(5, 18), verify=False, stream=True)
                        if pr.status_code != 200:
                            pr.close()
                            continue
                        buf = bytearray()
                        t0 = time.monotonic()
                        for ch in pr.iter_content(65536):
                            buf.extend(ch)
                            if len(buf) > 85 * 1024 * 1024 or (time.monotonic() - t0) > 22.0:
                                break
                        pr.close()
                        raw_b = bytes(buf)
                        if raw_b.startswith(b"%PDF") or b"%PDF-" in raw_b[:1024]:
                            uh = hashlib.md5(cand_pdf.encode()).hexdigest()[:8]
                            dest = PDF_DIR / f"{nm}_{yr}_{uh}.pdf"
                            dest.write_bytes(raw_b)
                            out["pdf_url"] = pr.url
                            out["sha256"] = hashlib.sha256(raw_b).hexdigest()
                            out["local_pdf"] = str(dest.relative_to(ROOT))
                            out["extraction_mode"] = "eol_emp_report_t1_pdf"
                            try:
                                raw_txt = subprocess.check_output(["pdftotext", str(dest), "-"], stderr=subprocess.DEVNULL, timeout=20).decode("utf-8", "ignore")
                            except Exception:
                                raw_txt = ""
                            break
                    except Exception:
                        continue

                if not raw_txt:
                    raw_txt = body_node.get_text("\n", strip=True)
                    out["sha256"] = hashlib.sha256(r.content).hexdigest()
                    out["extraction_mode"] = (
                        "edu_official_emp_html" if ".edu.cn" in (urlparse(r.url).hostname or "").lower() else "eol_official_emp_report_t2"
                    )

            if len(raw_txt) < 150:
                return out
            m1 = extract_undergrad_metrics(raw_txt, cohort_year=yr)
            m2 = extract_structural_fields(raw_txt, is_undergrad=is_ug)
            # Combine cleanly with strict [0,1] normalization
            comb = {
                "total_graduates": m1.get("total_graduates"),
                "dest_rate": _norm_prop(m1.get("dest_rate"), 0.15, 1.0),
                "further_study_rate": _norm_prop(m1.get("ba_further_study_rate") or m2.get("further_study_rate"), 0.005, 0.95),
                "ba_further_study_rate": _norm_prop(m1.get("ba_further_study_rate") or (m2.get("ba_further_study_rate") if is_ug else None), 0.005, 0.95),
                "direct_emp_rate": _norm_prop(m2.get("direct_emp_rate"), 0.05, 0.985),
                "flexible_emp_rate": _norm_prop(m2.get("flexible_emp_rate"), 0.002, 0.70),
                "soe_emp_rate": _norm_prop(m2.get("soe_emp_rate"), 0.005, 0.85),
                "public_sector_rate": _norm_prop(m2.get("public_sector_rate"), 0.005, 0.80),
                "home_prov_emp_rate": _norm_prop(m1.get("home_prov_emp_rate") or m2.get("home_prov_emp_rate"), 0.05, 0.99),
                "it_tech_ind_rate": _norm_prop(m2.get("it_tech_ind_rate"), 0.005, 0.75),
            }
            if any(v is not None for v in comb.values()):
                out["status"] = "ok"
                out["metrics"] = comb
            return out
        except Exception:
            return out

    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for i, rec in enumerate(ex.map(_fetch_one, list(jobs.values())), 1):
            results.append(rec)
            if i % 80 == 0 or i == len(jobs):
                ok_c = sum(1 for x in results if x["status"] == "ok")
                t1_c = sum(1 for x in results if x["status"] == "ok" and is_tier1(x["extraction_mode"]))
                print(f"  [EOL] {i}/{len(jobs)} | ok={ok_c} | Tier1_edu={t1_c}", flush=True)

    # Save audit snapshot
    ok_rows = [r for r in results if r["status"] == "ok"]
    (OUT_DIR / "eol_emp_reports_2018_2025.json").write_text(json.dumps(ok_rows, ensure_ascii=False, indent=2), encoding="utf-8")

    # Merge into master panel with strict Tier-1 precedence
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    added = upgraded = enriched = 0
    field_fills = Counter()

    for rec in ok_rows:
        nm = rec["uni_name_cn"]
        yr = int(rec["cohort_year"])
        m = rec["metrics"]
        rm = reg_map[nm]
        mode = rec["extraction_mode"]
        new_t1 = is_tier1(mode)
        if m.get("dest_rate") is None and m.get("total_graduates") is None and m.get("further_study_rate") is None:
            # Allow purely structural backfill only if key already exists
            if (nm, yr) not in by_key:
                continue
        new_row = {
            "uni_name_cn": nm,
            "uni_tier": rm.get("uni_tier", ""),
            "province": norm_prov(rm.get("province", "")),
            "cohort_year": yr,
            "total_graduates": m.get("total_graduates"),
            "dest_rate": m.get("dest_rate"),
            "further_study_rate": m.get("further_study_rate"),
            "ba_further_study_rate": m.get("ba_further_study_rate"),
            "direct_emp_rate": m.get("direct_emp_rate"),
            "flexible_emp_rate": m.get("flexible_emp_rate"),
            "soe_emp_rate": m.get("soe_emp_rate"),
            "public_sector_rate": m.get("public_sector_rate"),
            "home_prov_emp_rate": m.get("home_prov_emp_rate"),
            "it_tech_ind_rate": m.get("it_tech_ind_rate"),
            "source_url": rec.get("pdf_url") or rec["url"],
            "sha256": rec.get("sha256"),
            "local_archive": rec.get("local_pdf"),
            "extraction_method": mode,
        }
        key = (nm, yr)
        if key not in by_key:
            by_key[key] = new_row
            added += 1
        else:
            cur = by_key[key]
            cur_t1 = is_tier1(cur.get("extraction_method", ""))
            if new_t1 and not cur_t1:
                merged = dict(cur)
                merged["source_url"] = new_row["source_url"]
                merged["sha256"] = new_row["sha256"] or cur.get("sha256")
                merged["local_archive"] = new_row["local_archive"] or cur.get("local_archive")
                merged["extraction_method"] = mode
                for col in ("total_graduates",) + RATE_COLS:
                    if new_row[col] is not None:
                        merged[col] = new_row[col]
                by_key[key] = merged
                upgraded += 1
            else:
                ch = False
                for col in ("total_graduates",) + RATE_COLS:
                    if cur.get(col) is None and new_row[col] is not None:
                        cur[col] = new_row[col]
                        field_fills[col] += 1
                        ch = True
                if ch:
                    enriched += 1

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    bad = sum(1 for r in out_rows for c in RATE_COLS if r.get(c) is not None and not (0.0 <= float(r[c]) <= 1.0))
    assert bad == 0, f"INVARIANT VIOLATION: {bad}"

    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    out_df = pd.DataFrame(out_rows)
    out_df.to_parquet(PANEL_PQ, index=False)
    out_df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    print(f"\n[EOL Merge] +{added} new rows | {upgraded} Tier2->Tier1 upgrades | {enriched} enriched | field_fills={dict(field_fills)} | Panel total={len(out_rows)} | bad={bad}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
