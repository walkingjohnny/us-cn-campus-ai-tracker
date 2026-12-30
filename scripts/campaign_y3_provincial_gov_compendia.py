#!/usr/bin/env python3
"""
campaign_y3_provincial_gov_compendia.py
=======================================
Campaign Y3 (Round 3 of 10-Round Sweep):
  Harvest official Provincial Education Commission (`.gov.cn`) annual quality report
  compendia & direct provincial-hosted PDFs:
    - Beijing Municipal Education Commission (`jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/`)
      hosting 2024 & 2025 (and any earlier) official PDFs for ALL Beijing vocational colleges.
    - Shandong Provincial Education Department (`edu.shandong.gov.cn`) direct-hosted
      2023-2024 undergraduate quality report PDFs (auto-identifying university from PDF text).
    - Official `edu.cn` direct-PDF discoveries from Wave Y3/Y7 (内蒙古科技大学 2026,
      四川建筑职业技术学院 2025, 广州城建职业学院 2025, 昆明理工大学 2025, etc.).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from collections import Counter
from typing import Any

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_y" / "y3"
FETCH_JSONL = OUT_DIR / "y3_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

BEIJING_PAGES = [
    (2025, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202605/t20260507_4639748.html"),
    (2024, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/202503/t20250319_4038943.html"),
    (None, "https://jw.beijing.gov.cn/bjzj/gdzyreport/gdreport/"),
]

# Aliases for renamed Beijing vocational colleges -> MOE master registry canonical name
UNI_ALIASES = {
    "北京科技职业大学": "北京电子科技职业学院",
    "北京科技经管理学院": "北京科技经营管理学院",
    "民政职业大学": "北京社会管理职业学院",
    "北京北大方正软件职业技术学院": "北京北大方正软件技术学院",
    "四川建筑职业技术大学": "四川建筑职业技术学院",
}

DIRECT_PDFS = [
    ("内蒙古科技大学", "UG", 2026, "https://www.imust.edu.cn/benkejiaoxuezhiliangbaogao.pdf", "内蒙古科技大学2025-2026学年本科教学质量报告"),
    ("四川建筑职业技术学院", "VOC", 2025, "https://www.scac.edu.cn/zlbg-year2025.pdf", "四川建筑职业技术学院高等职业教育质量年度报告2025"),
    ("广州城建职业学院", "VOC", 2025, "https://jypd.gzccc.edu.cn/__local/E/E9/7D/8CFFB09C9F27EB57EA73FB4522B_40A3F2F6_123065.pdf", "广州城建职业学院2025届毕业生就业质量报告"),
    ("昆明理工大学", "UG", 2025, "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf", "昆明理工大学2024-2025学年本科教学质量报告"),
    ("青岛电影学院", "UG", 2024, "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=c9ee028591cc41a998c75bc5e6d359c3.pdf", "青岛电影学院2023-2024学年本科教学质量报告"),
    ("山东政法学院", "UG", 2024, "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=6b68e86851af4cee826a37a1fa55b149.pdf", "山东政法学院2023-2024学年本科教学质量报告"),
    (None, "UG", 2024, "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=37d9877125264a7b8d7f957288db9be1.pdf", "山东省2023-2024学年本科教学质量报告"),
    (None, "UG", 2024, "http://edu.shandong.gov.cn/module/download/downfile.jsp?classid=0&filename=dbe126928c5f424197197b2a733e8f57.pdf", "山东省2023-2024学年本科教学质量报告"),
]


def _match_uni(text: str, reg_names_sorted: list[str]) -> str | None:
    for alias, canon in UNI_ALIASES.items():
        if alias in text:
            return canon
    for name in reg_names_sorted:
        if len(name) >= 4 and name in text:
            return name
    return None


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR):
        d.mkdir(parents=True, exist_ok=True)

    reg_list = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg_list}
    reg_names_sorted = sorted(reg_map.keys(), key=len, reverse=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest_keys = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    done_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    pdf_jobs: list[tuple[str | None, str, int | None, str, str]] = list(DIRECT_PDFS)
    seen_urls = {x[3] for x in pdf_jobs}

    # Crawl Beijing Municipal Education Commission compendium pages
    visited_pages: set[str] = set()
    page_queue = list(BEIJING_PAGES)
    while page_queue:
        forced_yr, purl = page_queue.pop(0)
        if purl in visited_pages:
            continue
        visited_pages.add(purl)
        code, raw, _, final_u = _http_get(sess, purl, timeout=(8, 15))
        if code != 200 or len(raw) < 500:
            continue
        try:
            html = raw.decode("utf-8")
        except Exception:
            html = raw.decode("gb18030", "ignore")
        soup = BeautifulSoup(html, "html.parser")
        for a in soup.find_all("a", href=True):
            txt = a.get_text(" ", strip=True)
            href = a["href"].strip()
            if not href or href.startswith(("javascript:", "#")):
                continue
            full = urllib.parse.urljoin(final_u, href)
            if full.lower().endswith(".pdf"):
                if "参与" in txt or "有限公司" in txt or "北京市高等职业教育质量年度报告" in txt or "北京市职业教育质量年度报告" in txt:
                    continue
                if full in seen_urls:
                    continue
                uni = _match_uni(txt, reg_names_sorted)
                if not uni:
                    continue
                yr = forced_yr or _infer_year(txt, full)
                if yr and (uni, yr) in t1_dest_keys:
                    continue
                seen_urls.add(full)
                grp = "UG" if "本科" in str(reg_map.get(uni, {}).get("level", "")) else "VOC"
                pdf_jobs.append((uni, grp, yr, full, txt))
            elif "gdzyreport/gdreport/" in full and full.endswith(".html") and full not in visited_pages:
                if any(y in txt for y in ("2024", "2025", "2026", "2023")):
                    page_queue.append((_infer_year(txt, full), full))

    print(f"[Y3 GOV COMPENDIA] Queued {len(pdf_jobs)} official PDFs (Beijing gov.cn + Shandong gov.cn + direct edu.cn)...", flush=True)

    lock = threading.Lock()
    stats = Counter()

    def _fetch_pdf(job: tuple[str | None, str, int | None, str, str]) -> int:
        uni, grp, forced_yr, url, hint = job
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        code, raw, _, final_u = _http_get(s, url, timeout=(8, 35))
        if code != 200 or not raw.startswith(b"%PDF") or len(raw) < 5000:
            return 0
        sha = hashlib.sha256(raw).hexdigest()
        if sha in done_shas:
            return 0
        tmp_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
        tmp = tmp_dir / f"tmp_{sha[:10]}.pdf"
        tmp.write_bytes(raw)
        try:
            txt = subprocess.check_output(["pdftotext", str(tmp), "-"], stderr=subprocess.DEVNULL, timeout=20).decode("utf-8", "ignore")
        except Exception:
            txt = ""
        if not uni:
            uni = _match_uni(hint + "\n" + txt[:2000], reg_names_sorted)
        if not uni:
            tmp.unlink(missing_ok=True)
            return 0
        yr = forced_yr or _infer_year(hint + "\n" + txt[:2500], final_u)
        if not yr or yr < 2018 or yr > 2026:
            tmp.unlink(missing_ok=True)
            return 0
        r = reg_map.get(uni, {})
        grp_real = "UG" if "本科" in str(r.get("level", "")) else "VOC"
        out_dir = UG_PDF_DIR if grp_real == "UG" else VOC_PDF_DIR
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.pdf"
        tmp.rename(fp)
        is_ug = grp_real == "UG"

        if len(txt.strip()) < 800:
            rec = {
                "group": grp_real, "uni_name_cn": uni, "uni_tier": r.get("uni_tier", ""),
                "province": r.get("province", ""), "cohort_year": yr, "source_url": final_u,
                "sha256": sha, "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
                "raw_bytes": len(raw), "status": "pdf_scanned", "metrics": {}, "audit_snippet": hint[:120],
            }
        else:
            metrics, snip = parse_text_upgraded(txt, yr, is_ug)
            st = "pdf_ok" if metrics.get("dest_rate") is not None else "pdf_no_dest"
            rec = {
                "group": grp_real, "uni_name_cn": uni, "uni_tier": r.get("uni_tier", ""),
                "province": r.get("province", ""), "cohort_year": yr, "source_url": final_u,
                "sha256": sha, "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
                "raw_bytes": len(raw), "status": st, "metrics": metrics, "audit_snippet": (snip or hint)[:120],
            }
        with lock:
            if sha in done_shas:
                return 0
            done_shas.add(sha)
            with FETCH_JSONL.open("a", encoding="utf-8") as fout:
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
            stats[rec["status"]] += 1
            print(f"  [Y3-HIT] {uni} {yr} ({grp_real}) | {rec['status']} | dest={rec['metrics'].get('dest_rate')} | {final_u[:80]}", flush=True)
        return 1

    t0 = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        list(ex.map(_fetch_pdf, pdf_jobs))
    print(f"[Y3 CRAWL DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        if st == "pdf_no_dest":
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or not is_genuine_report_text(fp, is_ug):
                continue
            if sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None) < 2:
                continue
        elif not has_dest:
            continue

        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_y3_gov_pdf"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                    by_gy[(o["group"], yr)] += 1
                continue
            if not has_dest:
                continue
            ex.update({
                "extraction_method": method,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": "pdf",
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Y3_gov_compendium: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
                "raw_format": "pdf",
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Y3_gov_compendium: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Y3_official_gov_meta_no_headline_dest",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            if has_dest:
                added_dest += 1
            else:
                added_meta += 1
            by_gy[(o["group"], yr)] += 1

        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
                "uni_name_cn": uni,
                "province": o.get("province", ""),
                "cohort_year": yr,
                "dest_rate": m.get("dest_rate"),
                "total_graduates": m.get("total_graduates"),
                "monthly_income_rmb": m.get("monthly_income_rmb"),
                "major_match_rate": m.get("major_match_rate"),
                "employer_satisfaction": m.get("employer_satisfaction"),
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
            })

    if added_dest + upgraded_t2 + upgraded_t1_dest + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[Y3 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "crawl":
        return stage_crawl()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
