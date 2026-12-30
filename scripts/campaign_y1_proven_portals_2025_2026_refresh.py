#!/usr/bin/env python3
"""
campaign_y1_proven_portals_2025_2026_refresh.py
===============================================
Campaign Y1 (Round 1 of 10-Round Sweep):
  Re-crawl the EXACT proven active `.edu.cn` hosts & parent directories of all
  907 universities (675 Regular Undergrad + 232 Vocational) that already yielded
  Tier-1 official reports in earlier years (2018-2024) but are still missing
  Tier-1 `dest_rate` for 2024, 2025, or 2026 (plus any other missing year found
  on the same proven list page!).

  Strict quality guards:
    - Only follow links matching report keywords; hard-reject non-report links
      (校历/作息/信访/支教/招标/采购/招聘/收费/预算/决算/企业参与/地图).
    - Uses `_extract_hidden_binary_urls` for VSB/DownloadAttachUrl/showVsbpdfIframe.
    - Only saves/logs `(uni, yr)` pairs that are NOT yet Tier-1 with `dest_rate`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
import json
import pathlib
import re
import subprocess
import sys
import threading
import time
import urllib.parse
import zipfile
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
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_y" / "y1"
FETCH_JSONL = OUT_DIR / "y1_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "y1_done_unis.txt"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

BAD_KW = (
    "校历", "作息", "信访", "支教", "招标", "采购", "中标", "废标", "竞价",
    "招聘", "聘用", "收费", "预算", "决算", "三公", "地图", "xiaoquditu",
    "xinfang", "xiaoli", "zuoxi", "zhijiaotuan", "企业参与", "有限公司参与",
    "章程", "信息公开年度报告", "信息公开工作报告", "信息公开年报", "艺术教育",
    "思政", "党建", "工会", "食堂", "慰问", "招生简章", "录取分数", "教学日历",
)

GOOD_KW = (
    "本科教学质量报告", "教学质量报告", "本科教学质量", "毕业生就业质量",
    "就业质量年度报告", "就业质量报告", "质量年度报告", "质量年报",
    "高等职业教育质量", "职业教育质量", "人才培养质量年度报告",
    "bkjxzl", "jyzl", "zlnb", "zlbg", "jxzl",
)


def _is_bad_link(text: str, url: str) -> bool:
    comb = (text + " " + url).lower()
    return any(b in comb for b in BAD_KW)


def _is_good_report_hint(text: str, url: str) -> bool:
    if _is_bad_link(text, url):
        return False
    comb = (text + " " + url).lower()
    return any(g in comb for g in GOOD_KW)


def _derive_seed_urls(urls_with_yr: list[tuple[int, str]]) -> list[str]:
    """Derive highest-signal parent directories & host roots from proven Tier-1 URLs."""
    seeds: list[str] = []
    seen: set[str] = set()
    # Sort newest year first
    for _, u in sorted(urls_with_yr, key=lambda x: -x[0]):
        try:
            p = urllib.parse.urlparse(u)
            if not p.scheme.startswith("http") or ".edu.cn" not in p.netloc.lower():
                continue
            origin = f"{p.scheme}://{p.netloc}"
            path = p.path or "/"
            # Avoid deep binary storage dirs (__local, _upload, upload, files, docs, system)
            low_path = path.lower()
            if not any(seg in low_path for seg in ("/__local/", "/_upload/", "/upload", "/files/", "/docs/", "/system/", "/attachment/", "/pdf/", "/static/")):
                parent = path.rsplit("/", 1)[0] + "/"
                if len(parent) > 1 and not re.search(r"/\d{4}/\d{2,4}/$", parent):
                    cand = origin + parent
                    if cand not in seen:
                        seen.add(cand)
                        seeds.append(cand)
                # Also one level up if /info/1045/1234.htm -> no, VSB info/1045/ usually 403s, so keep host root
            if origin + "/" not in seen:
                seen.add(origin + "/")
                seeds.append(origin + "/")
        except Exception:
            continue
    return seeds[:4]


def _save_and_parse_missing(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    url: str,
    raw: bytes,
    hint: str,
    t1_dest_keys: set[tuple[str, int]],
) -> dict[str, Any] | None:
    if _is_bad_link(hint, url):
        return None
    is_ug = grp == "UG"
    sha = hashlib.sha256(raw).hexdigest()

    if raw.startswith(b"%PDF") and len(raw) >= 5000:
        out_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        tmp = out_dir / f"{uni}_tmp_{sha[:8]}.pdf"
        tmp.write_bytes(raw)
        try:
            txt = subprocess.check_output(["pdftotext", str(tmp), "-"], stderr=subprocess.DEVNULL, timeout=16).decode("utf-8", "ignore")
        except Exception:
            txt = ""
        yr = _infer_year(hint + "\n" + txt[:2500], url)
        if not yr or yr < 2018 or yr > 2026 or (uni, yr) in t1_dest_keys:
            tmp.unlink(missing_ok=True)
            return None
        head = (hint + " " + txt[:800]).replace("\n", " ")
        if _is_bad_link(head, url):
            tmp.unlink(missing_ok=True)
            return None
        # For scanned PDFs, require strong report hint in link/title so we never queue non-reports to MinerU
        if len(txt.strip()) < 800:
            if not _is_good_report_hint(hint, url):
                tmp.unlink(missing_ok=True)
                return None
            fp = out_dir / f"{uni}_{yr}_{sha[:8]}.pdf"
            if fp != tmp:
                tmp.rename(fp)
            return {
                "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
                "cohort_year": yr, "source_url": url, "sha256": sha,
                "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
                "raw_bytes": len(raw), "status": "pdf_scanned", "metrics": {},
                "audit_snippet": hint[:120],
            }
        # Text PDF: validate genuine report content
        if not any(k in txt[:4000] for k in ("本科教学质量", "就业质量", "质量年度报告", "质量年报", "去向落实率", "毕业生")):
            tmp.unlink(missing_ok=True)
            return None
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.pdf"
        if fp != tmp:
            tmp.rename(fp)
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        st = "pdf_ok" if metrics.get("dest_rate") is not None else "pdf_no_dest"
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
            "raw_bytes": len(raw), "status": st, "metrics": metrics,
            "audit_snippet": (snip or hint)[:120],
        }

    if raw.startswith(b"PK\x03\x04") and len(raw) >= 4000:
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                if "word/document.xml" not in zf.namelist():
                    return None
                txt = re.sub(r"<[^>]+>", " ", zf.read("word/document.xml").decode("utf-8", "ignore"))
        except Exception:
            return None
        yr = _infer_year(hint + "\n" + txt[:2500], url)
        if not yr or yr < 2018 or yr > 2026 or (uni, yr) in t1_dest_keys:
            return None
        if _is_bad_link(hint + " " + txt[:600], url):
            return None
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        if metrics.get("dest_rate") is None:
            return None
        out_dir = UG_DOC_DIR if is_ug else VOC_DOC_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.docx"
        fp.write_bytes(raw)
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "docx",
            "raw_bytes": len(raw), "status": "docx_ok", "metrics": metrics,
            "audit_snippet": (snip or hint)[:120],
        }
    return None


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    t1_dest_keys: set[tuple[str, int]] = set()
    t1_urls_by_uni: dict[str, list[tuple[int, str]]] = {}
    for r in panel:
        u = r["uni_name_cn"]
        yr = int(r["cohort_year"])
        if is_t1(r.get("extraction_method", "")):
            if r.get("dest_rate") is not None:
                t1_dest_keys.add((u, yr))
            src = str(r.get("source_url", "") or "")
            if ".edu.cn" in src and src.startswith("http"):
                t1_urls_by_uni.setdefault(u, []).append((yr, src))

    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    done_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    # Build target list: all proven .edu.cn unis missing any of 2024/2025/2026
    targets: list[tuple[str, str, list[str]]] = []
    for u, url_list in t1_urls_by_uni.items():
        if u in done_unis:
            continue
        if not any((u, y) not in t1_dest_keys for y in (2024, 2025, 2026)):
            continue
        r = reg.get(u, {})
        lvl = str(r.get("level", ""))
        grp = "UG" if "本科" in lvl else "VOC"
        seeds = _derive_seed_urls(url_list)
        if seeds:
            targets.append((u, grp, seeds))

    # Prioritize Elite-141, then UG, then VOC
    def _prio(item):
        u, grp, _ = item
        t = str(reg.get(u, {}).get("uni_tier", ""))
        if any(x in t for x in ("985", "211", "DoubleFirstClass")):
            return 0
        return 1 if grp == "UG" else 2

    targets.sort(key=_prio)
    print(f"[Y1 PROVEN PORTALS] Refreshing {len(targets)} proven .edu.cn portals (32 threads)...", flush=True)

    lock = threading.Lock()
    stats = Counter()
    done_cnt = 0
    t0 = time.time()

    def _crawl_one(item: tuple[str, str, list[str]]) -> int:
        nonlocal done_cnt
        uni, grp, seeds = item
        r = reg.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")
        sess = requests.Session()
        sess.headers.update({"User-Agent": UA})
        seen_u: set[str] = set()
        queue: list[tuple[str, str, int]] = [(u, uni, 0) for u in seeds]
        hits = 0

        while queue and len(seen_u) < 24:
            url, lbl, depth = queue.pop(0)
            if url in seen_u or depth > 2:
                continue
            seen_u.add(url)
            code, raw, _, final_u = _http_get(sess, url, timeout=(5, 12))
            if code != 200 or len(raw) < 400:
                continue

            if raw.startswith(b"%PDF") or raw.startswith(b"PK\x03\x04"):
                rec = _save_and_parse_missing(uni, grp, tier, prov, final_u, raw, lbl, t1_dest_keys)
                if rec:
                    with lock:
                        if rec["sha256"] not in done_shas:
                            done_shas.add(rec["sha256"])
                            with FETCH_JSONL.open("a", encoding="utf-8") as fout:
                                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                            stats[rec["status"]] += 1
                            hits += 1
                continue

            try:
                html = raw.decode("utf-8")
            except Exception:
                html = raw.decode("gb18030", "ignore")
            tm = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
            ptitle = re.sub(r"\s+", " ", tm.group(1)).strip() if tm else lbl

            # Hidden binary attachments (only when on report-related page or link)
            for _, att_u, att_lbl in _extract_hidden_binary_urls(html, final_u)[:6]:
                h_lbl = att_lbl if att_lbl and att_lbl != "js_embed" else ptitle
                if att_u not in seen_u and _is_good_report_hint(h_lbl, att_u):
                    queue.insert(0, (att_u, h_lbl, depth + 1))

            if depth < 2:
                soup = BeautifulSoup(html, "html.parser")
                # Prioritize 2025/2026/2024 links first
                cands: list[tuple[int, str, str]] = []
                for a in soup.find_all("a", href=True):
                    txt = a.get_text(" ", strip=True)
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    full = urllib.parse.urljoin(final_u, href)
                    if full in seen_u or _is_bad_link(txt, full):
                        continue
                    if not _is_good_report_hint(txt, full):
                        continue
                    # Stay on same root domain
                    try:
                        h1 = urllib.parse.urlparse(final_u).netloc.lower()
                        h2 = urllib.parse.urlparse(full).netloc.lower()
                        if ".".join(h1.split(".")[-3:]) != ".".join(h2.split(".")[-3:]):
                            continue
                    except Exception:
                        continue
                    pr = 0 if any(y in (txt + full) for y in ("2026", "2025", "2024")) else 1
                    cands.append((pr, full, txt or ptitle))
                cands.sort(key=lambda x: x[0])
                for _, full, clbl in cands[:12]:
                    queue.append((full, clbl, depth + 1))

        with lock:
            done_cnt += 1
            with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
                fd.write(uni + "\n")
            if done_cnt % 60 == 0 or done_cnt == len(targets):
                print(
                    f"  [Y1 {done_cnt}/{len(targets)} in {time.time()-t0:.1f}s] stats={dict(stats)}",
                    flush=True,
                )
        return hits

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_crawl_one, targets))
    print(f"[Y1 CRAWL DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)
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
        if st not in ("pdf_ok", "docx_ok", "pdf_no_dest"):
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_y1_{o.get('raw_format','pdf')}"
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
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Y1_proven_refresh: {str(o.get('audit_snippet',''))[:120]}",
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
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Y1_proven_refresh: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Y1_official_report_meta_no_headline_dest",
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
        f"[Y1 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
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
