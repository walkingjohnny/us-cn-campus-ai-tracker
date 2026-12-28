#!/usr/bin/env python3
"""
Campaign H-2: Historical & Recent (2018-2026) Failed Official .edu.cn URL Rescue.
Targets ~1,000 already-discovered official .edu.cn URLs from:
  - data/undergrad_quality/state/fetched_reports.jsonl (686 html_no_pdf + NOT_PDF + timeouts)
  - data/undergrad_quality/campaign_f/fetched_f.jsonl (89 pdf_http_200 octet-stream + html_fail_200 + timeouts)
  - data/vocational_2024_2025/campaign_f_deep/fetched_voc_f.jsonl (retryable failures)
Applies html.unescape, 8-pattern CMS PDF extractor, raw %PDF magic-byte check,
strict CAPTCHA skipping (createimage.jsp), CJK-despace + comma-int cleaning,
and 0.55<=dest_rate<0.998 guard.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import html as html_lib
import json
import pathlib
import re
import subprocess
import sys
import time
from collections import Counter
from typing import Any

import pandas as pd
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
)
from harvest_undergrad_quality_reports import extract_undergrad_metrics
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields
from rescue_campaign_f_pending_local import RATE_COLS, extract_precision_dest_rate, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_h"
UG_PDF_DIR = OUT_DIR / "h2_ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "h2_voc_pdfs"
FETCHED_JSONL = OUT_DIR / "h2_rescued.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"


def clean_text_cjk(raw: str) -> str:
    t = re.sub(r"</tr\s*>", "\n", raw, flags=re.I)
    t = re.sub(r"<[^>]+>", " ", t)
    t = t.replace("℅", "%").replace("％", "%")
    t = re.sub(r"(\d),(\d{3})(?!\d)", r"\1\2", t)
    t = re.sub(r"(?<=[\u4e00-\u9fff])[ \t]+(?=[\u4e00-\u9fff])", "", t)
    return t


def parse_text_upgraded(raw: str, yr: int, is_ug: bool) -> tuple[dict[str, Any], str]:
    txt = clean_text_cjk(raw)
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
    # Guard extreme dest_rate values
    dr_cur = merged.get("dest_rate")
    if dr_cur is not None:
        fv = float(dr_cur)
        if fv > 1.0:
            fv /= 100.0
        if fv < 0.55 or fv >= 0.998:
            dr2, snip2 = extract_precision_dest_rate(txt, is_undergrad=is_ug)
            if dr2 is not None:
                fv2 = float(dr2) / 100.0 if float(dr2) > 1.0 else float(dr2)
                if 0.55 <= fv2 < 0.998:
                    merged["dest_rate"] = round(fv2, 4)
                    snip = snip2
                else:
                    merged.pop("dest_rate", None)
            else:
                merged.pop("dest_rate", None)
    return merged, snip


def parse_pdf_upgraded(pdf_path: pathlib.Path, yr: int, is_ug: bool) -> tuple[dict[str, Any], int, str]:
    try:
        raw = subprocess.check_output(["pdftotext", str(pdf_path), "-"], text=True, errors="ignore", timeout=25)
    except Exception:
        return {}, 0, ""
    tlen = len(raw.strip())
    if tlen < 300:
        return {}, tlen, ""
    m, snip = parse_text_upgraded(raw, yr, is_ug)
    return m, tlen, snip


def fast_get_html(sess: requests.Session, url: str) -> tuple[int, str, str]:
    urls = [url]
    if url.startswith("https://"):
        urls.append("http://" + url[8:])
    last_code = 0
    for u in urls:
        try:
            r = sess.get(u, timeout=(6, 14), verify=False, allow_redirects=True)
            last_code = r.status_code
            if r.status_code in (403, 404, 410, 412):
                return r.status_code, r.url, ""
            if r.status_code != 200:
                continue
            raw = r.content
            if raw[:4] == b"%PDF":
                return 200, r.url, "__RAW_PDF__"
            for enc in ("utf-8", "gb18030", "gbk"):
                try:
                    h = raw.decode(enc)
                    if "createimage.jsp" in h.lower():
                        return 499, r.url, ""
                    return 200, r.url, h
                except UnicodeDecodeError:
                    continue
            return 200, r.url, raw.decode("utf-8", "ignore")
        except Exception:
            continue
    return last_code, url, ""


def rescue_one(job: dict[str, Any]) -> dict[str, Any]:
    grp = job["group"]
    is_ug = grp == "UG"
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    dest_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    page_url = html_lib.unescape((job.get("page_url") or "").strip())
    pdf_url = html_lib.unescape((job.get("pdf_url") or "").strip())

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    rec = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "cohort_year": yr,
        "page_url": page_url,
        "pdf_url": pdf_url,
        "via": job["via"],
        "status": "init",
        "sha256": "",
        "local_pdf": "",
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }

    html_text = ""
    if not pdf_url and page_url:
        code, fu, h = fast_get_html(sess, page_url)
        if code == 499:
            rec["status"] = "skipped_captcha"
            return rec
        if h == "__RAW_PDF__":
            pdf_url = fu
        elif code == 200 and h:
            page_url = fu
            html_text = h
            pdfs = extract_8pattern_pdfs(h, fu)
            if pdfs:
                first = pdfs[0]
                pdf_url = html_lib.unescape(first[0] if isinstance(first, (tuple, list)) else str(first))
        else:
            rec["status"] = f"html_http_{code}"
            return rec

    rec["page_url"] = page_url
    rec["pdf_url"] = pdf_url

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
        # If download failed (e.g. CAPTCHA on attachment) AND we have rich HTML text, fall through to HTML check!
        if not html_text:
            return rec

    if html_text:
        txt = BeautifulSoup(html_text, "html.parser").get_text("\n", strip=True)
        rec["text_len"] = len(txt)
        if len(txt) >= 600:
            m, snip = parse_text_upgraded(txt, yr, is_ug)
            rec["metrics"] = m
            rec["audit_snippet"] = snip
            rec["status"] = "html_ok" if m.get("dest_rate") is not None else "html_no_dest"
            return rec
        rec["status"] = "html_too_short"
    return rec


def stage_fetch() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_t1_dest = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))

    jobs = []
    seen = set(done_keys)

    # 1. fetched_f.jsonl (highest yield: pdf_http_200 octet-stream + html_fail_200 + timeouts)
    f_path = ROOT / "data" / "undergrad_quality" / "campaign_f" / "fetched_f.jsonl"
    if f_path.exists():
        for ln in f_path.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            st = r.get("status") or ""
            if st in ("pdf_ok", "html_ok", "pdf_http_404", "pdf_http_403", "pdf_http_412", "pdf_scanned"):
                continue
            yr = int(r.get("cohort_year") or 0)
            uni = (r.get("uni_name_cn") or "").strip()
            if not uni or yr < 2018 or (uni, yr) in have_t1_dest or (uni, yr) in seen:
                continue
            pu = (r.get("pdf_url") or "").strip()
            pgu = (r.get("page_url") or r.get("url") or "").strip()
            if not pu and not pgu:
                continue
            seen.add((uni, yr))
            rm = reg_map.get(uni, {})
            jobs.append({
                "group": "VOC" if rm.get("level") == "专科" else "UG",
                "uni_name_cn": uni,
                "uni_tier": rm.get("uni_tier", r.get("uni_tier", "")),
                "province": rm.get("province", r.get("province", "")),
                "cohort_year": yr,
                "page_url": pgu,
                "pdf_url": pu if st == "pdf_http_200" else "",
                "via": f"h2_from_f_{st}",
            })

    # 2. fetched_reports.jsonl (686 html_no_pdf + NOT_PDF + connection/timeout errors across 2018-2025)
    r_path = ROOT / "data" / "undergrad_quality" / "state" / "fetched_reports.jsonl"
    if r_path.exists():
        for ln in r_path.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            if r.get("status") == "ok":
                continue
            err = str(r.get("error") or "")
            if any(x in err for x in ("HTTP_404", "HTTP_410", "HTTP_403", "HTTP_412")):
                continue
            yr = int(r.get("cohort_year") or 0)
            uni = (r.get("uni_name_cn") or "").strip()
            if not uni or yr < 2018 or (uni, yr) in have_t1_dest or (uni, yr) in seen:
                continue
            url = (r.get("url") or "").strip()
            pu = (r.get("pdf_url") or "").strip()
            if not url and not pu:
                continue
            seen.add((uni, yr))
            rm = reg_map.get(uni, {})
            is_direct_pdf = bool(pu) or url.lower().endswith(".pdf") or r.get("is_pdf")
            jobs.append({
                "group": "VOC" if rm.get("level") == "专科" else "UG",
                "uni_name_cn": uni,
                "uni_tier": rm.get("uni_tier", r.get("uni_tier", "")),
                "province": rm.get("province", r.get("province", "")),
                "cohort_year": yr,
                "page_url": "" if (is_direct_pdf and not url.endswith((".htm", ".html"))) else url,
                "pdf_url": pu or (url if is_direct_pdf else ""),
                "via": f"h2_from_old_{r.get('status')}",
            })

    # 3. fetched_voc_f.jsonl (retryable vocational failures)
    vf_path = ROOT / "data" / "vocational_2024_2025" / "campaign_f_deep" / "fetched_voc_f.jsonl"
    if vf_path.exists():
        for ln in vf_path.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            st = r.get("status") or ""
            if st in ("pdf_ok", "html_ok", "pdf_http_404", "pdf_http_403", "pdf_http_412", "pdf_scanned"):
                continue
            yr = int(r.get("cohort_year") or 0)
            uni = (r.get("uni_name_cn") or "").strip()
            if not uni or yr < 2018 or (uni, yr) in have_t1_dest or (uni, yr) in seen:
                continue
            pu = (r.get("pdf_url") or "").strip()
            pgu = (r.get("page_url") or r.get("url") or "").strip()
            if not pu and not pgu:
                continue
            seen.add((uni, yr))
            rm = reg_map.get(uni, {})
            jobs.append({
                "group": "VOC",
                "uni_name_cn": uni,
                "uni_tier": rm.get("uni_tier", r.get("uni_tier", "")),
                "province": rm.get("province", r.get("province", "")),
                "cohort_year": yr,
                "page_url": pgu,
                "pdf_url": pu if st == "pdf_http_200" else "",
                "via": f"h2_from_vocf_{st}",
            })

    print(f"[H-2 Rescue] Probing {len(jobs)} retryable 2018-2026 official URLs...", flush=True)
    st_cnt = Counter()
    t0 = time.time()
    done = 0
    with open(FETCHED_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=28) as ex:
            futs = [ex.submit(rescue_one, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    st_cnt[f"worker_{type(e).__name__}"] += 1
                    continue
                st_cnt[rec["status"]] += 1
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if done % 60 == 0 or done == len(jobs):
                    fout.flush()
                    print(f"  [{done}/{len(jobs)}] dt={time.time()-t0:.1f}s | {dict(st_cnt.most_common(8))}", flush=True)
    print(f"[H-2 Rescue DONE in {time.time()-t0:.1f}s] {dict(st_cnt)}", flush=True)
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
        tag = f"{'undergrad' if rec['group']=='UG' else 'vocational'}_campaign_h2_{mode}"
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
            print(f"  [H-2 VOC Table] added={len(to_add)} enriched={enr_v} total={len(vdf)}", flush=True)

    print(
        f"[H-2 Merge DONE]\n"
        f"  added={added} | upgraded={upgraded} | filled_dest={filled_dest} | enriched={enriched}\n"
        f"  by_(group,year)={dict(sorted(by_gy.items()))} | total_panel={len(out_rows)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["fetch", "merge"])
    args = ap.parse_args()
    return stage_fetch() if args.stage == "fetch" else stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
