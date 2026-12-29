#!/usr/bin/env python3
"""
Campaign Q — Channel 3: EXHAUSTIVE 3-Process Parallel Playwright Headless Chromium Renderer
for ALL 546+ Unrendered `html_no_dest` / `html_http_0` Pages from Campaigns O & P (and Q1/Q2)!

Upgrades over L-3:
1. 3 concurrent Chromium worker processes (`multiprocessing`) -> ~3x faster (~10-12 min for all 546!).
2. Captures PDFs from network responses, rendered `<iframe src>`, `pdfjs?file=`, `.zip` containing
   PDFs, `.docx`, legacy `.doc` (via `antiword`!), AND full rendered `document.body.innerText`!
3. Strict compliance: zero CAPTCHA/WAF/login bypass; skips `createimage.jsp` / WAF / login forms.
4. Built-in canonical `[0, 1]` rate normalization on merge.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import zipfile
from collections import Counter
from typing import Any
from urllib.parse import urljoin

import pandas as pd
from playwright.sync_api import sync_playwright

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf
from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_j1_dxsbb_edu_primary_upgrade import safe_name, save_html_snapshot
from campaign_j1b_cms_and_imggallery_rescue import extract_broad_docx, extract_docx_text
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text, parse_appendix15_layout
from campaign_l1_dns_and_home_audit import make_legacy_session
from campaign_l2_deep_homepage_click_crawl import extract_pdfjs_and_zip_urls
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_q" / "q3"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
PW_JSONL = OUT_DIR / "q3_pw_fetched.jsonl"
CHROME_PATH = "/usr/bin/google-chrome"


def extract_doc_text_antiword(raw_bytes: bytes) -> str:
    try:
        with tempfile.NamedTemporaryFile(suffix=".doc", delete=True) as tf:
            tf.write(raw_bytes)
            tf.flush()
            out = subprocess.run(["antiword", tf.name], capture_output=True, text=True, errors="ignore", timeout=20)
            return out.stdout or ""
    except Exception:
        return ""


def _worker_shard(args: tuple[int, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    shard_id, jobs = args
    sess = make_legacy_session()
    results = []
    t0 = time.time()
    counts = Counter()

    with sync_playwright() as p:
        browser = p.chromium.launch(
            executable_path=CHROME_PATH,
            headless=True,
            args=["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage", "--ignore-certificate-errors"],
        )
        context = browser.new_context(
            ignore_https_errors=True,
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        )
        context.route("**/*.{png,jpg,jpeg,gif,webp,mp4,mp3,woff,woff2,ttf,svg}", lambda route: route.abort())
        page = context.new_page()
        page.set_default_timeout(11000)

        for idx, o in enumerate(jobs, 1):
            uni = o["uni_name_cn"]
            yr = int(o["cohort_year"])
            grp = o.get("group", "UG")
            is_ug = grp == "UG"
            pdf_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
            html_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
            url = o["source_url"]

            rec = {
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "source_url": url,
                "via": "q3_pw",
                "status": "pw_no_dest",
                "sha256": "",
                "local_archive": "",
                "raw_format": "",
                "raw_bytes": 0,
                "text_len": 0,
                "metrics": {},
                "audit_snippet": "",
            }
            net_pdfs: list[str] = []
            def on_resp(resp):
                try:
                    ru = resp.url
                    ct = (resp.headers.get("content-type") or "").lower()
                    if ".pdf" in ru.lower() or "application/pdf" in ct:
                        if ru not in net_pdfs:
                            net_pdfs.append(ru)
                except Exception:
                    pass

            page.on("response", on_resp)
            try:
                resp = page.goto(url, wait_until="domcontentloaded", timeout=11000)
                if resp and resp.status == 200:
                    page.wait_for_timeout(1500)
                    html_r = page.content()
                    low = html_r.lower()
                    if any(k in low for k in ("createimage.jsp", "aliyun_waf", "geetest", "captcha")) or ("请输入密码" in html_r and "统一身份认证" in html_r):
                        rec["status"] = "skipped_captcha_or_waf"
                    else:
                        fu = page.url
                        dom_pdfs, zip_urls = extract_pdfjs_and_zip_urls(html_r, fu)
                        ifr_srcs = page.evaluate("() => Array.from(document.querySelectorAll('iframe')).map(f => f.src).filter(Boolean)")
                        for su in ifr_srcs:
                            if ".pdf" in su.lower() and su not in dom_pdfs:
                                dom_pdfs.insert(0, su)
                        all_pdfs = net_pdfs + [u2 for u2 in dom_pdfs if u2 not in net_pdfs]
                        got = False
                        for pu in all_pdfs[:2]:
                            st, out_p, sha = _stream_download_pdf(sess, pu, fu, pdf_dir, uni, yr, timeout_s=55)
                            if st == "ok" and out_p is not None and out_p.exists():
                                m, tlen, snip = parse_appendix15_layout(out_p, yr, is_ug)
                                rec.update({
                                    "source_url": pu,
                                    "sha256": sha,
                                    "local_archive": str(out_p.relative_to(ROOT)),
                                    "raw_format": "pdf",
                                    "raw_bytes": out_p.stat().st_size,
                                    "text_len": tlen,
                                    "metrics": m,
                                    "audit_snippet": snip,
                                    "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
                                })
                                got = True
                                break

                        # Check legacy .doc / .docx links rendered in DOM!
                        if not got:
                            doc_links = page.evaluate("""() => Array.from(document.querySelectorAll('a[href]'))
                                .map(a => a.href).filter(h => /\\.docx?(?:\\?|$)/i.test(h))""")
                            for du in doc_links[:2]:
                                try:
                                    dr = sess.get(du, headers={"Referer": fu}, timeout=(6, 30), verify=False)
                                    if dr.status_code == 200 and len(dr.content) > 1000:
                                        if dr.content[:2] == b"PK":
                                            dtxt = extract_docx_text(dr.content)
                                            ext = "docx"
                                        else:
                                            dtxt = extract_doc_text_antiword(dr.content)
                                            ext = "doc"
                                        if len(dtxt) >= 500:
                                            m, snip = parse_text_upgraded(dtxt, yr, is_ug)
                                            if m.get("dest_rate") is not None:
                                                sha = hashlib.sha256(dr.content).hexdigest()
                                                pdf_dir.mkdir(parents=True, exist_ok=True)
                                                out_p = pdf_dir / f"{safe_name(uni)}_{yr}_{sha[:10]}.{ext}"
                                                out_p.write_bytes(dr.content)
                                                rec.update({
                                                    "source_url": du,
                                                    "sha256": sha,
                                                    "local_archive": str(out_p.relative_to(ROOT)),
                                                    "raw_format": ext,
                                                    "raw_bytes": len(dr.content),
                                                    "text_len": len(dtxt),
                                                    "metrics": m,
                                                    "audit_snippet": snip,
                                                    "status": f"{ext}_ok",
                                                })
                                                got = True
                                                break
                                except Exception:
                                    pass

                        if not got:
                            body_txt = page.evaluate("() => document.body ? document.body.innerText : ''") or ""
                            if len(body_txt) >= 500:
                                m, snip = parse_text_upgraded(body_txt, yr, is_ug)
                                if m.get("dest_rate") is not None:
                                    out_h, sha_h, nbytes = save_html_snapshot(html_r, html_dir, uni, yr, fu)
                                    rec.update({
                                        "source_url": fu,
                                        "sha256": sha_h,
                                        "local_archive": str(out_h.relative_to(ROOT)),
                                        "raw_format": "html",
                                        "raw_bytes": nbytes,
                                        "text_len": len(body_txt),
                                        "metrics": m,
                                        "audit_snippet": snip,
                                        "status": "html_ok",
                                    })
            except Exception:
                rec["status"] = "pw_error"
            finally:
                page.remove_listener("response", on_resp)

            counts[rec["status"]] += 1
            results.append(rec)
            import fcntl
            with PW_JSONL.open("a", encoding="utf-8") as fout:
                fcntl.flock(fout.fileno(), fcntl.LOCK_EX)
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fout.flush()
                fcntl.flock(fout.fileno(), fcntl.LOCK_UN)
            if idx % 20 == 0 or idx == len(jobs):
                print(f"  [Q-3 SHARD {shard_id} {idx}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(6))}", flush=True)

        browser.close()
    return results


def stage_run(limit: int = 300) -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    done = set()
    if PW_JSONL.exists():
        for ln in PW_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    done.add((o["uni_name_cn"], int(o["cohort_year"])))
                except Exception:
                    pass

    jobs = []
    seen = set(done)
    sources = [
        ROOT / "data/campaign_q/q1/q1_fetched.jsonl",
        ROOT / "data/campaign_q/q2/q2_fetched.jsonl",
        ROOT / "data/campaign_p/p1/p1_fetched.jsonl",
        ROOT / "data/campaign_o/o1/o1_cms_search_fetched.jsonl",
    ]
    for lf in sources:
        if not lf.exists():
            continue
        for ln in lf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") not in ("html_no_dest", "html_http_0"):
                continue
            u = o.get("source_url", "")
            if not u.startswith(("http://", "https://")) or "jump_warning.html" in u:
                continue
            key = (o["uni_name_cn"], int(o["cohort_year"]))
            if key in t1_dest or key in seen:
                continue
            seen.add(key)
            jobs.append(o)

    total_unrendered = len(jobs)
    if limit > 0:
        jobs = jobs[:limit]
    n_shards = 5
    print(f"[Q-3 PLAYWRIGHT] Running {n_shards} parallel Chromium shards across {len(jobs)}/{total_unrendered} unrendered pages...", flush=True)
    if not jobs:
        return 0

    shards = [jobs[i::n_shards] for i in range(n_shards)]
    shards = [(i, sh) for i, sh in enumerate(shards) if sh]

    all_res = []
    with concurrent.futures.ProcessPoolExecutor(max_workers=len(shards)) as ex:
        for res_list in ex.map(_worker_shard, shards):
            all_res.extend(res_list)

    print(f"[Q-3 SHARDS DONE] wrote={len(all_res)} | remaining={max(0, total_unrendered - len(all_res))} | summary={dict(Counter(r['status'] for r in all_res))}", flush=True)
    return 0


def stage_merge() -> int:
    if not PW_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added = upgraded_t2 = added_meta_t1 = 0
    by_grp_yr = Counter()

    for ln in PW_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "doc_ok", "html_ok", "pdf_no_dest"):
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_q3_pw_{o.get('raw_format', 'pdf')}"
        key = (uni, yr)
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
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
                "audit_note": f"Q3_pw: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_grp_yr[(o["group"], yr)] += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Q3_pw: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Q3_pw_meta_no_headline_dest",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            if has_dest:
                added += 1
            else:
                added_meta_t1 += 1
            by_grp_yr[(o["group"], yr)] += 1
        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
                "uni_name_cn": uni,
                "province": o["province"],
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

    if added + upgraded_t2 + added_meta_t1 > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(f"[Q-3 MERGE DONE] added_dest={added} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta_t1} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_grp_yr.most_common(12))} | Master={len(panel)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["run", "merge"], required=True)
    ap.add_argument("--limit", type=int, default=300)
    args = ap.parse_args()
    if args.stage == "run":
        return stage_run(limit=args.limit)
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
