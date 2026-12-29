#!/usr/bin/env python3
"""
Campaign J-1: Direct Official Primary-Source Upgrade from Embedded .edu.cn URLs in dxsbb Archives.
Reads:
  - data/undergrad_quality/state/dxsbb_parsed.json (1,218 unis, 2,480 .edu.cn URLs)
  - data/undergrad_quality/campaign_a_dxsbb_raw.json
  - data/vocational_2024_2025/state/dxsbb_voc_live_urls.json (301 voc unis)

Every upgraded Tier-1 observation is backed by an immutable original PDF OR immutable
raw .html snapshot saved to disk with exact SHA-256 digest (ready for Drive ZIP archival).
Also collects parent directory URLs of verified report pages into j1_parent_dirs.json
for Track J-2 discovery.

Stages:
  --stage fetch           Multi-threaded direct official fetch + PDF/HTML archival + SHA-256
  --stage mineru_submit   Submit J-1 scanned/no-dest PDFs to MinerU v4 Cloud VLM (<=40/batch)
  --stage mineru_harvest  Harvest MinerU v4 results and parse with upgraded CJK/scorecard parser
  --stage merge           Merge verified Tier-1 upgrades into Master Panel & VOC 2024-2025 table
"""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import html as html_lib
import io
import json
import os
import pathlib
import re
import sys
import time
import zipfile
from collections import Counter
from typing import Any
from urllib.parse import urlparse

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf, extract_8pattern_pdfs
from campaign_h2_historical_url_rescue import fast_get_html, parse_pdf_upgraded, parse_text_upgraded
from campaign_i2_scorecard_2col_rescue import parse_scorecard_2col
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

DXSBB_PARSED = ROOT / "data" / "undergrad_quality" / "state" / "dxsbb_parsed.json"
DXSBB_CAMPAIGN_A = ROOT / "data" / "undergrad_quality" / "campaign_a_dxsbb_raw.json"
DXSBB_VOC_URLS = ROOT / "data" / "vocational_2024_2025" / "state" / "dxsbb_voc_live_urls.json"

OUT_DIR = ROOT / "data" / "campaign_j" / "j1"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
FETCHED_JSONL = OUT_DIR / "j1_fetched.jsonl"
PARENT_DIRS_JSON = OUT_DIR / "j1_parent_dirs.json"
MINERU_BATCHES_JSON = OUT_DIR / "j1_mineru_batches.json"
MINERU_RESULTS_JSONL = OUT_DIR / "j1_mineru_results.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
MINERU_BASE = "https://mineru.net/api/v4"

OFFICIAL_DOM_HINTS = (".edu.cn", ".gov.cn", ".bysjy.com.cn", ".jysd.com", ".91job.org.cn", ".jiuyeb.cn", ".xiaoyuan.net")


def is_official_url(u: str) -> bool:
    low = (u or "").strip().lower()
    if not low.startswith(("http://", "https://")):
        return False
    if "dxsbb.com" in low or "gaokao.cn" in low or "eol.cn" in low or "baidu.com" in low:
        return False
    host = urlparse(low).netloc
    return any(h in host for h in OFFICIAL_DOM_HINTS)


def is_ug_tier(tier: str) -> bool:
    return not str(tier or "").startswith("Vocational_College")


def safe_name(s: str) -> str:
    return re.sub(r"[^0-9A-Za-z\u4e00-\u9fff_-]+", "_", s).strip("_")[:60]


def infer_year_from_text_or_url(text: str, url: str = "") -> int | None:
    # Academic year "2023-2024学年" -> cohort 2024
    m = re.search(r"(201[7-9]|202[0-5])\s*[-—–~～至]\s*(201[8-9]|202[0-6])\s*学年", text)
    if m and int(m.group(2)) == int(m.group(1)) + 1:
        return int(m.group(2))
    # Explicit cohort "2024届毕业生" or "2024年毕业生就业质量" or "2024年度就业质量"
    m = re.search(r"(201[8-9]|202[0-6])\s*(?:届|年度?)\s*(?:本科)?毕业生?就业质量", text)
    if m:
        return int(m.group(1))
    m = re.search(r"(201[8-9]|202[0-6])\s*届", text[:2500])
    if m:
        return int(m.group(1))
    m = re.search(r"(201[8-9]|202[0-6])\s*(?:年|年度)\s*(?:高等)?职业教育质量", text)
    if m:
        return int(m.group(1))
    # Fallback from URL path
    m = re.search(r"(201[8-9]|202[0-6])[-_](201[9]|202[0-6])", url)
    if m and int(m.group(2)) == int(m.group(1)) + 1:
        return int(m.group(2))
    return None


def save_html_snapshot(raw_html: str, out_dir: pathlib.Path, uni: str, yr: int, url: str) -> tuple[pathlib.Path, str, int]:
    out_dir.mkdir(parents=True, exist_ok=True)
    header_comment = f"<!-- ARCHIVED_SOURCE_URL: {url} | UNI: {uni} | COHORT_YEAR: {yr} -->\n"
    payload = (header_comment + raw_html).encode("utf-8", errors="replace")
    sha = hashlib.sha256(payload).hexdigest()
    fname = f"{safe_name(uni)}_{yr}_{sha[:10]}.html"
    out_p = out_dir / fname
    if not out_p.exists():
        out_p.write_bytes(payload)
    return out_p, sha, len(payload)


def parent_dir_of(url: str) -> str:
    p = urlparse(url)
    if not p.scheme or not p.netloc:
        return ""
    path = p.path or "/"
    if "/" not in path.rstrip("/"):
        return ""
    parent = path.rsplit("/", 1)[0] + "/"
    if parent == "/":
        return ""
    return f"{p.scheme}://{p.netloc}{parent}"


def fetch_one_job(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    grp = job["group"]
    is_ug = grp == "UG"
    pdf_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    html_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
    urls: list[str] = job["urls"]

    # Prefer direct PDF URLs first, then .edu.cn HTML pages
    ordered = sorted(
        list(dict.fromkeys(html_lib.unescape(u.strip()) for u in urls if u.strip())),
        key=lambda u: (0 if ".pdf" in u.lower() else 1, 0 if ".edu.cn" in u.lower() else 1),
    )

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    rec: dict[str, Any] = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "cohort_year": yr,
        "detected_year": yr,
        "via": job["via"],
        "tried_urls": ordered[:5],
        "page_url": "",
        "pdf_url": "",
        "source_url": "",
        "status": "init",
        "sha256": "",
        "local_archive": "",
        "raw_format": "",
        "raw_bytes": 0,
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
        "parent_dir": "",
    }

    best_partial: dict[str, Any] | None = None

    for cand_u in ordered[:4]:
        page_url = cand_u
        pdf_url = cand_u if (".pdf" in cand_u.lower() or "download.jsp" in cand_u.lower()) else ""
        html_text = ""

        if not pdf_url:
            code, fu, h = fast_get_html(sess, page_url)
            if code == 499:
                rec["status"] = "skipped_captcha"
                continue
            if h == "__RAW_PDF__":
                pdf_url = fu
                page_url = fu
            elif code == 200 and h:
                page_url = fu
                html_text = h
                pdir = parent_dir_of(fu)
                if pdir and ".edu.cn" in urlparse(fu).netloc.lower():
                    rec["parent_dir"] = pdir
                pdfs = extract_8pattern_pdfs(h, fu)
                if pdfs:
                    first = pdfs[0]
                    pdf_url = html_lib.unescape(first[0] if isinstance(first, (tuple, list)) else str(first))
            else:
                rec["status"] = f"html_http_{code}"
                continue

        # Attempt PDF download if found
        if pdf_url:
            if "download.jsp" in pdf_url.lower() and page_url and page_url != pdf_url:
                try:
                    sess.get(page_url, timeout=7, verify=False)
                except Exception:
                    pass
            st, out_p, sha = _stream_download_pdf(sess, pdf_url, page_url or pdf_url, pdf_dir, uni, yr, timeout_s=65)
            if st == "ok" and out_p is not None and out_p.exists():
                m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
                # Also try 2-col scorecard if dest_rate missing
                if m.get("dest_rate") is None and tlen >= 300 and not is_ug:
                    try:
                        sc = parse_scorecard_2col(out_p, yr)
                        if sc and sc.get("dest_rate") is not None:
                            m["dest_rate"] = sc["dest_rate"]
                            snip = sc.get("snip", snip)
                    except Exception:
                        pass
                rec_cur = dict(rec)
                rec_cur.update({
                    "page_url": page_url,
                    "pdf_url": pdf_url,
                    "source_url": pdf_url,
                    "sha256": sha,
                    "local_archive": str(out_p.relative_to(ROOT)),
                    "raw_format": "pdf",
                    "raw_bytes": out_p.stat().st_size,
                    "text_len": tlen,
                    "metrics": m,
                    "audit_snippet": snip,
                    "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
                })
                if rec_cur["status"] == "pdf_ok":
                    return rec_cur
                if best_partial is None or best_partial["status"] not in ("pdf_scanned", "pdf_no_dest"):
                    best_partial = rec_cur

        # Fallback: official HTML report (save immutable HTML snapshot + SHA-256!)
        if html_text:
            txt = BeautifulSoup(html_text, "html.parser").get_text("\n", strip=True)
            if len(txt) >= 450:
                m, snip = parse_text_upgraded(txt, yr, is_ug)
                if m.get("dest_rate") is not None:
                    # Cross-check year in HTML so we never record wrong year
                    det_yr = infer_year_from_text_or_url(txt, page_url)
                    if det_yr is not None and abs(det_yr - yr) >= 2:
                        # Skip mismatched year page unless we have no better
                        continue
                    out_h, sha_h, nbytes = save_html_snapshot(html_text, html_dir, uni, yr, page_url)
                    rec.update({
                        "page_url": page_url,
                        "pdf_url": pdf_url,
                        "source_url": page_url,
                        "detected_year": det_yr or yr,
                        "sha256": sha_h,
                        "local_archive": str(out_h.relative_to(ROOT)),
                        "raw_format": "html",
                        "raw_bytes": nbytes,
                        "text_len": len(txt),
                        "metrics": m,
                        "audit_snippet": snip,
                        "status": "html_ok",
                    })
                    return rec

    return best_partial if best_partial is not None else rec


def build_jobs() -> list[dict[str, Any]]:
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_t1_dest = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    jobs_by_key: dict[tuple[str, int], dict[str, Any]] = {}

    def add_candidate(uni: str, yr: int, urls: list[str], via: str) -> None:
        if yr < 2018 or yr > 2026:
            return
        if (uni, yr) in have_t1_dest:
            return
        off = [u for u in urls if is_official_url(u)]
        if not off:
            return
        reg = reg_map.get(uni)
        if not reg:
            return
        tier = reg.get("uni_tier", "Regional_Applied_Public")
        key = (uni, yr)
        if key not in jobs_by_key:
            jobs_by_key[key] = {
                "group": "UG" if is_ug_tier(tier) else "VOC",
                "uni_name_cn": uni,
                "uni_tier": tier,
                "province": reg.get("province", ""),
                "cohort_year": yr,
                "urls": [],
                "via": via,
            }
        for u in off:
            if u not in jobs_by_key[key]["urls"]:
                jobs_by_key[key]["urls"].append(u)

    # 1. dxsbb_parsed.json (1,218 universities)
    if DXSBB_PARSED.exists():
        d = json.loads(DXSBB_PARSED.read_text(encoding="utf-8"))
        for uni, item in d.items():
            # Section-specific URLs
            for sec in (item.get("sections") or []):
                yr = sec.get("cohort_year")
                s_urls = sec.get("cited_urls") or []
                if yr and s_urls:
                    add_candidate(uni, int(yr), s_urls, "dxsbb_sec_edu")
            # Top-level cited_urls mapped to any Tier-2 dxsbb years for that uni or year inferred from URL
            top_urls = [u for u in (item.get("cited_urls") or []) if is_official_url(u)]
            if top_urls:
                for u in top_urls:
                    iy = infer_year_from_text_or_url("", u)
                    if iy:
                        add_candidate(uni, iy, [u], "dxsbb_top_url_yr")
                # Also attach top_urls as fallback to any section year that lacked section-specific URL
                for sec in (item.get("sections") or []):
                    yr = sec.get("cohort_year")
                    if yr and not sec.get("cited_urls"):
                        # Only attach if year appears in URL or only 1-2 top URLs exist
                        matched = [u for u in top_urls if str(yr) in u or f"{int(yr)-1}-{yr}" in u]
                        if matched:
                            add_candidate(uni, int(yr), matched, "dxsbb_top_matched")

    # 2. campaign_a_dxsbb_raw.json
    if DXSBB_CAMPAIGN_A.exists():
        ca = json.loads(DXSBB_CAMPAIGN_A.read_text(encoding="utf-8"))
        for item in (ca if isinstance(ca, list) else []):
            uni = item.get("uni") or item.get("uni_name_cn") or ""
            for sec in (item.get("sections") or []):
                yr = sec.get("cohort_year")
                s_urls = sec.get("cited_urls") or []
                if uni and yr and s_urls:
                    add_candidate(uni, int(yr), s_urls, "dxsbb_camp_a")

    # 3. dxsbb_voc_live_urls.json (301 vocational colleges)
    if DXSBB_VOC_URLS.exists():
        voc = json.loads(DXSBB_VOC_URLS.read_text(encoding="utf-8"))
        for uni, ulist in voc.items():
            if not isinstance(ulist, list):
                continue
            for u in ulist:
                if not is_official_url(u):
                    continue
                iy = infer_year_from_text_or_url("", u)
                if iy:
                    add_candidate(uni, iy, [u], "dxsbb_voc_url")

    # Sort: prioritize 2024/2025/2023/2022/2021/2020/2019/2018
    jobs = sorted(jobs_by_key.values(), key=lambda j: (-j["cohort_year"], j["uni_name_cn"]))
    return jobs


def stage_fetch() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    VOC_HTML_DIR.mkdir(parents=True, exist_ok=True)

    done_keys: set[tuple[str, int]] = set()
    parent_dirs: dict[str, list[str]] = {}
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))
                if o.get("parent_dir"):
                    parent_dirs.setdefault(o["uni_name_cn"], [])
                    if o["parent_dir"] not in parent_dirs[o["uni_name_cn"]]:
                        parent_dirs[o["uni_name_cn"]].append(o["parent_dir"])

    all_jobs = build_jobs()
    todo = [j for j in all_jobs if (j["uni_name_cn"], int(j["cohort_year"])) not in done_keys]
    print(f"[J-1 FETCH] Total target (uni,yr) jobs={len(all_jobs)} | already_done={len(done_keys)} | todo={len(todo)}", flush=True)
    if not todo:
        PARENT_DIRS_JSON.write_text(json.dumps(parent_dirs, ensure_ascii=False, indent=2), encoding="utf-8")
        return 0

    t0 = time.time()
    stats = Counter()
    done = 0
    with FETCHED_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            futs = {ex.submit(fetch_one_job, j): j for j in todo}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    j = futs[fut]
                    rec = {
                        "group": j["group"],
                        "uni_name_cn": j["uni_name_cn"],
                        "uni_tier": j["uni_tier"],
                        "province": j["province"],
                        "cohort_year": j["cohort_year"],
                        "status": f"exc:{type(e).__name__}",
                        "metrics": {},
                    }
                stats[rec["status"]] += 1
                if rec.get("parent_dir"):
                    u = rec["uni_name_cn"]
                    parent_dirs.setdefault(u, [])
                    if rec["parent_dir"] not in parent_dirs[u]:
                        parent_dirs[u].append(rec["parent_dir"])
                fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 80 == 0 or done == len(todo):
                    print(
                        f"  [J-1 {done}/{len(todo)}] dt={time.time()-t0:.1f}s | "
                        f"pdf_ok={stats['pdf_ok']} html_ok={stats['html_ok']} "
                        f"scanned={stats['pdf_scanned']} no_dest={stats['pdf_no_dest']} "
                        f"pdirs={len(parent_dirs)}",
                        flush=True,
                    )

    PARENT_DIRS_JSON.write_text(json.dumps(parent_dirs, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[J-1 FETCH DONE in {time.time()-t0:.1f}s] {dict(stats.most_common(12))} | parent_dirs_unis={len(parent_dirs)}", flush=True)
    return 0


def _mineru_headers() -> dict[str, str]:
    tok = os.environ.get("MINERU_API_KEY", "").strip()
    if not tok:
        raise RuntimeError("MINERU_API_KEY not set")
    return {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}


def stage_mineru_submit() -> int:
    if not FETCHED_JSONL.exists():
        print("[J-1 MINERU] No j1_fetched.jsonl found", flush=True)
        return 0
    recs = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]
    batches: list[dict[str, Any]] = json.loads(MINERU_BATCHES_JSON.read_text(encoding="utf-8")) if MINERU_BATCHES_JSON.exists() else []
    already_did = {it["data_id"] for b in batches for it in b.get("items", [])}

    cands = []
    for r in recs:
        if r.get("status") not in ("pdf_scanned", "pdf_no_dest"):
            continue
        lp = ROOT / r.get("local_archive", "")
        if not lp.exists() or lp.stat().st_size < 5000 or lp.stat().st_size > 180 * 1024 * 1024:
            continue
        if lp.read_bytes()[:4] != b"%PDF":
            continue
        did = f"j1_{r['sha256'][:12]}_{r['cohort_year']}"
        if did in already_did:
            continue
        cands.append((did, r, lp))

    print(f"[J-1 MINERU SUBMIT] Candidates={len(cands)}", flush=True)
    if not cands:
        return 0

    hdrs = _mineru_headers()
    for i in range(0, len(cands), 40):
        chunk = cands[i : i + 40]
        if i > 0:
            time.sleep(65)
        files_payload = [{"name": lp.name, "data_id": did} for did, _, lp in chunk]
        resp = requests.post(
            f"{MINERU_BASE}/file-urls/batch",
            headers=hdrs,
            json={"enable_formula": True, "enable_table": True, "model_version": "vlm", "files": files_payload},
            timeout=30,
        ).json()
        if resp.get("code") != 0:
            print(f"  [J-1 MINERU ERROR] {resp}", flush=True)
            break
        batch_id = resp["data"]["batch_id"]
        file_urls = resp["data"]["file_urls"]
        items = []
        ok_up = 0
        for (did, r, lp), put_u in zip(chunk, file_urls):
            try:
                with lp.open("rb") as fobj:
                    pr = requests.put(put_u, data=fobj, timeout=180)
                if pr.status_code in (200, 201):
                    ok_up += 1
                    items.append({
                        "data_id": did,
                        "group": r["group"],
                        "uni_name_cn": r["uni_name_cn"],
                        "uni_tier": r["uni_tier"],
                        "province": r["province"],
                        "cohort_year": r["cohort_year"],
                        "source_url": r["source_url"],
                        "sha256": r["sha256"],
                        "local_archive": r["local_archive"],
                        "raw_bytes": r["raw_bytes"],
                    })
            except Exception as e:
                print(f"    PUT fail {lp.name}: {e}", flush=True)
        batches.append({"batch_id": batch_id, "submitted_at": time.time(), "closed": False, "items": items})
        MINERU_BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"  [J-1 MINERU] batch={batch_id} uploaded={ok_up}/{len(chunk)}", flush=True)
    return 0


def stage_mineru_harvest(wait_seconds: int = 300) -> int:
    if not MINERU_BATCHES_JSON.exists():
        print("[J-1 MINERU HARVEST] No batches JSON", flush=True)
        return 0
    batches = json.loads(MINERU_BATCHES_JSON.read_text(encoding="utf-8"))
    hdrs = _mineru_headers()
    done_dids = set()
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_dids.add(json.loads(ln)["data_id"])

    deadline = time.time() + wait_seconds
    while True:
        any_open = False
        for b in batches:
            if b.get("closed"):
                continue
            bid = b["batch_id"]
            item_map = {it["data_id"]: it for it in b["items"]}
            try:
                resp = requests.get(f"{MINERU_BASE}/extract-results/batch/{bid}", headers=hdrs, timeout=30).json()
            except Exception as e:
                print(f"  [J-1 HARVEST] poll err {bid}: {e}", flush=True)
                any_open = True
                continue
            res_list = resp.get("data", {}).get("extract_result", [])
            st_cnt = Counter(x.get("state") for x in res_list)
            new_ready = 0
            with MINERU_RESULTS_JSONL.open("a", encoding="utf-8") as fh:
                for x in res_list:
                    did = x.get("data_id")
                    if not did or did in done_dids or did not in item_map:
                        continue
                    if x.get("state") == "done" and x.get("full_zip_url"):
                        it = item_map[did]
                        try:
                            zr = requests.get(x["full_zip_url"], timeout=90)
                            md = ""
                            with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                                for nm in zf.namelist():
                                    if nm.endswith(".md"):
                                        md = zf.read(nm).decode("utf-8", errors="ignore")
                                        break
                            is_ug = it["group"] == "UG"
                            m, snip = parse_text_upgraded(md, int(it["cohort_year"]), is_ug)
                            out_rec = {
                                **it,
                                "mineru_state": "done",
                                "md_len": len(md),
                                "metrics": m,
                                "audit_snippet": snip,
                                "status": "mineru_ok" if m.get("dest_rate") is not None else "mineru_no_dest",
                            }
                            fh.write(json.dumps(out_rec, ensure_ascii=False) + "\n")
                            fh.flush()
                            done_dids.add(did)
                            new_ready += 1
                        except Exception as e:
                            print(f"    zip err {did}: {e}", flush=True)
                    elif x.get("state") == "failed":
                        it = item_map[did]
                        fh.write(json.dumps({**it, "mineru_state": "failed", "status": "mineru_failed", "metrics": {}}, ensure_ascii=False) + "\n")
                        fh.flush()
                        done_dids.add(did)
            pending = st_cnt.get("pending", 0) + st_cnt.get("running", 0) + st_cnt.get("waiting-file", 0) + st_cnt.get("converting", 0)
            print(f"  [J-1 HARVEST] batch {bid}: {dict(st_cnt)} | new_ready={new_ready}", flush=True)
            if pending == 0:
                b["closed"] = True
            else:
                any_open = True
        MINERU_BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        if not any_open or time.time() >= deadline:
            break
        time.sleep(25)
    return 0


def stage_merge() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    candidates: list[tuple[dict[str, Any], str]] = []
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") == "pdf_ok":
                mth = "undergrad_campaign_j1_pdf" if o["group"] == "UG" else "vocational_campaign_j1_pdf"
                candidates.append((o, mth))
            elif o.get("status") == "html_ok":
                mth = "undergrad_campaign_j1_html" if o["group"] == "UG" else "vocational_campaign_j1_html"
                candidates.append((o, mth))
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") == "mineru_ok":
                mth = "undergrad_campaign_j1_mineru_vlm" if o["group"] == "UG" else "vocational_campaign_j1_mineru_vlm"
                candidates.append((o, mth))

    # Prioritize PDF/MinerU over HTML if both exist for same (uni, yr)
    prio = {"pdf": 0, "mineru": 1, "html": 2}
    candidates.sort(key=lambda x: prio.get("pdf" if "pdf" in x[1] else ("mineru" if "mineru" in x[1] else "html"), 9))

    added = 0
    upgraded_t2 = 0
    enriched_t1 = 0
    seen = set()
    for o, mth in candidates:
        uni = o["uni_name_cn"].strip()
        yr = int(o["cohort_year"])
        if (uni, yr) in seen:
            continue
        m = o.get("metrics") or {}
        dr = m.get("dest_rate")
        if dr is None:
            continue
        fv = float(dr) / 100.0 if float(dr) > 1.0 else float(dr)
        if not (0.55 <= fv < 0.998):
            continue
        seen.add((uni, yr))

        # Normalize all rate metrics
        clean_m: dict[str, Any] = {}
        for k, v in m.items():
            if v is None:
                continue
            if k in RATE_COLS:
                rv = float(v)
                if rv > 1.0:
                    rv /= 100.0
                if 0.0 <= rv <= 1.0:
                    clean_m[k] = round(rv, 4)
            else:
                clean_m[k] = v
        clean_m["dest_rate"] = round(fv, 4)

        existing = by_key.get((uni, yr))
        if existing is not None:
            if is_t1(existing.get("extraction_method", "")) and existing.get("dest_rate") is not None:
                # Already Tier-1 with dest_rate; only backfill missing sha256/local_archive if absent
                if not existing.get("sha256") and o.get("sha256"):
                    existing["sha256"] = o["sha256"]
                    existing["local_archive"] = o.get("local_archive", "")
                    enriched_t1 += 1
                continue
            was_t2 = not is_t1(existing.get("extraction_method", ""))
            # Upgrade Tier-2 or enrich Tier-1-without-dest
            for k, v in clean_m.items():
                if k == "dest_rate" or existing.get(k) is None or was_t2:
                    existing[k] = v
            existing["source_url"] = o.get("source_url") or o.get("pdf_url") or o.get("page_url") or existing.get("source_url", "")
            existing["sha256"] = o.get("sha256", "")
            existing["local_archive"] = o.get("local_archive", "")
            existing["raw_format"] = o.get("raw_format") or ("html" if "html" in mth else "pdf")
            existing["raw_bytes"] = o.get("raw_bytes") or existing.get("raw_bytes")
            existing["extraction_method"] = mth
            existing["audit_note"] = f"campaign_j1_primary_upgrade | {o.get('via','')}"
            if was_t2:
                upgraded_t2 += 1
            else:
                enriched_t1 += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o.get("source_url") or o.get("pdf_url") or o.get("page_url") or "",
                "sha256": o.get("sha256", ""),
                "local_archive": o.get("local_archive", ""),
                "raw_format": o.get("raw_format") or ("html" if "html" in mth else "pdf"),
                "raw_bytes": o.get("raw_bytes"),
                "extraction_method": mth,
                "audit_note": f"campaign_j1_primary_new | {o.get('via','')}",
                **clean_m,
            }
            by_key[(uni, yr)] = row
            added += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    # Sync Vocational 2024-2025 export table
    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")

    print(
        f"[J-1 MERGE DONE] added_new={added} | upgraded_T2_to_T1={upgraded_t2} | enriched_T1={enriched_t1} | "
        f"Master rows={len(df)} | unis={df['uni_name_cn'].nunique()} | VOC_2425={len(voc_df)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["fetch", "mineru_submit", "mineru_harvest", "merge"])
    ap.add_argument("--wait-seconds", type=int, default=300)
    args = ap.parse_args()
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "mineru_submit":
        return stage_mineru_submit()
    if args.stage == "mineru_harvest":
        return stage_mineru_harvest(args.wait_seconds)
    return stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
