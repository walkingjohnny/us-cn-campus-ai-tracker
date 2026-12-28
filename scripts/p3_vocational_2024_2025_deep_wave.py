#!/usr/bin/env python3
"""
p3_vocational_2024_2025_deep_wave.py
====================================
Campaign F — Track P3-B (2024-2025 Vocational Quality Annual Reports Deep Subdomain + 2-Hop Wave):
Targets all ~1,250 eligible vocational colleges still missing Tier-1 2024 or 2025 official PDFs.
Key upgrades over Campaign C-v3:
  1. Probes dedicated vocational quality/disclosure subdomains (`xxgk.`, `jwc.`, `zlbz.`, `zlbg.`, `zljk.`)
     in addition to live `www.` homepages & derived Sudy/Hanweb sibling list URLs.
  2. Performs fast 2-hop nav traversal (`信息公开`, `质量年报`, `质量报告`, `质量保障`, `督导`, `教学质量`, `通知公告`).
  3. Uses our 6-pattern Chinese CMS PDF extractor (`showVsbpdfIframe`, `viewer.html?file=`,
     `virtual_attach_file.vsb`, `download.jsp`, `<iframe/embed>`, `<a href=".pdf">` + `title` attr)
     with strict 1.5 MB / 5s streaming cap (zero hangs).
  4. Downloads & SHA-256 verifies PDFs, parses via `pdftotext` + `harvest_vocational_2024_2025` metrics
     + `remine_structural_fields_all_corpus`, and routes scanned/timed-out PDFs to MinerU v4 Cloud VLM.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import time
import urllib3
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urljoin, urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from harvest_vocational_2024_2025 import infer_voc_year
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from p2_undergrad_2025_and_elite_sprint import _stream_get_html, derive_list_urls, extract_6pattern_pdfs, is_t1
from remine_structural_fields_all_corpus import extract_structural_fields

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
LIVE_SEEDS_JSON = ROOT / "data" / "vocational_2024_2025" / "state" / "live_url_seeds.json"

WORK_DIR = ROOT / "data" / "vocational_2024_2025" / "campaign_f_deep"
PDF_DIR = WORK_DIR / "raw_pdfs"
DISC_JSON = WORK_DIR / "discovered_voc_f.json"
FETCHED_JSONL = WORK_DIR / "fetched_voc_f.jsonl"
MINERU_BATCHES_JSON = WORK_DIR / "mineru_batches_voc_f.json"
MINERU_RESULTS_JSONL = WORK_DIR / "mineru_results_voc_f.jsonl"

MINERU_API_BASE = "https://mineru.net/api/v4"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"

CURATED_VOC_2025_SEEDS: dict[str, list[str]] = {
    "重庆城市管理职业学院": ["https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf"],
    "成都航空职业技术学院": ["https://www.cap.edu.cn/info/1651/178391.htm"],
    "四川建筑职业技术学院": ["https://www.scac.edu.cn/zlbg-year2025.pdf"],
    "昆明冶金高等专科学校": ["https://www.kmyz.edu.cn/nbzlbzzx/kunmingyejingaodengzhuankexuexiao2025nianduzhiyejiaoyuzhiliangbaogao.pdf"],
    "泉州医学高等专科学校": ["https://www.qzmc.edu.cn/attachment/2025-12/30/9573e3bf-55fb-415a-ad13-5a4b3dc2580c.pdf"],
}

NAV_KW = ("信息公开", "质量年报", "质量报告", "质量年度报告", "质量保障", "教学质量", "质量监控", "督导", "通知公告", "校务公开", "公示公告")
REPORT_KW = ("质量年度报告", "质量年报", "质量报告", "教育质量报告", "高等职业教育质量")
BAD_KW = ("部门决算", "部门预算", "信息公开工作年度报告", "信息公开年度报告", "招标", "采购", "招聘", "食堂", "企业年报", "中职")


def _extract_root_edu_domain(url: str) -> str:
    try:
        host = urlparse(url).netloc.lower().split(":")[0]
        m = re.search(r"([a-z0-9-]+\.edu\.cn)$", host)
        if m:
            return m.group(1)
        parts = host.split(".")
        if len(parts) >= 2:
            return ".".join(parts[-2:])
    except Exception:
        pass
    return ""


def _discover_one_voc(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    target_years = set(job["target_years"])
    seed_urls = job["seed_urls"]

    hits: dict[int, dict[str, Any]] = {}
    articles: list[tuple[int, str, str]] = []
    visited: set[str] = set()

    # Check direct curated PDF seeds first
    for su in list(seed_urls):
        if su.lower().endswith(".pdf"):
            yr = infer_voc_year(su, su) or 2025
            if yr in target_years:
                hits[yr] = {"cohort_year": yr, "title": f"{uni}_{yr}质量年报", "page_url": su, "pdf_url": su, "via": "curated_pdf"}

    if not (target_years - set(hits.keys())):
        return {"uni_name_cn": uni, "uni_tier": job["uni_tier"], "province": job["province"], "hits": list(hits.values())}

    # Pass 1: Scan seeds & collect 2-hop nav links
    hop2_urls: list[str] = []
    for su in seed_urls:
        if su in visited or su.lower().endswith(".pdf"):
            continue
        visited.add(su)
        code, fu, html = _stream_get_html(su, timeout=5.5)
        if code != 200 or not html:
            continue

        soup = BeautifulSoup(html, "html.parser")
        # Direct report page check
        pt = soup.title.get_text(" ", strip=True) if soup.title else ""
        if any(k in pt for k in REPORT_KW) and not any(b in pt for b in BAD_KW):
            yr = infer_voc_year(pt, fu)
            if yr in target_years and yr not in hits:
                pdfs = extract_6pattern_pdfs(html, fu)
                if pdfs:
                    hits[yr] = {"cohort_year": yr, "title": pt[:100], "page_url": fu, "pdf_url": pdfs[0][0], "via": "seed_direct_pdf"}

        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.lower().startswith(("javascript:", "mailto:", "#")):
                continue
            txt = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
            if any(b in txt for b in BAD_KW):
                continue
            full = urljoin(fu, href)

            # Match 2024/2025 quality report directly
            if any(k in txt for k in REPORT_KW) or any(k in full.lower() for k in ("zlnb", "zlbg", "zhiliang")):
                yr = infer_voc_year(txt, full)
                if yr in target_years and yr not in hits:
                    if full.lower().endswith(".pdf") or "virtual_attach_file.vsb" in full.lower() or "download.jsp" in full.lower():
                        hits[yr] = {"cohort_year": yr, "title": txt[:100], "page_url": fu, "pdf_url": full, "via": "hop1_direct_pdf"}
                    else:
                        articles.append((yr, txt[:100], full))
                    continue

            # Collect 2-hop nav column URLs (cap at 5 per school to stay blazing fast)
            if len(hop2_urls) < 5 and any(k in txt for k in NAV_KW) and full not in visited and not full.lower().endswith(".pdf"):
                if urlparse(full).netloc.endswith(_extract_root_edu_domain(fu) or urlparse(fu).netloc):
                    hop2_urls.append(full)

    # Pass 2: 2-hop nav pages
    if target_years - set(hits.keys()):
        for h2 in hop2_urls[:4]:
            if h2 in visited:
                continue
            visited.add(h2)
            code, fu, html = _stream_get_html(h2, timeout=5.5)
            if code != 200 or not html:
                continue
            soup = BeautifulSoup(html, "html.parser")
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                if not href or href.lower().startswith(("javascript:", "mailto:", "#")):
                    continue
                txt = (a.get_text(" ", strip=True) + " " + (a.get("title") or "")).strip()
                if any(b in txt for b in BAD_KW):
                    continue
                if not any(k in txt for k in REPORT_KW) and not any(k in href.lower() for k in ("zlnb", "zlbg")):
                    continue
                full = urljoin(fu, href)
                yr = infer_voc_year(txt, full)
                if yr in target_years and yr not in hits:
                    if full.lower().endswith(".pdf") or "virtual_attach_file.vsb" in full.lower() or "download.jsp" in full.lower():
                        hits[yr] = {"cohort_year": yr, "title": txt[:100], "page_url": fu, "pdf_url": full, "via": "hop2_direct_pdf"}
                    else:
                        articles.append((yr, txt[:100], full))

    # Pass 3: Open matched article pages to extract 6-pattern PDFs
    articles.sort(key=lambda x: (-x[0], x[2]))
    for yr, title, art_u in articles[:6]:
        if yr in hits or art_u in visited:
            continue
        visited.add(art_u)
        code, fu, html = _stream_get_html(art_u, timeout=6.5)
        if code != 200 or not html:
            continue
        pdfs = extract_6pattern_pdfs(html, fu)
        if pdfs:
            best = pdfs[0][0]
            for pu, plbl in pdfs:
                if any(k in plbl for k in ("质量", "年报", "报告", "2024", "2025", "vsb_pdf", "pdfjs")):
                    best = pu
                    break
            hits[yr] = {"cohort_year": yr, "title": title, "page_url": fu, "pdf_url": best, "via": "article_6pat_pdf"}

    return {"uni_name_cn": uni, "uni_tier": job["uni_tier"], "province": job["province"], "hits": list(hits.values())}


def stage_discover() -> int:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    live_seeds = json.loads(LIVE_SEEDS_JSON.read_text(encoding="utf-8")) if LIVE_SEEDS_JSON.exists() else {}

    t1_yrs: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            t1_yrs[r["uni_name_cn"]].add(int(r["cohort_year"]))

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or r.get("level") != "专科":
            continue
        missing = sorted({2024, 2025} - t1_yrs[uni])
        if not missing:
            continue

        raw_urls = list(CURATED_VOC_2025_SEEDS.get(uni, []))
        ls = live_seeds.get(uni)
        if isinstance(ls, list):
            raw_urls.extend(ls)
        elif isinstance(ls, dict):
            for k in ("urls", "seed_urls", "official_urls"):
                if isinstance(ls.get(k), list):
                    raw_urls.extend(ls[k])
            if ls.get("url"):
                raw_urls.append(ls["url"])
        if r.get("official_url"):
            raw_urls.append(r["official_url"])

        # Add dedicated quality/xxgk subdomains for `.edu.cn` roots!
        edu_dom = ""
        for u in raw_urls:
            d = _extract_root_edu_domain(u)
            if d.endswith(".edu.cn"):
                edu_dom = d
                break
        if edu_dom:
            for sub in ("xxgk", "jwc", "zlbz", "zlbg"):
                raw_urls.append(f"https://{sub}.{edu_dom}/")

        seed_urls = derive_list_urls(raw_urls)
        # Keep any curated direct PDFs
        for cu in CURATED_VOC_2025_SEEDS.get(uni, []):
            if cu not in seed_urls:
                seed_urls.insert(0, cu)
        if not seed_urls:
            continue

        jobs.append({
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "target_years": missing,
            "seed_urls": seed_urls[:8],
        })

    print(f"[P3-B Voc Deep Discover] Probing {len(jobs)} vocational colleges (subdomains + 2-hop)...", flush=True)
    results = []
    yr_cnt = Counter()
    t0 = time.time()
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
        futs = [ex.submit(_discover_one_voc, j) for j in jobs]
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            res = fut.result()
            if res["hits"]:
                results.append(res)
                for h in res["hits"]:
                    yr_cnt[h["cohort_year"]] += 1
            if done % 150 == 0 or done == len(jobs):
                print(
                    f"  [{done}/{len(jobs)}] elapsed={time.time()-t0:.1f}s | unis_hit={len(results)} | "
                    f"hits={sum(yr_cnt.values())} (2024={yr_cnt[2024]}, 2025={yr_cnt[2025]})",
                    flush=True,
                )

    DISC_JSON.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[P3-B Voc Deep Discover DONE] Saved {DISC_JSON} | {dict(yr_cnt)}")
    return 0


def _fetch_one_voc(item: dict[str, Any]) -> dict[str, Any]:
    uni = item["uni_name_cn"]
    yr = int(item["cohort_year"])
    pu = item.get("pdf_url", "")
    page_u = item.get("page_url", "")
    rec = {
        "uni_name_cn": uni,
        "uni_tier": item["uni_tier"],
        "province": item["province"],
        "cohort_year": yr,
        "title": item.get("title", ""),
        "page_url": page_u,
        "pdf_url": pu,
        "status": "init",
        "sha256": "",
        "local_pdf": "",
        "text_len": 0,
        "metrics": {},
    }
    if not pu:
        rec["status"] = "no_pdf_url"
        return rec
    try:
        t0 = time.time()
        with requests.get(pu, timeout=(6.0, 15.0), verify=False, stream=True, headers={"User-Agent": UA, "Referer": page_u or pu}) as r:
            if r.status_code != 200:
                rec["status"] = f"pdf_http_{r.status_code}"
                return rec
            chunks = []
            got = 0
            for ch in r.iter_content(chunk_size=65536):
                if ch:
                    chunks.append(ch)
                    got += len(ch)
                if got == 0:
                    continue
                if got <= 65536 and not chunks[0].startswith(b"%PDF"):
                    rec["status"] = "pdf_http_200"
                    return rec
                if got > 65_000_000 or (time.time() - t0) > 35.0:
                    rec["status"] = "pdf_err_ReadTimeout"
                    return rec
            content = b"".join(chunks)
        if content[:4] == b"%PDF" and len(content) > 8000:
            sha = hashlib.sha256(content).hexdigest()
            safe_u = re.sub(r"[^\w\u4e00-\u9fff]+", "", uni)
            fn = PDF_DIR / f"{safe_u}_{yr}_{sha[:8]}.pdf"
            fn.write_bytes(content)
            rec["sha256"] = sha
            rec["local_pdf"] = str(fn.relative_to(ROOT))
            try:
                txt = subprocess.check_output(["pdftotext", str(fn), "-"], stderr=subprocess.DEVNULL, timeout=25).decode("utf-8", "ignore")
            except Exception:
                txt = ""
            rec["text_len"] = len(txt)
            if len(txt) >= 500:
                m1 = extract_vocational_metrics_v2(txt, index_year=yr)
                m2 = extract_structural_fields(txt, is_undergrad=False)
                merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
                rec["metrics"] = merged
                rec["status"] = "pdf_ok" if merged.get("dest_rate") is not None else "pdf_no_dest"
            else:
                rec["status"] = "pdf_scanned"
        else:
            rec["status"] = f"pdf_http_{r.status_code}"
    except Exception as e:
        rec["status"] = f"pdf_err_{type(e).__name__}"
    return rec


def stage_fetch() -> int:
    PDF_DIR.mkdir(parents=True, exist_ok=True)
    disc = json.loads(DISC_JSON.read_text(encoding="utf-8"))
    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))
    items = []
    for u in disc:
        for h in u["hits"]:
            k = (u["uni_name_cn"], int(h["cohort_year"]))
            if k not in done_keys:
                items.append({"uni_name_cn": u["uni_name_cn"], "uni_tier": u["uni_tier"], "province": u["province"], **h})

    print(f"[P3-B Voc Fetch] Downloading {len(items)} newly discovered 2024-2025 vocational PDFs...", flush=True)
    st = Counter()
    t0 = time.time()
    with open(FETCHED_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=14) as ex:
            for i, rec in enumerate(ex.map(_fetch_one_voc, items), 1):
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fout.flush()
                st[rec["status"]] += 1
                if i % 40 == 0 or i == len(items):
                    print(f"  [{i}/{len(items)}] elapsed={time.time()-t0:.1f}s | {dict(st)}", flush=True)
    print(f"[P3-B Voc Fetch DONE] {dict(st)}")
    return 0


def stage_mineru_submit() -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        print("ERROR: MINERU_API_KEY not set", file=sys.stderr)
        return 1
    rows = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]
    batches = json.loads(MINERU_BATCHES_JSON.read_text(encoding="utf-8")) if MINERU_BATCHES_JSON.exists() else []
    already = {it["data_id"] for b in batches for it in b.get("items", [])}

    queue = []
    for r in rows:
        pu = (r.get("pdf_url") or "").strip()
        if not pu or not pu.startswith("http"):
            continue
        low = pu.lower()
        if "viewer.html" in low or low.endswith((".htm", ".html", ".shtml", ".jsp", ".asp")):
            continue
        if r["status"] in ("pdf_scanned", "pdf_no_dest") or r["status"].startswith("pdf_err_"):
            did = f"vf_{hashlib.md5((r['uni_name_cn'] + '_' + str(r['cohort_year'])).encode()).hexdigest()[:12]}"
            if did not in already:
                queue.append({
                    "data_id": did, "url": pu, "uni_name_cn": r["uni_name_cn"],
                    "uni_tier": r["uni_tier"], "province": r["province"], "cohort_year": int(r["cohort_year"]),
                })

    print(f"[P3-B Voc MinerU Submit] Queue size={len(queue)}...", flush=True)
    hdrs = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    for idx in range(0, len(queue), 40):
        chunk = queue[idx : idx + 40]
        payload = {"model_version": "vlm", "files": [{"url": it["url"], "data_id": it["data_id"], "is_ocr": True} for it in chunk]}
        for attempt in range(4):
            r = requests.post(f"{MINERU_API_BASE}/extract/task/batch", json=payload, headers=hdrs, timeout=30)
            try:
                js = r.json()
            except Exception:
                js = r.text[:200]
            bid = ((js.get("data") or {}).get("batch_id")) if isinstance(js, dict) else None
            if bid:
                batches.append({"batch_id": bid, "submitted_at": time.time(), "closed": False, "items": chunk})
                MINERU_BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
                print(f"  Submitted batch {bid} ({len(chunk)} items)", flush=True)
                break
            print(f"  WARN submit attempt {attempt+1} failed (HTTP {r.status_code}): {str(js)[:160]} — retrying in 65s", flush=True)
            time.sleep(65)
        if idx + 40 < len(queue):
            time.sleep(65)
    return 0


def stage_mineru_harvest(wait_seconds: int = 30) -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key or not MINERU_BATCHES_JSON.exists():
        return 0
    batches = json.loads(MINERU_BATCHES_JSON.read_text(encoding="utf-8"))
    done_ids = {json.loads(ln)["data_id"] for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()} if MINERU_RESULTS_JSONL.exists() else set()
    open_batches = [b for b in batches if not b.get("closed")]
    if not open_batches:
        print("[P3-B Voc MinerU Harvest] All batches closed.")
        return 0
    if wait_seconds > 0:
        time.sleep(wait_seconds)
    hdrs = {"Authorization": f"Bearer {api_key}"}
    with open(MINERU_RESULTS_JSONL, "a", encoding="utf-8") as fout:
        for b in open_batches:
            bid = b["batch_id"]
            item_map = {it["data_id"]: it for it in b["items"]}
            r = requests.get(f"{MINERU_API_BASE}/extract-results/batch/{bid}", headers=hdrs, timeout=30)
            extract_list = ((r.json()).get("data") or {}).get("extract_result") or []
            st_cnt = Counter(x.get("state") for x in extract_list)
            new_done = [x for x in extract_list if x.get("state") == "done" and x.get("data_id") not in done_ids]
            print(f"  [MinerU Voc-F] batch {bid}: {dict(st_cnt)} | new_ready={len(new_done)}", flush=True)
            for x in new_done:
                did = x["data_id"]
                meta = item_map.get(did, {})
                md_text = ""
                zurl = x.get("full_zip_url", "")
                if zurl:
                    try:
                        zr = requests.get(zurl, timeout=45)
                        if zr.status_code == 200:
                            with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                                for name in zf.namelist():
                                    if name.endswith(".md"):
                                        md_text += zf.read(name).decode("utf-8", "ignore") + "\n"
                    except Exception:
                        pass
                yr = int(meta.get("cohort_year", 2025))
                m1 = extract_vocational_metrics_v2(md_text, index_year=yr) if len(md_text) > 200 else {}
                m2 = extract_structural_fields(md_text, is_undergrad=False) if len(md_text) > 200 else {}
                merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
                fout.write(json.dumps({
                    "data_id": did, "uni_name_cn": meta.get("uni_name_cn", ""),
                    "uni_tier": meta.get("uni_tier", ""), "province": meta.get("province", ""),
                    "cohort_year": yr, "pdf_url": meta.get("url", ""),
                    "text_len": len(md_text), "metrics": merged,
                }, ensure_ascii=False) + "\n")
                fout.flush()
                done_ids.add(did)
            active = sum(st_cnt.get(s, 0) for s in ("pending", "running", "waiting-file", "converting"))
            if extract_list and active == 0:
                b["closed"] = True
                print(f"  [MinerU Voc-F] CLOSED {bid}", flush=True)
    MINERU_BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


def stage_merge() -> int:
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    fetched_rows = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()] if FETCHED_JSONL.exists() else []
    mineru_map = {}
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                mineru_map[(o["uni_name_cn"], int(o["cohort_year"]))] = o

    RATE_COLS = (
        "dest_rate", "further_study_rate", "ba_further_study_rate", "direct_emp_rate",
        "flexible_emp_rate", "soe_emp_rate", "public_sector_rate", "home_prov_emp_rate",
        "it_tech_ind_rate", "major_match_rate", "employer_satisfaction",
        "domestic_grad_rate", "abroad_rate", "grad_rate", "degree_rate",
    )

    added = upgraded = enriched = 0
    voc_add_rows = []
    for r in fetched_rows:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        m = dict(r.get("metrics") or {})
        mode = "pdf_pdftotext"
        mr = mineru_map.get(k)
        if mr and mr.get("metrics"):
            for mk, mv in mr["metrics"].items():
                if mv is not None and m.get(mk) is None:
                    m[mk] = mv
            if mr["metrics"].get("dest_rate") is not None:
                m["dest_rate"] = mr["metrics"]["dest_rate"]
            mode = "mineru_vlm"

        clean_m = {}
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

        if clean_m.get("dest_rate") is None and clean_m.get("total_graduates") is None:
            continue

        cur = by_key.get(k)
        if cur is None:
            by_key[k] = {
                "uni_name_cn": k[0],
                "uni_tier": reg.get(k[0], {}).get("uni_tier", r.get("uni_tier", "")),
                "province": reg.get(k[0], {}).get("province", r.get("province", "")),
                "cohort_year": k[1],
                "source_url": r.get("pdf_url") or r.get("page_url") or "",
                "sha256": r.get("sha256") or None,
                "local_archive": r.get("local_pdf") or None,
                "extraction_method": f"vocational_2024_2025_campaign_f_{mode}",
                **clean_m,
            }
            added += 1
        elif not is_t1(cur.get("extraction_method", "")):
            cur["source_url"] = r.get("pdf_url") or cur.get("source_url")
            if r.get("sha256"):
                cur["sha256"] = r["sha256"]
            if r.get("local_pdf"):
                cur["local_archive"] = r["local_pdf"]
            cur["extraction_method"] = f"vocational_2024_2025_campaign_f_{mode}"
            for mk, mv in clean_m.items():
                if mv is not None:
                    cur[mk] = mv
            upgraded += 1
        else:
            ch = False
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        voc_add_rows.append({
            "uni_name_cn": k[0],
            "uni_tier": reg.get(k[0], {}).get("uni_tier", r.get("uni_tier", "")),
            "province": reg.get(k[0], {}).get("province", r.get("province", "")),
            "cohort_year": k[1],
            "pdf_url": r.get("pdf_url", ""),
            "page_url": r.get("page_url", ""),
            "pdf_sha256": r.get("sha256", ""),
            "source_method": f"campaign_f_{mode}",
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

    # Append to vocational_2024_2025_metrics.{parquet,csv}
    if VOC_PQ.exists() and voc_add_rows:
        vdf = pd.read_parquet(VOC_PQ)
        existing_v = set(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))
        new_vs = []
        for vr in voc_add_rows:
            if (vr["uni_name_cn"], int(vr["cohort_year"])) not in existing_v:
                new_vs.append({c: vr.get(c) for c in vdf.columns})
                existing_v.add((vr["uni_name_cn"], int(vr["cohort_year"])))
        if new_vs:
            vdf = pd.concat([vdf, pd.DataFrame(new_vs)], ignore_index=True)
            vdf = vdf.sort_values(["uni_name_cn", "cohort_year"]).reset_index(drop=True)
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            print(f"[P3-B Voc Exports] +{len(new_vs)} rows -> total={len(vdf)} rows, unique_unis={vdf['uni_name_cn'].nunique()}")

    print(f"[P3-B Voc Merge DONE] +{added} new | {upgraded} Tier2->Tier1 | {enriched} enriched | Panel={len(out_rows)}")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["discover", "fetch", "mineru-submit", "mineru-harvest", "merge"])
    ap.add_argument("--wait-seconds", type=int, default=30)
    args = ap.parse_args()
    if args.stage == "discover":
        return stage_discover()
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "mineru-submit":
        return stage_mineru_submit()
    if args.stage == "mineru-harvest":
        return stage_mineru_harvest(args.wait_seconds)
    if args.stage == "merge":
        return stage_merge()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
