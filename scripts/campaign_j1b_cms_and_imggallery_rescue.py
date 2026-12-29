#!/usr/bin/env python3
"""
Campaign J-1B: Deep CMS Rescue for Live HTTP-200 .edu.cn Pages Missed by Standard PDF Extractors.
Targets every `status == 'init'` (and `html_no_dest`) live .edu.cn URL from Campaign J-1, applying 4
newly discovered official Chinese university CMS patterns:
  1. Broad JS/HTML relative `.pdf` string regex (`urljoin(fu, match)`) — catches `../../docs/2024-12/xxx.pdf`!
  2. Official `.docx` attachment download + XML text extraction + SHA-256 archival!
  3. 1-hop column/index page link traversal (when `dxsbb` linked to `/col/colXXXX/index.html` instead of the article)!
  4. VSB Image-Gallery Report Stitcher (when CMS converted the PDF to page-by-page `/__local/*.jpg` or `/upload/*.jpg`
     images — downloads all report page images, stitches into a lossless multi-page PDF with SHA-256, and queues for MinerU VLM)!

Stages:
  --stage rescue          Run all 4 patterns on live J-1 `st=init` URLs
  --stage mineru_submit   Submit all J-1 + J-1B scanned/image-gallery/no-dest PDFs to MinerU v4 VLM
  --stage mineru_harvest  Harvest MinerU v4 results
  --stage merge           Merge all J-1B verified Tier-1 results into Master Panel & VOC 2024-2025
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
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup
from PIL import Image

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf, extract_8pattern_pdfs
from campaign_h2_historical_url_rescue import fast_get_html, parse_pdf_upgraded, parse_text_upgraded
from campaign_h3_dns_subdomain_blitz import detect_report_year
from campaign_i2_scorecard_2col_rescue import parse_scorecard_2col
from campaign_j1_dxsbb_edu_primary_upgrade import infer_year_from_text_or_url, safe_name, save_html_snapshot
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

J1_FETCHED = ROOT / "data" / "campaign_j" / "j1" / "j1_fetched.jsonl"
OUT_DIR = ROOT / "data" / "campaign_j" / "j1b"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"
RESCUED_JSONL = OUT_DIR / "j1b_rescued.jsonl"
MINERU_BATCHES_JSON = OUT_DIR / "j1b_mineru_batches.json"
MINERU_RESULTS_JSONL = OUT_DIR / "j1b_mineru_results.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
MINERU_BASE = "https://mineru.net/api/v4"

BROAD_PDF_RE = re.compile(r"""["'(=,\s]([^\s"'<>()]+?\.pdf(?:\?[^\s"'<>()]*)?)["')\s<>]""", re.I)
BROAD_DOCX_RE = re.compile(r"""["'(=,\s]([^\s"'<>()]+?\.docx(?:\?[^\s"'<>()]*)?)["')\s<>]""", re.I)


def extract_broad_pdfs(html_text: str, base_url: str) -> list[str]:
    found = []
    for item in extract_8pattern_pdfs(html_text, base_url):
        u = item[0] if isinstance(item, (tuple, list)) else str(item)
        u = html_lib.unescape(u.strip())
        if u and u not in found:
            found.append(u)
    for m in BROAD_PDF_RE.finditer(html_text):
        raw = html_lib.unescape(m.group(1).strip()).replace("\\/", "/")
        if any(b in raw.lower() for b in ("pdf.worker", "viewer.pdf", "sample.pdf", "demo.pdf")):
            continue
        full = urljoin(base_url, raw)
        if full.startswith(("http://", "https://")) and full not in found:
            found.append(full)
    return found


def extract_broad_docx(html_text: str, base_url: str) -> list[str]:
    found = []
    for m in BROAD_DOCX_RE.finditer(html_text):
        raw = html_lib.unescape(m.group(1).strip()).replace("\\/", "/")
        full = urljoin(base_url, raw)
        if full.startswith(("http://", "https://")) and full not in found:
            found.append(full)
    return found


def extract_docx_text(raw_bytes: bytes) -> str:
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            xml = zf.read("word/document.xml").decode("utf-8", errors="ignore")
        xml = re.sub(r"</w:p>", "\n", xml)
        xml = re.sub(r"</w:tr>", "\n", xml)
        xml = re.sub(r"</w:tc>", " ", xml)
        return re.sub(r"<[^>]+>", "", xml)
    except Exception:
        return ""


def extract_gallery_images(soup: BeautifulSoup, base_url: str) -> list[str]:
    imgs = []
    seen = set()
    for im in soup.find_all("img"):
        src = html_lib.unescape((im.get("src") or im.get("orisrc") or im.get("data-src") or "").strip())
        if not src or src.startswith("data:"):
            continue
        low = src.lower()
        if not any(low.split("?")[0].endswith(ext) for ext in (".jpg", ".jpeg", ".png")):
            continue
        if any(b in low for b in ("logo", "banner", "icon", "qrcode", "ewm", "weixin", "weibo", "footer", "header", "bg", "btn", "nav")):
            continue
        if any(k in low for k in ("__local", "upload", "ueditor", "cms", "attach", "file", "images/20", "pub/")):
            full = urljoin(base_url, src)
            if full not in seen:
                seen.add(full)
                imgs.append(full)
    return imgs


def stitch_gallery_to_pdf(sess: requests.Session, img_urls: list[str], referer: str, out_dir: pathlib.Path, uni: str, yr: int) -> tuple[pathlib.Path | None, str, int]:
    pil_imgs: list[Image.Image] = []
    for u in img_urls[:75]:
        try:
            r = sess.get(u, headers={"Referer": referer}, timeout=(6, 15), verify=False)
            if r.status_code != 200 or len(r.content) < 8000:
                continue
            im = Image.open(io.BytesIO(r.content))
            w, h = im.size
            if w < 350 or h < 350:
                continue
            pil_imgs.append(im.convert("RGB"))
        except Exception:
            continue
    if len(pil_imgs) < 4:
        return None, "", 0
    buf = io.BytesIO()
    pil_imgs[0].save(buf, format="PDF", save_all=True, append_images=pil_imgs[1:], resolution=150.0)
    pdf_bytes = buf.getvalue()
    sha = hashlib.sha256(pdf_bytes).hexdigest()
    out_dir.mkdir(parents=True, exist_ok=True)
    out_p = out_dir / f"{safe_name(uni)}_{yr}_{sha[:10]}_imggallery.pdf"
    out_p.write_bytes(pdf_bytes)
    return out_p, sha, len(pdf_bytes)


def rescue_one_j1b(job: dict[str, Any]) -> dict[str, Any]:
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    grp = job["group"]
    is_ug = grp == "UG"
    pdf_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    html_dir = UG_HTML_DIR if is_ug else VOC_HTML_DIR
    urls = job["tried_urls"]

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    rec: dict[str, Any] = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "cohort_year": yr,
        "source_url": urls[0] if urls else "",
        "status": "no_match",
        "sha256": "",
        "local_archive": "",
        "raw_format": "",
        "raw_bytes": 0,
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
        "via": "",
    }

    for cand_u in urls[:3]:
        code, fu, h = fast_get_html(sess, cand_u)
        if code != 200 or not h or h == "__RAW_PDF__":
            continue
        soup = BeautifulSoup(h, "html.parser")
        title = (soup.title.get_text(" ", strip=True) if soup.title else "") + " " + soup.get_text(" ", strip=True)[:300]

        # Pattern 1: Broad JS/HTML PDF extraction (catches ../../docs/2024-12/xxx.pdf)
        pdfs = extract_broad_pdfs(h, fu)
        for pu in pdfs[:2]:
            st, out_p, sha = _stream_download_pdf(sess, pu, fu, pdf_dir, uni, yr, timeout_s=65)
            if st == "ok" and out_p is not None and out_p.exists():
                m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
                if m.get("dest_rate") is None and tlen >= 300 and not is_ug:
                    try:
                        sc = parse_scorecard_2col(out_p, yr)
                        if sc and sc.get("dest_rate") is not None:
                            m["dest_rate"] = sc["dest_rate"]
                            snip = sc.get("snip", snip)
                    except Exception:
                        pass
                rec.update({
                    "source_url": pu,
                    "sha256": sha,
                    "local_archive": str(out_p.relative_to(ROOT)),
                    "raw_format": "pdf",
                    "raw_bytes": out_p.stat().st_size,
                    "text_len": tlen,
                    "metrics": m,
                    "audit_snippet": snip,
                    "via": "j1b_broad_js_pdf",
                    "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
                })
                return rec

        # Pattern 2: Official .docx attachment
        docxs = extract_broad_docx(h, fu)
        for du in docxs[:1]:
            try:
                dr = sess.get(du, headers={"Referer": fu}, timeout=(8, 40), verify=False)
                if dr.status_code == 200 and dr.content[:2] == b"PK":
                    dtxt = extract_docx_text(dr.content)
                    if len(dtxt) >= 500:
                        m, snip = parse_text_upgraded(dtxt, yr, is_ug)
                        if m.get("dest_rate") is not None:
                            sha = hashlib.sha256(dr.content).hexdigest()
                            out_p = pdf_dir / f"{safe_name(uni)}_{yr}_{sha[:10]}.docx"
                            out_p.write_bytes(dr.content)
                            rec.update({
                                "source_url": du,
                                "sha256": sha,
                                "local_archive": str(out_p.relative_to(ROOT)),
                                "raw_format": "docx",
                                "raw_bytes": len(dr.content),
                                "text_len": len(dtxt),
                                "metrics": m,
                                "audit_snippet": snip,
                                "via": "j1b_docx",
                                "status": "docx_ok",
                            })
                            return rec
            except Exception:
                pass

        # Pattern 3: 1-hop link from column/index page to target year's article
        target_links = []
        for a in soup.find_all("a", href=True):
            href = html_lib.unescape((a.get("href") or "").strip())
            if not href or href.startswith(("javascript:", "#", "mailto:")):
                continue
            atxt = (a.get_text(" ", strip=True) or a.get("title") or "").strip()
            ayr = detect_report_year(atxt, href, is_ug)
            if ayr == yr:
                target_links.append(urljoin(fu, href))
        for tu in target_links[:2]:
            if tu == fu:
                continue
            if ".pdf" in tu.lower():
                st, out_p, sha = _stream_download_pdf(sess, tu, fu, pdf_dir, uni, yr, timeout_s=65)
                if st == "ok" and out_p is not None and out_p.exists():
                    m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
                    rec.update({
                        "source_url": tu,
                        "sha256": sha,
                        "local_archive": str(out_p.relative_to(ROOT)),
                        "raw_format": "pdf",
                        "raw_bytes": out_p.stat().st_size,
                        "text_len": tlen,
                        "metrics": m,
                        "audit_snippet": snip,
                        "via": "j1b_1hop_pdf",
                        "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
                    })
                    return rec
            else:
                c2, fu2, h2 = fast_get_html(sess, tu)
                if c2 == 200 and h2 and h2 != "__RAW_PDF__":
                    for pu2 in extract_broad_pdfs(h2, fu2)[:1]:
                        st, out_p, sha = _stream_download_pdf(sess, pu2, fu2, pdf_dir, uni, yr, timeout_s=65)
                        if st == "ok" and out_p is not None and out_p.exists():
                            m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
                            rec.update({
                                "source_url": pu2,
                                "sha256": sha,
                                "local_archive": str(out_p.relative_to(ROOT)),
                                "raw_format": "pdf",
                                "raw_bytes": out_p.stat().st_size,
                                "text_len": tlen,
                                "metrics": m,
                                "audit_snippet": snip,
                                "via": "j1b_1hop_article_pdf",
                                "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
                            })
                            return rec

        # Pattern 4: VSB Image-Gallery Report (>=5 content page images inside report HTML!)
        if any(k in title for k in ("质量报告", "质量年报", "就业质量", "质量年度报告", "教学质量")):
            g_imgs = extract_gallery_images(soup, fu)
            if len(g_imgs) >= 5:
                out_p, sha, nbytes = stitch_gallery_to_pdf(sess, g_imgs, fu, pdf_dir, uni, yr)
                if out_p is not None:
                    rec.update({
                        "source_url": fu,
                        "sha256": sha,
                        "local_archive": str(out_p.relative_to(ROOT)),
                        "raw_format": "pdf",
                        "raw_bytes": nbytes,
                        "text_len": 0,
                        "metrics": {},
                        "via": f"j1b_imggallery_{len(g_imgs)}imgs",
                        "status": "pdf_imggallery",
                    })
                    return rec

    return rec


def stage_rescue() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    VOC_HTML_DIR.mkdir(parents=True, exist_ok=True)

    done_keys = set()
    if RESCUED_JSONL.exists():
        for ln in RESCUED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))

    jobs = []
    for ln in J1_FETCHED.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") != "init":
            continue
        key = (o["uni_name_cn"], int(o["cohort_year"]))
        if key in done_keys:
            continue
        if o.get("tried_urls"):
            jobs.append(o)

    print(f"[J-1B RESCUE] Live st=init jobs={len(jobs)}", flush=True)
    if not jobs:
        return 0
    t0 = time.time()
    stats = Counter()
    done = 0
    with RESCUED_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
            futs = {ex.submit(rescue_one_j1b, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    j = futs[fut]
                    rec = {"group": j["group"], "uni_name_cn": j["uni_name_cn"], "cohort_year": j["cohort_year"], "status": f"exc:{type(e).__name__}", "metrics": {}}
                stats[rec["status"]] += 1
                fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 50 == 0 or done == len(jobs):
                    print(
                        f"  [J-1B {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | "
                        f"pdf_ok={stats['pdf_ok']} docx_ok={stats['docx_ok']} "
                        f"imggallery={stats['pdf_imggallery']} scanned={stats['pdf_scanned']} no_dest={stats['pdf_no_dest']}",
                        flush=True,
                    )
    print(f"[J-1B RESCUE DONE in {time.time()-t0:.1f}s] {dict(stats.most_common(12))}", flush=True)
    return 0


def _mineru_headers() -> dict[str, str]:
    tok = os.environ.get("MINERU_API_KEY", "").strip()
    if not tok:
        raise RuntimeError("MINERU_API_KEY not set")
    return {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}


def stage_mineru_submit() -> int:
    """Collect ALL scanned / no_dest / imggallery PDFs from J-1, J-1B, and J-2 and submit to MinerU v4 VLM."""
    batches: list[dict[str, Any]] = json.loads(MINERU_BATCHES_JSON.read_text(encoding="utf-8")) if MINERU_BATCHES_JSON.exists() else []
    already_did = {it["data_id"] for b in batches for it in b.get("items", [])}

    sources = [
        ("j1", J1_FETCHED),
        ("j1b", RESCUED_JSONL),
        ("j2", ROOT / "data" / "campaign_j" / "j2" / "j2_fetched.jsonl"),
    ]
    cands = []
    seen_sha = set()
    for tag, jpath in sources:
        if not jpath.exists():
            continue
        for ln in jpath.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            if r.get("status") not in ("pdf_scanned", "pdf_no_dest", "pdf_imggallery"):
                continue
            lp = ROOT / r.get("local_archive", "")
            if not lp.exists() or lp.stat().st_size < 5000 or lp.stat().st_size > 180 * 1024 * 1024:
                continue
            if lp.read_bytes()[:4] != b"%PDF":
                continue
            sha = r.get("sha256", "")
            if not sha or sha in seen_sha:
                continue
            did = f"{tag}_{sha[:12]}_{r['cohort_year']}"
            if did in already_did:
                continue
            seen_sha.add(sha)
            cands.append((did, tag, r, lp))

    print(f"[J-ALL MINERU SUBMIT] Combined J-1/J-1B/J-2 candidates={len(cands)}", flush=True)
    if not cands:
        return 0

    hdrs = _mineru_headers()
    for i in range(0, len(cands), 40):
        chunk = cands[i : i + 40]
        if i > 0:
            time.sleep(65)
        files_payload = [{"name": lp.name, "data_id": did} for did, _, _, lp in chunk]
        resp = requests.post(
            f"{MINERU_BASE}/file-urls/batch",
            headers=hdrs,
            json={"enable_formula": True, "enable_table": True, "model_version": "vlm", "files": files_payload},
            timeout=30,
        ).json()
        if resp.get("code") != 0:
            print(f"  [MINERU ERROR] {resp}", flush=True)
            break
        batch_id = resp["data"]["batch_id"]
        file_urls = resp["data"]["file_urls"]
        items = []
        ok_up = 0
        for (did, tag, r, lp), put_u in zip(chunk, file_urls):
            try:
                with lp.open("rb") as fobj:
                    pr = requests.put(put_u, data=fobj, timeout=180)
                if pr.status_code in (200, 201):
                    ok_up += 1
                    items.append({
                        "data_id": did,
                        "tag": tag,
                        "group": r["group"],
                        "uni_name_cn": r["uni_name_cn"],
                        "uni_tier": r["uni_tier"],
                        "province": r["province"],
                        "cohort_year": r["cohort_year"],
                        "source_url": r["source_url"],
                        "sha256": r["sha256"],
                        "local_archive": r["local_archive"],
                        "raw_bytes": r["raw_bytes"],
                        "via": r.get("via", tag),
                    })
            except Exception as e:
                print(f"    PUT fail {lp.name}: {e}", flush=True)
        batches.append({"batch_id": batch_id, "submitted_at": time.time(), "closed": False, "items": items})
        MINERU_BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"  [J-ALL MINERU] batch={batch_id} uploaded={ok_up}/{len(chunk)}", flush=True)
    return 0


def stage_mineru_harvest(wait_seconds: int = 420) -> int:
    if not MINERU_BATCHES_JSON.exists():
        print("[J-ALL MINERU HARVEST] No batches JSON", flush=True)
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
                print(f"  [J-ALL HARVEST] poll err {bid}: {e}", flush=True)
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
            print(f"  [J-ALL HARVEST] batch {bid}: {dict(st_cnt)} | new_ready={new_ready}", flush=True)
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

    cands = []
    if RESCUED_JSONL.exists():
        for ln in RESCUED_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") in ("pdf_ok", "docx_ok"):
                mth = f"{'undergrad' if o['group']=='UG' else 'vocational'}_campaign_j1b_{'docx' if o['status']=='docx_ok' else 'pdf'}"
                cands.append((o, mth))
    if MINERU_RESULTS_JSONL.exists():
        for ln in MINERU_RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") == "mineru_ok":
                mth = f"{'undergrad' if o['group']=='UG' else 'vocational'}_campaign_j_mineru_vlm"
                cands.append((o, mth))

    added = 0
    upgraded_t2 = 0
    enriched_t1 = 0
    for o, mth in cands:
        m = o.get("metrics") or {}
        dr = m.get("dest_rate")
        if dr is None:
            continue
        fv = float(dr) / 100.0 if float(dr) > 1.0 else float(dr)
        if not (0.55 <= fv < 0.998):
            continue
        uni = o["uni_name_cn"].strip()
        yr = int(o["cohort_year"])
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
                continue
            was_t2 = not is_t1(existing.get("extraction_method", ""))
            for k, v in clean_m.items():
                if k == "dest_rate" or existing.get(k) is None or was_t2:
                    existing[k] = v
            existing["source_url"] = o.get("source_url") or existing.get("source_url", "")
            existing["sha256"] = o.get("sha256", "")
            existing["local_archive"] = o.get("local_archive", "")
            existing["raw_format"] = o.get("raw_format", "pdf")
            existing["raw_bytes"] = o.get("raw_bytes") or existing.get("raw_bytes")
            existing["extraction_method"] = mth
            existing["audit_note"] = f"campaign_j1b_upgrade | {o.get('via','')}"
            if was_t2:
                upgraded_t2 += 1
            else:
                enriched_t1 += 1
        else:
            by_key[(uni, yr)] = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": o.get("local_archive", ""),
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes"),
                "extraction_method": mth,
                "audit_note": f"campaign_j1b_new | {o.get('via','')}",
                **clean_m,
            }
            added += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[J-1B/MINERU MERGE DONE] added={added} | upgraded_T2={upgraded_t2} | enriched_T1={enriched_t1} | Master={len(df)} | VOC_2425={len(voc_df)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["rescue", "mineru_submit", "mineru_harvest", "merge"])
    ap.add_argument("--wait-seconds", type=int, default=420)
    args = ap.parse_args()
    if args.stage == "rescue":
        return stage_rescue()
    if args.stage == "mineru_submit":
        return stage_mineru_submit()
    if args.stage == "mineru_harvest":
        return stage_mineru_harvest(args.wait_seconds)
    return stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
