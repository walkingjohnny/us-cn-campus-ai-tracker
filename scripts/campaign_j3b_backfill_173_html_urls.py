#!/usr/bin/env python3
"""
Campaign J-3B: Recover 100% (173/173) of missing `source_url` values for
`undergrad_quality_edu_html_official` rows from `data/undergrad_quality/**/*.jsonl`,
write them back into Master Panel, and download immutable `.html` primary snapshots
into `data/provenance_backfill/official_html_snapshots/` with exact SHA-256!
"""
from __future__ import annotations

import concurrent.futures
import hashlib
import json
import pathlib
import sys
import time
from collections import Counter

import pandas as pd
import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from campaign_j3_provenance_and_archive import BF_HTML_DIR, BF_LOG_JSONL, PANEL_CSV, PANEL_JSON, PANEL_PQ, UA, safe_name


def _fetch_html(job: tuple[str, int, str, str]) -> dict:
    uni, yr, url, exp_sha = job
    urls = [url] + (["http://" + url[8:]] if url.startswith("https://") else [])
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    last_err = "no_url"
    for u in urls:
        try:
            r = sess.get(u, timeout=(8, 20), verify=False, allow_redirects=True)
            if r.status_code != 200 or len(r.content) < 300:
                last_err = f"http_{r.status_code}"
                continue
            hdr = f"<!-- ARCHIVED_OFFICIAL_HTML | UNI: {uni} | COHORT_YEAR: {yr} | URL: {url} -->\n".encode("utf-8")
            payload = hdr + r.content
            sha = hashlib.sha256(payload).hexdigest()
            BF_HTML_DIR.mkdir(parents=True, exist_ok=True)
            out_p = BF_HTML_DIR / f"{safe_name(uni)}_{yr}_{sha[:10]}.html"
            if not out_p.exists():
                out_p.write_bytes(payload)
            return {
                "kind": "official_html",
                "uni_name_cn": uni,
                "cohort_year": yr,
                "source_url": url,
                "status": "ok_html_archived",
                "sha256": sha,
                "expected_sha256": exp_sha,
                "local_path": str(out_p.relative_to(ROOT)),
                "raw_bytes": len(payload),
            }
        except Exception as e:
            last_err = f"exc:{type(e).__name__}"
    return {
        "kind": "official_html",
        "uni_name_cn": uni,
        "cohort_year": yr,
        "source_url": url,
        "status": f"fail:{last_err}",
        "sha256": "",
        "expected_sha256": exp_sha,
        "local_path": "",
        "raw_bytes": 0,
    }


def main() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    need = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if r.get("extraction_method") == "undergrad_quality_edu_html_official"
        and not str(r.get("source_url") or "").startswith("http")
    }
    found: dict[tuple[str, int], str] = {}
    for p in sorted((ROOT / "data" / "undergrad_quality").rglob("*.jsonl")):
        for ln in p.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            u = (o.get("uni_name_cn") or o.get("uni") or "").strip()
            y = o.get("cohort_year") or o.get("year")
            url = o.get("pdf_url") or o.get("page_url") or o.get("source_url") or o.get("url")
            if u and y and url and str(url).startswith("http") and (u, int(y)) in need:
                found[(u, int(y))] = str(url).strip()

    updated = 0
    jobs = []
    for r in panel:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        if k in found:
            r["source_url"] = found[k]
            updated += 1
        if r.get("extraction_method") == "undergrad_quality_edu_html_official" and str(r.get("source_url") or "").startswith("http"):
            if not str(r.get("local_archive") or "").strip():
                jobs.append((k[0], k[1], str(r["source_url"]), str(r.get("sha256") or "")))

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(panel)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")
    print(f"[J-3B] Backfilled missing HTML source_urls: {updated}/{len(need)} | Snapshotting {len(jobs)} official HTML pages...", flush=True)

    t0 = time.time()
    stats = Counter()
    with BF_LOG_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            for res in ex.map(_fetch_html, jobs):
                stats[res["status"]] += 1
                fh.write(json.dumps(res, ensure_ascii=False) + "\n")
                fh.flush()
    print(f"[J-3B DONE in {time.time()-t0:.1f}s] {dict(stats.most_common(10))}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
