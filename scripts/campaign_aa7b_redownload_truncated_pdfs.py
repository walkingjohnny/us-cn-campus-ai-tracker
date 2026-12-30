#!/usr/bin/env python3
"""
campaign_aa7b_redownload_truncated_pdfs.py
==========================================
Campaign AA7b: Re-downloads ALL 128KB-boundary truncated PDFs (`size % 131072 == 0`
and missing `%%EOF`) from prior campaigns using a generous 120s streaming timeout +
HTTP Range resume fallback, verifies full PDF integrity via `pdfinfo`, parses
direct text immediately, and queues any intact scanned PDFs for MinerU VLM!
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import pathlib
import subprocess
import sys
import time
import urllib3
import requests

urllib3.disable_warnings()

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from rescue_campaign_f_pending_local import is_t1

OUT_DIR = ROOT / "data" / "campaign_aa" / "aa7_redownload"
FETCH_JSONL = ROOT / "data" / "campaign_aa" / "aa1" / "aa7b_redownload_fetched.jsonl"
RETRY_JSON = ROOT / "data" / "campaign_aa" / "aa7_normalized_retry.json"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36"}


def _download_intact(url: str) -> bytes | None:
    """Download complete file with 150s read timeout + up to 3 Range-resume passes."""
    buf = bytearray()
    for attempt in range(4):
        headers = dict(H)
        if buf:
            headers["Range"] = f"bytes={len(buf)}-"
        try:
            with requests.get(url, headers=headers, timeout=(15, 120), verify=False, stream=True) as r:
                if r.status_code == 200 and buf:
                    buf = bytearray()  # server ignored Range, restart
                elif r.status_code not in (200, 206):
                    break
                cl = r.headers.get("Content-Length")
                for ch in r.iter_content(chunk_size=65536):
                    if ch:
                        buf.extend(ch)
                if len(buf) > 4000 and b"%%EOF" in buf[-4096:]:
                    return bytes(buf)
                if cl and r.status_code == 200 and len(buf) >= int(cl):
                    return bytes(buf)
        except Exception:
            if len(buf) > 4000 and b"%%EOF" in buf[-4096:]:
                return bytes(buf)
            time.sleep(2)
    return bytes(buf) if len(buf) > 4000 and buf[:4] == b"%PDF" and b"%%EOF" in buf[-4096:] else None


def _process_one(item: dict) -> dict | None:
    u, y, grp, url = item["uni_name_cn"], int(item["cohort_year"]), item["group"], item["source_url"]
    raw = _download_intact(url)
    if not raw or raw[:4] != b"%PDF":
        print(f"  [AA7b-FAIL] {u} {y} | still incomplete/unreachable | {url[:65]}", flush=True)
        return None
    sha = hashlib.sha256(raw).hexdigest()
    sub = "ug_pdfs" if grp == "UG" else "voc_pdfs"
    d = OUT_DIR / sub
    d.mkdir(parents=True, exist_ok=True)
    fp = d / f"{u}_{y}_{sha[:8]}_intact.pdf"
    fp.write_bytes(raw)
    pi = subprocess.run(["pdfinfo", str(fp)], capture_output=True, text=True)
    if pi.returncode != 0:
        print(f"  [AA7b-BADPDF] {u} {y} | {pi.stderr[:80]}", flush=True)
        fp.unlink(missing_ok=True)
        return None
    txt = subprocess.check_output(["pdftotext", str(fp), "-"], text=True, errors="ignore")
    metrics, snip = parse_text_upgraded(txt, y, grp == "UG")
    m = _norm_metrics(metrics or {})
    st = "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if len(txt.strip()) < 1000 else "pdf_no_dest")
    print(f"  [AA7b-INTACT] {u} ({grp}) {y} | {len(raw)//1024}KB | txt={len(txt)} | {st} | dest={m.get('dest_rate')}", flush=True)
    return {
        "group": grp,
        "uni_name_cn": u,
        "uni_tier": item.get("uni_tier", ""),
        "province": item.get("province", ""),
        "cohort_year": y,
        "status": st,
        "source_url": url,
        "sha256": sha,
        "local_archive": str(fp.relative_to(ROOT)),
        "raw_format": "pdf",
        "raw_bytes": len(raw),
        "metrics": m,
        "audit_snippet": (snip or "")[:200],
    }


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads((ROOT / "config/cn_uni_employment_panel.json").read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads((ROOT / "data/cn_master_university_registry.json").read_text(encoding="utf-8"))}

    tasks: list[dict] = []
    seen: set[tuple[str, int]] = set()
    for jf in sorted((ROOT / "data").rglob("*_fetched.jsonl")):
        if "campaign_aa" in str(jf):
            continue
        for ln in jf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            if o.get("status") not in ("pdf_scanned", "pdf_no_dest"):
                continue
            u, y = o.get("uni_name_cn", ""), int(o.get("cohort_year", 0))
            if not u or (u, y) in t1_dest or (u, y) in seen:
                continue
            la = o.get("local_archive", "")
            src = o.get("source_url", "")
            if not la or not src or not (ROOT / la).exists():
                continue
            p = ROOT / la
            sz = p.stat().st_size
            if sz >= 131072 and sz % 131072 == 0 and b"%%EOF" not in p.read_bytes()[-4096:]:
                seen.add((u, y))
                rinfo = reg_map.get(u, {})
                grp = "UG" if rinfo.get("level") == "本科" else ("VOC" if rinfo.get("level") == "专科" else o.get("group", "UG"))
                tasks.append({
                    "uni_name_cn": u,
                    "cohort_year": y,
                    "group": grp,
                    "uni_tier": rinfo.get("uni_tier", o.get("uni_tier", "")),
                    "province": rinfo.get("province", o.get("province", "")),
                    "source_url": src,
                })

    print(f"[AA7b TRUNCATED PDF RESCUE] Re-downloading {len(tasks)} 128KB-truncated PDFs intact...", flush=True)
    ok_recs, mineru_recs = [], []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for rec in ex.map(_process_one, tasks):
            if not rec:
                continue
            if rec["status"] == "pdf_ok":
                ok_recs.append(rec)
            elif rec["status"] == "pdf_scanned":
                mineru_recs.append(rec)

    if ok_recs:
        with (ROOT / "data/campaign_aa/aa2/aa2_fetched.jsonl").open("a", encoding="utf-8") as fw:
            for r in ok_recs:
                fw.write(json.dumps(r, ensure_ascii=False) + "\n")
    RETRY_JSON.write_text(json.dumps(mineru_recs, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[AA7b DONE] direct_pdf_ok={len(ok_recs)} | intact_scanned_for_mineru={len(mineru_recs)}", flush=True)


if __name__ == "__main__":
    main()
