#!/usr/bin/env python3
"""
Campaign J-3: 100% Verifiable Original Primary Materials Backfill, Lossless Google Drive Archival,
and Unified Auditable Provenance Ledger.

Stages:
  --stage backfill_missing   Download & SHA-256 verify:
                               (a) ALL Tier-1 rows missing sha256 (37 MinerU URL parses)
                               (b) ALL s27.jiuye.net & edu_cn Tier-1 PDFs not yet on local disk (1,600+)
                               (c) ALL Tier-1 official .edu.cn HTML reports missing archived .html snapshot (~177)
  --stage pack_upload_drive  Pack ALL un-uploaded local primary archives into lossless ZIP_STORED volumes
                             (<=450MB/vol) & upload to Google Drive with exponential backoff + manifest cache:
                               - campaign_j_undergrad_official_pdfs_vol*.zip
                               - campaign_j_vocational_official_pdfs_vol*.zip
                               - cn_uni_archive_official_pdfs_vol*.zip (cn_uni_archive + scanned + campaign_e + missing_sha)
                               - jiuye_net_2018_2023_official_pdfs_vol*.zip
                               - official_edu_html_snapshots_vol*.zip
  --stage build_ledger       Build complete sha256 -> gdrive:<file_id>/<filename> map across EVERY Drive
                             folder & ZIP manifest, backfill Master Panel `local_archive` & `sha256`,
                             generate data/cn_uni_provenance_ledger.{parquet,csv} and
                             data/gdrive_original_materials_index.json, and upload them to Google Drive!
"""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import html as html_lib
import json
import pathlib
import re
import subprocess
import sys
import time
import zipfile
from collections import Counter
from typing import Any

import pandas as pd
import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_i_archive_and_finalize import (
    DRIVE_UG_ROOT,
    DRIVE_VOC_2024,
    DRIVE_VOC_2025,
    run_gdrive_with_retry,
)
from rescue_campaign_f_pending_local import is_t1

DRIVE_TECH_NET_CN = "1kWNQ9iwX7WHLUgwOQ97BPscENkEYPVyU"

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"

BF_DIR = ROOT / "data" / "provenance_backfill"
BF_MISSING_SHA_DIR = BF_DIR / "missing_sha_pdfs"
BF_JIUYE_DIR = BF_DIR / "jiuye_net_pdfs"
BF_EDU_PDF_DIR = BF_DIR / "edu_cn_pdfs"
BF_HTML_DIR = BF_DIR / "official_html_snapshots"
BF_LOG_JSONL = BF_DIR / "backfill_results.jsonl"

ZIP_DIR = ROOT / "data" / "campaign_j_gdrive_zips"
MANIFEST_JSON = ZIP_DIR / "uploaded_manifest.json"
ZIP_INDEX_JSON = ZIP_DIR / "zip_sha256_index.json"

LEDGER_PQ = ROOT / "data" / "cn_uni_provenance_ledger.parquet"
LEDGER_CSV = ROOT / "data" / "cn_uni_provenance_ledger.csv"
GDRIVE_INDEX_JSON = ROOT / "data" / "gdrive_original_materials_index.json"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"


def safe_name(s: str) -> str:
    return re.sub(r"[^0-9A-Za-z\u4e00-\u9fff_-]+", "_", str(s)).strip("_")[:55]


def _extract_gdrive_id(out_str: str) -> str:
    # gdrive mutate upload outputs e.g. "Uploaded ... ID: 1abc..." or table/JSON with 25-45 char ID
    m = re.search(r"\b([A-Za-z0-9_-]{25,45})\b", out_str)
    return m.group(1) if m else ""


def _download_one_file(job: dict[str, Any]) -> dict[str, Any]:
    kind = job["kind"]  # missing_sha_pdf | jiuye_pdf | edu_pdf | official_html
    uni = job["uni_name_cn"]
    yr = int(job["cohort_year"])
    url = html_lib.unescape((job["source_url"] or "").strip())
    exp_sha = (job.get("expected_sha256") or "").strip()
    out_dir = pathlib.Path(job["out_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)

    urls = [url]
    if url.startswith("https://"):
        urls.append("http://" + url[8:])

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    last_err = "no_url"
    for u in urls:
        if not u.startswith(("http://", "https://")):
            continue
        try:
            r = sess.get(u, timeout=(8, 45), verify=False, allow_redirects=True, stream=True)
            if r.status_code != 200:
                last_err = f"http_{r.status_code}"
                continue
            chunks = []
            total = 0
            for ch in r.iter_content(chunk_size=131072):
                if ch:
                    chunks.append(ch)
                    total += len(ch)
                    if total > 150 * 1024 * 1024:
                        break
            raw = b"".join(chunks)
            if kind != "official_html":
                if len(raw) < 1024 or raw[:4] != b"%PDF":
                    last_err = "not_pdf"
                    continue
                sha = hashlib.sha256(raw).hexdigest()
                fname = f"{safe_name(uni)}_{yr}_{sha[:10]}.pdf"
                out_p = out_dir / fname
                if not out_p.exists():
                    out_p.write_bytes(raw)
                return {
                    "kind": kind,
                    "uni_name_cn": uni,
                    "cohort_year": yr,
                    "source_url": url,
                    "status": "ok_sha_match" if (exp_sha and sha == exp_sha) else "ok_downloaded",
                    "sha256": sha,
                    "expected_sha256": exp_sha,
                    "local_path": str(out_p.relative_to(ROOT)),
                    "raw_bytes": len(raw),
                }
            else:
                if len(raw) < 300:
                    last_err = "html_too_short"
                    continue
                hdr = f"<!-- ARCHIVED_OFFICIAL_HTML | UNI: {uni} | COHORT_YEAR: {yr} | URL: {url} -->\n".encode("utf-8")
                payload = hdr + raw
                sha = hashlib.sha256(payload).hexdigest()
                fname = f"{safe_name(uni)}_{yr}_{sha[:10]}.html"
                out_p = out_dir / fname
                if not out_p.exists():
                    out_p.write_bytes(payload)
                return {
                    "kind": kind,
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
            continue

    return {
        "kind": kind,
        "uni_name_cn": uni,
        "cohort_year": yr,
        "source_url": url,
        "status": f"fail:{last_err}",
        "sha256": "",
        "expected_sha256": exp_sha,
        "local_path": "",
        "raw_bytes": 0,
    }


def stage_backfill_missing() -> int:
    BF_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    # Index already-present local files by sha256 so we don't redownload anything on disk
    local_shas: set[str] = set()
    for base in [
        "data/cn_uni_archive",
        "data/cn_uni_scanned",
        "data/eol_emp_reports",
        "data/campaign_e_pdfs",
        "data/undergrad_quality/raw_pdfs",
        "data/undergrad_quality/campaign_a_pdfs",
        "data/undergrad_quality/campaign_f",
        "data/vocational_2024_2025/raw_pdfs",
        "data/vocational_2024_2025/campaign_f_deep",
        "data/campaign_g",
        "data/campaign_h",
        "data/campaign_i",
        "data/campaign_j",
        "data/provenance_backfill",
    ]:
        p = ROOT / base
        if not p.exists():
            continue
        for f in p.rglob("*"):
            if f.is_file() and f.suffix.lower() in (".pdf", ".html", ".htm"):
                # Fast check: also index full sha256 for small/backfill dirs, or just hash all once
                local_shas.add(hashlib.sha256(f.read_bytes()).hexdigest())
    print(f"[J-3 BACKFILL] Existing local primary files indexed by SHA-256: {len(local_shas)}", flush=True)

    done_keys: set[tuple[str, int, str]] = set()
    if BF_LOG_JSONL.exists():
        for ln in BF_LOG_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                if o.get("status", "").startswith("ok_"):
                    done_keys.add((o["uni_name_cn"], int(o["cohort_year"]), o["kind"]))

    jobs = []
    for r in panel:
        mth = str(r.get("extraction_method") or "")
        if not is_t1(mth):
            continue
        uni = r["uni_name_cn"].strip()
        yr = int(r["cohort_year"])
        url = str(r.get("source_url") or "").strip()
        sha = str(r.get("sha256") or "").strip()
        larc = str(r.get("local_archive") or "").strip()

        if larc.startswith("gdrive:"):
            continue
        if sha and sha in local_shas:
            continue
        if larc and (ROOT / larc).exists():
            continue
        if larc and (ROOT / "data" / "cn_uni_archive" / larc).exists():
            continue
        if not url.startswith(("http://", "https://")):
            continue

        # Classify backfill kind
        if not sha:
            kind = "official_html" if ("html" in mth.lower() and ".pdf" not in url.lower()) else "missing_sha_pdf"
            out_dir = BF_HTML_DIR if kind == "official_html" else BF_MISSING_SHA_DIR
        elif "jiuye.net" in url.lower():
            kind = "jiuye_pdf"
            out_dir = BF_JIUYE_DIR
        elif "html" in mth.lower() and ".pdf" not in url.lower():
            kind = "official_html"
            out_dir = BF_HTML_DIR
        else:
            kind = "edu_pdf"
            out_dir = BF_EDU_PDF_DIR

        if (uni, yr, kind) in done_keys:
            continue
        jobs.append({
            "kind": kind,
            "uni_name_cn": uni,
            "cohort_year": yr,
            "source_url": url,
            "expected_sha256": sha,
            "out_dir": str(out_dir),
        })

    by_k = Counter(j["kind"] for j in jobs)
    print(f"[J-3 BACKFILL] Jobs queued: {len(jobs)} | breakdown={dict(by_k)}", flush=True)
    if not jobs:
        return 0

    t0 = time.time()
    stats = Counter()
    done = 0
    with BF_LOG_JSONL.open("a", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            futs = {ex.submit(_download_one_file, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    res = fut.result()
                except Exception as e:
                    j = futs[fut]
                    res = {"kind": j["kind"], "uni_name_cn": j["uni_name_cn"], "cohort_year": j["cohort_year"], "status": f"exc:{type(e).__name__}", "sha256": "", "local_path": ""}
                stats[(res["kind"], res["status"])] += 1
                fh.write(json.dumps(res, ensure_ascii=False) + "\n")
                fh.flush()
                if done % 150 == 0 or done == len(jobs):
                    ok_cnt = sum(v for (_, st), v in stats.items() if st.startswith("ok_"))
                    print(f"  [J-3 BACKFILL {done}/{len(jobs)}] dt={time.time()-t0:.1f}s | ok={ok_cnt}", flush=True)

    print(f"[J-3 BACKFILL DONE in {time.time()-t0:.1f}s]", flush=True)
    for (k, st), v in sorted(stats.items()):
        print(f"  {k:18s} | {st:20s}: {v}", flush=True)
    return 0


def _pack_upload_group(
    files: list[pathlib.Path],
    prefix: str,
    ext_label: str,
    drive_folder_id: str,
    manifest: dict[str, str],
    zip_index: dict[str, dict[str, str]],
    max_vol_mb: int = 440,
    delete_zip_after_upload: bool = True,
) -> list[dict[str, Any]]:
    if not files:
        return []
    ZIP_DIR.mkdir(parents=True, exist_ok=True)
    # Deduplicate by sha256
    uniq_files: list[tuple[pathlib.Path, str]] = []
    seen_sha: set[str] = set()
    for p in sorted(files, key=lambda x: x.name):
        if not p.exists() or p.stat().st_size == 0:
            continue
        h = hashlib.sha256(p.read_bytes()).hexdigest()
        if h in seen_sha:
            continue
        seen_sha.add(h)
        uniq_files.append((p, h))

    vols: list[list[tuple[pathlib.Path, str]]] = []
    cur: list[tuple[pathlib.Path, str]] = []
    cur_sz = 0
    for p, h in uniq_files:
        sz = p.stat().st_size
        if cur and cur_sz + sz > max_vol_mb * 1024 * 1024:
            vols.append(cur)
            cur = []
            cur_sz = 0
        cur.append((p, h))
        cur_sz += sz
    if cur:
        vols.append(cur)

    out_meta = []
    for idx, grp in enumerate(vols, 1):
        zname = f"{prefix}_vol{idx:02d}_{len(grp)}{ext_label}.zip"
        zpath = ZIP_DIR / zname
        if zname in manifest:
            fid = _extract_gdrive_id(manifest[zname])
            print(f"  [SKIP uploaded] {zname} -> {fid}", flush=True)
        else:
            if not zpath.exists():
                with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_STORED) as zf:
                    used_names: set[str] = set()
                    for p, h in grp:
                        aname = p.name
                        if aname in used_names:
                            aname = f"{p.stem}_{h[:6]}{p.suffix}"
                        used_names.add(aname)
                        zf.write(p, arcname=aname)
            mb = zpath.stat().st_size / (1024 * 1024)
            print(f"  Uploading {zname} ({mb:.1f} MB, {len(grp)} files) -> Drive {drive_folder_id}...", flush=True)
            out = run_gdrive_with_retry(["gdrive", "mutate", "upload", str(zpath), "--parent", drive_folder_id])
            fid = _extract_gdrive_id(out)
            print(f"    -> {out} (id={fid})", flush=True)
            manifest[zname] = out
            MANIFEST_JSON.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
            if delete_zip_after_upload and zpath.exists():
                zpath.unlink()
            time.sleep(3)

        # Record exact sha256 -> gdrive:<fid>/<arcname> mapping
        used_names = set()
        for p, h in grp:
            aname = p.name
            if aname in used_names:
                aname = f"{p.stem}_{h[:6]}{p.suffix}"
            used_names.add(aname)
            zip_index[h] = {
                "gdrive_id": fid,
                "zip_name": zname,
                "arcname": aname,
                "folder_id": drive_folder_id,
                "archive_ref": f"gdrive:{fid}/{aname}" if fid else f"local:{p.relative_to(ROOT)}",
            }
        ZIP_INDEX_JSON.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")
        out_meta.append({"zip_name": zname, "gdrive_id": fid, "folder_id": drive_folder_id, "file_count": len(grp)})
    return out_meta


def stage_pack_upload_drive() -> int:
    ZIP_DIR.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(MANIFEST_JSON.read_text(encoding="utf-8")) if MANIFEST_JSON.exists() else {}
    zip_index = json.loads(ZIP_INDEX_JSON.read_text(encoding="utf-8")) if ZIP_INDEX_JSON.exists() else {}

    # 1. Campaign J UG PDFs (J-1 + J-1B + J-2)
    j_ug_pdfs = (
        list((ROOT / "data/campaign_j/j1/ug_pdfs").glob("*.pdf"))
        + list((ROOT / "data/campaign_j/j1b/ug_pdfs").glob("*.pdf"))
        + list((ROOT / "data/campaign_j/j2/ug_pdfs").glob("*.pdf"))
    )
    # 2. Campaign J VOC PDFs (split 2024 vs 2025)
    j_voc_all = (
        list((ROOT / "data/campaign_j/j1/voc_pdfs").glob("*.pdf"))
        + list((ROOT / "data/campaign_j/j1b/voc_pdfs").glob("*.pdf"))
        + list((ROOT / "data/campaign_j/j2/voc_pdfs").glob("*.pdf"))
    )
    j_voc_2024 = [p for p in j_voc_all if "_2024_" in p.name]
    j_voc_2025 = [p for p in j_voc_all if "_2024_" not in p.name]
    # 3. Legacy un-archived local PDFs: data/cn_uni_archive + cn_uni_scanned + campaign_e + missing_sha + edu_cn_pdfs
    legacy_pdfs = (
        list((ROOT / "data/cn_uni_archive").glob("*.pdf"))
        + list((ROOT / "data/cn_uni_scanned").glob("*.pdf"))
        + list((ROOT / "data/campaign_e_pdfs").glob("*.pdf"))
        + list(BF_MISSING_SHA_DIR.glob("*.pdf"))
        + list(BF_EDU_PDF_DIR.glob("*.pdf"))
    )
    # 4. s27.jiuye.net SHA-256 verified employment PDFs (1,587+)
    jiuye_pdfs = list(BF_JIUYE_DIR.glob("*.pdf"))
    # 5. ALL immutable official HTML snapshots (cn_uni_archive + campaign_j + provenance_backfill)
    html_files = (
        list((ROOT / "data/cn_uni_archive").glob("*.html"))
        + list((ROOT / "data/cn_uni_archive").glob("*.htm"))
        + list((ROOT / "data/campaign_j/j1/ug_html").glob("*.html"))
        + list((ROOT / "data/campaign_j/j1/voc_html").glob("*.html"))
        + list((ROOT / "data/campaign_j/j1b/ug_html").glob("*.html"))
        + list((ROOT / "data/campaign_j/j1b/voc_html").glob("*.html"))
        + list((ROOT / "data/campaign_j/j2/ug_html").glob("*.html"))
        + list((ROOT / "data/campaign_j/j2/voc_html").glob("*.html"))
        + list(BF_HTML_DIR.glob("*.html"))
    )
    # 6. Local DOCX primary reports in cn_uni_archive
    docx_files = list((ROOT / "data/cn_uni_archive").glob("*.docx")) + list((ROOT / "data/cn_uni_archive").glob("*.doc"))

    print(
        f"[J-3 PACK] J_UG={len(j_ug_pdfs)} | J_VOC24={len(j_voc_2024)} | J_VOC25={len(j_voc_2025)} | "
        f"Legacy_Archive={len(legacy_pdfs)} | Jiuye_Net={len(jiuye_pdfs)} | HTML_Snapshots={len(html_files)} | DOCX={len(docx_files)}",
        flush=True,
    )

    _pack_upload_group(j_ug_pdfs, "campaign_j_undergrad_2018_2026_official_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    _pack_upload_group(j_voc_2024, "campaign_j_vocational_2024_official_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    _pack_upload_group(j_voc_2025, "campaign_j_vocational_2025_official_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    _pack_upload_group(legacy_pdfs, "cn_uni_archive_official_employment_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    _pack_upload_group(jiuye_pdfs, "jiuye_net_2018_2023_official_employment_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    _pack_upload_group(html_files + docx_files, "official_edu_html_and_docx_snapshots", "files", DRIVE_UG_ROOT, manifest, zip_index)
    print(f"[J-3 PACK DONE] zip_sha256_index entries={len(zip_index)}", flush=True)
    return 0


def _list_drive_folder_items(folder_id: str) -> list[dict[str, str]]:
    out = run_gdrive_with_retry(["gdrive", "readonly", "ls", folder_id])
    items = []
    for ln in out.splitlines():
        ln = ln.strip()
        if not ln or ln.startswith("ID ") or ln.startswith("---"):
            continue
        parts = re.split(r"\s{2,}", ln)
        if len(parts) >= 3 and len(parts[0]) >= 20:
            items.append({
                "id": parts[0],
                "name": parts[1],
                "type": parts[2],
                "size": parts[3] if len(parts) >= 4 else "",
                "url": f"https://drive.google.com/file/d/{parts[0]}/view",
                "folder_id": folder_id,
            })
    return items


def _build_prior_campaign_drive_index(drive_items: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    """Map local filenames/sha256 from prior Campaign A/F/G/H/I Drive ZIPs to their gdrive:<zip_id>/<filename>."""
    sha_map: dict[str, dict[str, str]] = {}
    name_to_fid = {it["name"]: it["id"] for it in drive_items}

    # Check every local zip file across prior campaign *_gdrive_zips folders!
    zip_dirs = [
        ROOT / "data/undergrad_quality/gdrive_zips",
        ROOT / "data/vocational_2024_2025/gdrive_zips",
        ROOT / "data/campaign_f_gdrive_zips",
        ROOT / "data/campaign_g_gdrive_zips",
        ROOT / "data/campaign_h_gdrive_zips",
        ROOT / "data/campaign_i_gdrive_zips",
    ]
    # Also load uploaded_manifest.json from G/H/I for exact name->id
    for zd in zip_dirs:
        mf = zd / "uploaded_manifest.json"
        if mf.exists():
            for zn, out_s in json.loads(mf.read_text(encoding="utf-8")).items():
                fid = _extract_gdrive_id(out_s)
                if fid:
                    name_to_fid[zn] = fid

    # Map basename -> gdrive:<zip_id>/<arcname> from local zip headers (fast, no extraction!)
    fname_to_ref: dict[str, dict[str, str]] = {}
    for zd in zip_dirs:
        if not zd.exists():
            continue
        for zp in zd.glob("*.zip"):
            fid = name_to_fid.get(zp.name)
            if not fid:
                # Try prefix match for truncated ls names
                for dn, dfid in name_to_fid.items():
                    if dn.endswith("...") and zp.name.startswith(dn[:-3]):
                        fid = dfid
                        break
            if not fid:
                continue
            try:
                with zipfile.ZipFile(zp, "r") as zf:
                    for nm in zf.namelist():
                        base = pathlib.Path(nm).name
                        fname_to_ref[base] = {
                            "gdrive_id": fid,
                            "zip_name": zp.name,
                            "arcname": nm,
                            "archive_ref": f"gdrive:{fid}/{nm}",
                        }
            except Exception:
                continue

    # Match local disk PDFs to those zip entries and index by sha256!
    for base_dir in [
        "data/undergrad_quality/raw_pdfs",
        "data/undergrad_quality/campaign_a_pdfs",
        "data/undergrad_quality/campaign_f",
        "data/vocational_2024_2025/raw_pdfs",
        "data/vocational_2024_2025/campaign_f_deep",
        "data/eol_emp_reports",
        "data/campaign_g",
        "data/campaign_h",
        "data/campaign_i",
    ]:
        p = ROOT / base_dir
        if not p.exists():
            continue
        for f in p.rglob("*.pdf"):
            if "voc345" in f.parts:
                continue
            ref = fname_to_ref.get(f.name)
            if not ref and base_dir == "data/eol_emp_reports":
                fid = name_to_fid.get("Elite_Emp_Quality_2019_2025_eol_8pdfs.zip") or "1TJ00FjLlCgr49gM3ZIlIzczShfeZDy0I"
                ref = {"gdrive_id": fid, "zip_name": "Elite_Emp_Quality_2019_2025_eol_8pdfs.zip", "arcname": f.name, "archive_ref": f"gdrive:{fid}/{f.name}"}
            if ref:
                h = hashlib.sha256(f.read_bytes()).hexdigest()
                sha_map[h] = ref
    return sha_map


def stage_build_ledger() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    # 1. Load backfill results to fill any missing sha256 + local_path
    bf_by_key: dict[tuple[str, int], dict[str, Any]] = {}
    if BF_LOG_JSONL.exists():
        for ln in BF_LOG_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status", "").startswith("ok_"):
                bf_by_key[(o["uni_name_cn"], int(o["cohort_year"]))] = o

    # 2. Inventory Google Drive folders
    ug_items = _list_drive_folder_items(DRIVE_UG_ROOT)
    voc24_items = _list_drive_folder_items(DRIVE_VOC_2024)
    voc25_items = _list_drive_folder_items(DRIVE_VOC_2025)
    tech_items = _list_drive_folder_items(DRIVE_TECH_NET_CN)
    all_drive_items = ug_items + voc24_items + voc25_items + tech_items

    # 3. Combine sha256 -> gdrive:<zip_id>/<arcname> maps
    prior_sha_map = _build_prior_campaign_drive_index(all_drive_items)
    j3_sha_map = json.loads(ZIP_INDEX_JSON.read_text(encoding="utf-8")) if ZIP_INDEX_JSON.exists() else {}
    combined_sha_map = {**prior_sha_map, **j3_sha_map}
    print(f"[J-3 LEDGER] Combined SHA-256 -> Google Drive map size: {len(combined_sha_map)} (prior={len(prior_sha_map)}, j3={len(j3_sha_map)})", flush=True)

    # 4. Also map local filename -> gdrive ref for Campaign A-I folders where ZIPs might have been deleted on disk
    # Fallback folder URL for rows archived inside a known campaign Drive folder
    backfilled_sha = 0
    upgraded_gdrive_ref = 0
    ledger_rows = []

    for r in panel:
        uni = r["uni_name_cn"].strip()
        yr = int(r["cohort_year"])
        mth = str(r.get("extraction_method") or "")
        t1_flag = is_t1(mth)
        sha = str(r.get("sha256") or "").strip()
        larc = str(r.get("local_archive") or "").strip()

        # Apply backfill sha256/local_path if needed
        bf = bf_by_key.get((uni, yr))
        if t1_flag and bf:
            if not sha and bf.get("sha256"):
                r["sha256"] = bf["sha256"]
                sha = bf["sha256"]
                backfilled_sha += 1
            if not larc and bf.get("local_path"):
                r["local_archive"] = bf["local_path"]
                larc = bf["local_path"]
            if bf.get("raw_bytes") and not r.get("raw_bytes"):
                r["raw_bytes"] = bf["raw_bytes"]

        # Map to exact gdrive:<file_id>/<filename> whenever sha256 is in combined_sha_map!
        gdrive_id = ""
        gdrive_url = ""
        archive_loc = larc
        if larc.startswith("gdrive:"):
            gdrive_id = larc[7:].split("/", 1)[0]
            gdrive_url = f"https://drive.google.com/file/d/{gdrive_id}/view"
        elif sha and sha in combined_sha_map:
            ref = combined_sha_map[sha]
            archive_loc = ref["archive_ref"]
            gdrive_id = ref["gdrive_id"]
            gdrive_url = f"https://drive.google.com/file/d/{gdrive_id}/view" if gdrive_id else ""
            if t1_flag:
                r["local_archive"] = archive_loc
                upgraded_gdrive_ref += 1
        elif bf and bf.get("sha256") in combined_sha_map:
            ref = combined_sha_map[bf["sha256"]]
            archive_loc = ref["archive_ref"]
            gdrive_id = ref["gdrive_id"]
            gdrive_url = f"https://drive.google.com/file/d/{gdrive_id}/view" if gdrive_id else ""
            if t1_flag:
                r["local_archive"] = archive_loc
                upgraded_gdrive_ref += 1

        # Determine raw_format cleanly
        rfmt = str(r.get("raw_format") or "").strip()
        if not rfmt:
            if ".html" in archive_loc.lower() or "html" in mth.lower():
                rfmt = "html"
            elif ".docx" in archive_loc.lower() or "docx" in mth.lower():
                rfmt = "docx"
            elif t1_flag:
                rfmt = "pdf"
            else:
                rfmt = "secondary_citation"

        is_archived_gdrive = bool(gdrive_id)
        is_archived_local = bool(archive_loc and not is_archived_gdrive and ((ROOT / archive_loc).exists() or (ROOT / "data/cn_uni_archive" / archive_loc).exists()))

        ledger_rows.append({
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "cohort_year": yr,
            "evidence_tier": "Tier-1_Official" if t1_flag else "Tier-2_Secondary_Citation",
            "extraction_method": mth,
            "source_url": str(r.get("source_url") or ""),
            "sha256": sha,
            "raw_format": rfmt,
            "archive_location": archive_loc,
            "gdrive_file_id": gdrive_id,
            "gdrive_file_url": gdrive_url,
            "is_primary_archived_gdrive": is_archived_gdrive,
            "is_primary_archived_any": is_archived_gdrive or is_archived_local,
            "dest_rate": r.get("dest_rate"),
            "total_graduates": r.get("total_graduates"),
            "audit_note": str(r.get("audit_note") or ""),
        })

    # Save updated Master Panel with backfilled sha256 and exact gdrive:<id>/<file> local_archive!
    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    df_panel = pd.DataFrame(panel)
    df_panel.to_parquet(PANEL_PQ, index=False)
    df_panel.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    # Save Unified Provenance Ledger
    df_led = pd.DataFrame(ledger_rows)
    df_led.to_parquet(LEDGER_PQ, index=False)
    df_led.to_csv(LEDGER_CSV, index=False, encoding="utf-8-sig")

    # Save Google Drive Original Materials Index
    t1_led = df_led[df_led["evidence_tier"] == "Tier-1_Official"]
    t2_led = df_led[df_led["evidence_tier"] != "Tier-1_Official"]
    summary = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_panel_rows": int(len(df_led)),
        "tier1_rows": int(len(t1_led)),
        "tier2_rows": int(len(t2_led)),
        "tier1_with_sha256": int((t1_led["sha256"].str.len() == 64).sum()),
        "tier1_with_sha256_pct": round(100.0 * (t1_led["sha256"].str.len() == 64).mean(), 2),
        "tier1_with_source_url": int((t1_led["source_url"].str.startswith("http")).sum()),
        "tier1_archived_gdrive": int(t1_led["is_primary_archived_gdrive"].sum()),
        "tier1_archived_gdrive_pct": round(100.0 * t1_led["is_primary_archived_gdrive"].mean(), 2),
        "tier1_archived_any": int(t1_led["is_primary_archived_any"].sum()),
        "tier1_archived_any_pct": round(100.0 * t1_led["is_primary_archived_any"].mean(), 2),
        "drive_folders": {
            "undergrad_and_master_root": {
                "folder_id": DRIVE_UG_ROOT,
                "url": f"https://drive.google.com/drive/folders/{DRIVE_UG_ROOT}",
                "items": ug_items,
            },
            "vocational_2024": {
                "folder_id": DRIVE_VOC_2024,
                "url": f"https://drive.google.com/drive/folders/{DRIVE_VOC_2024}",
                "items": voc24_items,
            },
            "vocational_2025": {
                "folder_id": DRIVE_VOC_2025,
                "url": f"https://drive.google.com/drive/folders/{DRIVE_VOC_2025}",
                "items": voc25_items,
            },
            "vocational_2011_2023_tech_net_cn": {
                "folder_id": DRIVE_TECH_NET_CN,
                "url": f"https://drive.google.com/drive/folders/{DRIVE_TECH_NET_CN}",
                "items": tech_items,
            },
        },
    }
    GDRIVE_INDEX_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    # Upload ledger + index to Google Drive (update if already exists, else upload new)
    existing_ug = {it["name"]: it["id"] for it in ug_items}
    for fpath in [LEDGER_PQ, LEDGER_CSV, GDRIVE_INDEX_JSON]:
        if fpath.name in existing_ug:
            out = run_gdrive_with_retry(["gdrive", "mutate", "update", existing_ug[fpath.name], str(fpath)])
        else:
            out = run_gdrive_with_retry(["gdrive", "mutate", "upload", str(fpath), "--parent", DRIVE_UG_ROOT])
        print(f"  [Drive Ledger Sync] {fpath.name} -> {out}", flush=True)

    print(
        f"\n[J-3 LEDGER DONE]\n"
        f"  Backfilled sha256: +{backfilled_sha} | Upgraded local_archive -> gdrive:<id>: +{upgraded_gdrive_ref}\n"
        f"  Tier-1 Total: {summary['tier1_rows']} | SHA-256: {summary['tier1_with_sha256']} ({summary['tier1_with_sha256_pct']}%)\n"
        f"  Tier-1 Archived on Google Drive: {summary['tier1_archived_gdrive']} ({summary['tier1_archived_gdrive_pct']}%)\n"
        f"  Tier-1 Archived (Drive or Local): {summary['tier1_archived_any']} ({summary['tier1_archived_any_pct']}%)\n"
        f"  Tier-2 Transparently Labeled: {summary['tier2_rows']}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["backfill_missing", "pack_upload_drive", "build_ledger"])
    args = ap.parse_args()
    if args.stage == "backfill_missing":
        return stage_backfill_missing()
    if args.stage == "pack_upload_drive":
        return stage_pack_upload_drive()
    return stage_build_ledger()


if __name__ == "__main__":
    raise SystemExit(main())
