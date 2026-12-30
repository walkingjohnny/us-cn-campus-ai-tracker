#!/usr/bin/env python3
"""
campaign_y10_archive_and_finalize.py
====================================
Campaign Y10 (Round 10 of 10-Round Sweep):
  1. Lossless `ZIP_STORED` Google Drive archival of ALL Campaign Y (`Y1`–`Y9`) primary-source
     originals (UG PDFs, VOC 2024 PDFs, VOC 2025 PDFs, HTML/DOC/DOCX snapshots), updating
     `data/campaign_y_gdrive_zips/uploaded_manifest.json` and `J3_ZIP_INDEX`.
  2. Unified Provenance Ledger rebuild (`campaign_j3_provenance_and_archive.py --stage build_ledger`).
  3. P1 `School × Major × Year` micro-panel incremental extraction across ALL `data/campaign_y/` PDFs
     + MinerU Markdown P1 extraction (`campaign_u1_mineru_p1_and_nodest_rescue.py --stage mineru_p1`)
     + `p1_clean_and_verify_major_panel.py`.
  4. Rate-limit-safe (`8s` spacing) Google Drive sync of P1 & VOC 2024-2025 Parquet/CSV tables.
  5. Final invariant audit + `tracker-data.json` + standalone HTML sync + completeness audit.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_i_archive_and_finalize import (
    DRIVE_UG_ROOT,
    DRIVE_VOC_2024,
    DRIVE_VOC_2025,
    DRIVE_VOC_CSV_ID,
    DRIVE_VOC_PQ_ID,
    run_gdrive_with_retry,
)
from campaign_j3_provenance_and_archive import (
    ZIP_INDEX_JSON as J3_ZIP_INDEX,
    _pack_upload_group,
)

VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
P1_PQ = ROOT / "data" / "cn_uni_major_year_panel.parquet"
P1_CSV = ROOT / "data" / "cn_uni_major_year_panel.csv"
DRIVE_P1_PQ_ID = "1jwyNJMEDC_eX14GHxv9CgS0FHZvMI1UJ"
DRIVE_P1_CSV_ID = "1OX8_kTisJlBXlkJj3aJXvN1eRfCCXIxP"


def _archive_campaign_y(zip_index: dict) -> None:
    c_dir = ROOT / "data" / "campaign_y"
    if not c_dir.exists():
        print("[ARCHIVE campaign_y] directory does not exist, skipping.", flush=True)
        return
    z_dir = ROOT / "data" / "campaign_y_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"

    import campaign_j3_provenance_and_archive as j3mod
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}

    all_pdfs = sorted(c_dir.rglob("*.pdf"))
    ug_pdfs = [p for p in all_pdfs if any("ug_pdfs" in pt for pt in p.parts)]
    voc_pdfs = [p for p in all_pdfs if any("voc_pdfs" in pt for pt in p.parts)]
    other_pdfs = [p for p in all_pdfs if p not in set(ug_pdfs) and p not in set(voc_pdfs)]
    ug_pdfs = ug_pdfs + other_pdfs

    voc_2024 = [p for p in voc_pdfs if "_2024_" in p.name]
    voc_2025 = [p for p in voc_pdfs if "_2024_" not in p.name]
    html_doc_docx = sorted(
        list(c_dir.rglob("*.html"))
        + list(c_dir.rglob("*.docx"))
        + list(c_dir.rglob("*.doc"))
    )

    print(
        f"[ARCHIVE campaign_y] UG_PDFs={len(ug_pdfs)} | VOC_2024={len(voc_2024)} | "
        f"VOC_2025={len(voc_2025)} | HTML_DOC_DOCX={len(html_doc_docx)}",
        flush=True,
    )
    if ug_pdfs:
        _pack_upload_group(ug_pdfs, "campaign_y_undergrad_official_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    if voc_2024:
        _pack_upload_group(voc_2024, "campaign_y_vocational_2024_official_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if voc_2025:
        _pack_upload_group(voc_2025, "campaign_y_vocational_2025_official_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    if html_doc_docx:
        _pack_upload_group(html_doc_docx, "campaign_y_official_html_doc_docx_snapshots", "files", DRIVE_UG_ROOT, manifest, zip_index)


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["archive", "finalize", "all"], default="all")
    args = ap.parse_args()

    if args.stage in ("archive", "all"):
        zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
        _archive_campaign_y(zip_index)
        J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")

    if args.stage in ("finalize", "all"):
        # 2. Rebuild Unified Provenance Ledger & upload to Drive
        subprocess.run(["python3", str(ROOT / "scripts/campaign_j3_provenance_and_archive.py"), "--stage", "build_ledger"], check=True)

        # 3. Incremental P1 micro-panel expansion over ALL Campaign Y PDFs + MinerU Markdowns
        c_dir = ROOT / "data" / "campaign_y"
        if c_dir.exists() and list(c_dir.rglob("*.pdf")):
            subprocess.run(
                ["python3", str(ROOT / "scripts/p1_extract_cn_major_year_panel.py"), "--incremental", "--only-dir", "data/campaign_y"],
                check=True,
            )
        u1_script = ROOT / "scripts/campaign_u1_mineru_p1_and_nodest_rescue.py"
        if u1_script.exists():
            subprocess.run(["python3", str(u1_script), "--stage", "mineru_p1"], check=True)
        subprocess.run(["python3", str(ROOT / "scripts/p1_clean_and_verify_major_panel.py")], check=True)

        # 4. Sync P1 & VOC 2024-2025 tables on Google Drive (8s spacing to avoid 429)
        for idx, (fid, fpath) in enumerate([
            (DRIVE_P1_PQ_ID, P1_PQ),
            (DRIVE_P1_CSV_ID, P1_CSV),
            (DRIVE_VOC_PQ_ID, VOC_PQ),
            (DRIVE_VOC_CSV_ID, VOC_CSV),
        ]):
            if idx > 0:
                time.sleep(8)
            out = run_gdrive_with_retry(["gdrive", "mutate", "update", fid, str(fpath)])
            print(f"  [Drive Sync] {fpath.name} -> {out}", flush=True)

        # 5. Final invariant audit + tracker-data.json + standalone HTML sync + completeness audit
        subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
        subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
