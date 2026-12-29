#!/usr/bin/env python3
"""
Campaign K-5: Lossless Google Drive Archival of ALL Campaign K Original Primary Materials,
Unified Provenance Ledger Rebuild, P1 Micro-Panel Incremental Sync, and Final Invariant Audit.
"""
from __future__ import annotations

import json
import pathlib
import subprocess
import sys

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
    MANIFEST_JSON as J3_MANIFEST,
    ZIP_INDEX_JSON as J3_ZIP_INDEX,
    _pack_upload_group,
)

K_DIR = ROOT / "data" / "campaign_k"
K_ZIP_DIR = ROOT / "data" / "campaign_k_gdrive_zips"
K_MANIFEST = K_ZIP_DIR / "uploaded_manifest.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
P1_PQ = ROOT / "data" / "cn_uni_major_year_panel.parquet"
P1_CSV = ROOT / "data" / "cn_uni_major_year_panel.csv"
DRIVE_P1_PQ_ID = "1jwyNJMEDC_eX14GHxv9CgS0FHZvMI1UJ"
DRIVE_P1_CSV_ID = "1OX8_kTisJlBXlkJj3aJXvN1eRfCCXIxP"


def main() -> int:
    K_ZIP_DIR.mkdir(parents=True, exist_ok=True)
    import campaign_j3_provenance_and_archive as j3mod
    j3mod.ZIP_DIR = K_ZIP_DIR
    j3mod.MANIFEST_JSON = K_MANIFEST

    manifest = json.loads(K_MANIFEST.read_text(encoding="utf-8")) if K_MANIFEST.exists() else {}
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}

    ug_pdfs = [p for p in K_DIR.rglob("*.pdf") if any("ug_pdfs" in pt for pt in p.parts)]
    voc_pdfs = [p for p in K_DIR.rglob("*.pdf") if any("voc_pdfs" in pt for pt in p.parts)]
    voc_2024 = [p for p in voc_pdfs if "_2024_" in p.name]
    voc_2025 = [p for p in voc_pdfs if "_2024_" not in p.name]
    html_docx = list(K_DIR.rglob("*.html")) + list(K_DIR.rglob("*.docx"))

    print(f"[K-5 ARCHIVE] UG_PDFs={len(ug_pdfs)} | VOC_2024={len(voc_2024)} | VOC_2025={len(voc_2025)} | HTML_DOCX={len(html_docx)}", flush=True)
    _pack_upload_group(ug_pdfs, "campaign_k_undergrad_2024_2026_official_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    _pack_upload_group(voc_2024, "campaign_k_vocational_2024_official_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    _pack_upload_group(voc_2025, "campaign_k_vocational_2025_official_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    _pack_upload_group(html_docx, "campaign_k_official_html_and_docx_snapshots", "files", DRIVE_UG_ROOT, manifest, zip_index)

    # Save merged zip_index back to J3_ZIP_INDEX so build_ledger sees ALL J + K Drive ZIPs!
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")

    # Rebuild Unified Provenance Ledger & upload to Drive
    subprocess.run(["python3", str(ROOT / "scripts/campaign_j3_provenance_and_archive.py"), "--stage", "build_ledger"], check=True)

    # Incremental P1 micro-panel expansion over all new Campaign K PDFs
    subprocess.run(["python3", str(ROOT / "scripts/p1_extract_cn_major_year_panel.py"), "--incremental", "--only-k"], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/p1_clean_and_verify_major_panel.py")], check=True)

    # Sync P1 & VOC 2024-2025 tables on Google Drive
    for fid, fpath in [
        (DRIVE_P1_PQ_ID, P1_PQ),
        (DRIVE_P1_CSV_ID, P1_CSV),
        (DRIVE_VOC_PQ_ID, VOC_PQ),
        (DRIVE_VOC_CSV_ID, VOC_CSV),
    ]:
        out = run_gdrive_with_retry(["gdrive", "mutate", "update", fid, str(fpath)])
        print(f"  [Drive Sync] {fpath.name} -> {out}", flush=True)

    # Final invariant audit + tracker-data.json + standalone HTML sync + completeness audit
    subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
