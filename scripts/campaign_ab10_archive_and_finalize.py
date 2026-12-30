#!/usr/bin/env python3
"""
campaign_ab10_archive_and_finalize.py
=====================================
Campaign AB10 (Final Archival, Provenance Ledger, P1 Expansion, Drive Sync & Audit):
  1. (--stage archive) Lossless `ZIP_STORED` Google Drive archival of ALL Campaign AB
     (`AB1`–`AB9`) full intact primary-source originals (EXCLUDING temporary `ab8_slices/`),
     updating `data/campaign_ab_gdrive_zips/uploaded_manifest.json` and `J3_ZIP_INDEX`.
  2. (--stage ledger_p1) Unified Provenance Ledger rebuild + incremental P1
     `School × Major × Year` expansion across ALL `data/campaign_ab/` PDFs + MinerU Markdowns
     + `p1_clean_and_verify_major_panel.py`.
  3. (--stage sync_audit) Rate-limit-safe (`8s` spacing) Google Drive sync of P1 & VOC 2024-2025
     Parquet/CSV tables + final invariant audit + `tracker-data.json` + standalone HTML sync
     + completeness audit.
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


def _archive_campaign_ab(zip_index: dict) -> None:
    c_dir = ROOT / "data" / "campaign_ab"
    if not c_dir.exists():
        print("[ARCHIVE campaign_ab] directory does not exist, skipping.", flush=True)
        return
    z_dir = ROOT / "data" / "campaign_ab_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"

    import campaign_j3_provenance_and_archive as j3mod
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}

    # Exclude temporary ab8_slices/ so ONLY full intact primary-source originals are archived!
    all_pdfs = sorted(p for p in c_dir.rglob("*.pdf") if "ab8_slices" not in p.parts)
    ug_pdfs = [p for p in all_pdfs if any("ug_pdfs" in pt for pt in p.parts)]
    voc_pdfs = [p for p in all_pdfs if any("voc_pdfs" in pt for pt in p.parts)]
    other_pdfs = [p for p in all_pdfs if p not in set(ug_pdfs) and p not in set(voc_pdfs)]
    ug_pdfs = ug_pdfs + other_pdfs

    voc_2024 = [p for p in voc_pdfs if "_2024_" in p.name]
    voc_2025 = [p for p in voc_pdfs if "_2024_" not in p.name]
    html_doc_docx = sorted(
        [p for p in c_dir.rglob("*.html") if "ab8_slices" not in p.parts]
        + [p for p in c_dir.rglob("*.docx") if "ab8_slices" not in p.parts]
        + [p for p in c_dir.rglob("*.doc") if "ab8_slices" not in p.parts]
        + [p for p in c_dir.rglob("*_spa.txt") if "ab8_slices" not in p.parts]
    )

    print(
        f"[ARCHIVE campaign_ab] UG_PDFs={len(ug_pdfs)} | VOC_2024={len(voc_2024)} | "
        f"VOC_2025={len(voc_2025)} | HTML_DOC_DOCX_SPA={len(html_doc_docx)}",
        flush=True,
    )
    if ug_pdfs:
        _pack_upload_group(ug_pdfs, "campaign_ab_undergrad_official_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    if voc_2024:
        _pack_upload_group(voc_2024, "campaign_ab_vocational_2024_official_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if voc_2025:
        _pack_upload_group(voc_2025, "campaign_ab_vocational_2025_official_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    if html_doc_docx:
        _pack_upload_group(html_doc_docx, "campaign_ab_official_html_doc_docx_snapshots", "files", DRIVE_UG_ROOT, manifest, zip_index)


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["archive", "ledger_p1", "sync_audit", "all"], default="all")
    args = ap.parse_args()

    if args.stage in ("archive", "all"):
        zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
        _archive_campaign_ab(zip_index)
        J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")

    if args.stage in ("ledger_p1", "all"):
        subprocess.run(["python3", str(ROOT / "scripts/campaign_j3_provenance_and_archive.py"), "--stage", "build_ledger"], check=True)
        c_dir = ROOT / "data" / "campaign_ab"
        if c_dir.exists() and [p for p in c_dir.rglob("*.pdf") if "ab8_slices" not in p.parts]:
            subprocess.run(
                ["python3", str(ROOT / "scripts/p1_extract_cn_major_year_panel.py"), "--incremental", "--only-dir", "data/campaign_ab"],
                check=True,
            )
        u1_script = ROOT / "scripts/campaign_u1_mineru_p1_and_nodest_rescue.py"
        if u1_script.exists():
            subprocess.run(["python3", str(u1_script), "--stage", "mineru_p1"], check=True)
        subprocess.run(["python3", str(ROOT / "scripts/p1_clean_and_verify_major_panel.py")], check=True)

    if args.stage in ("sync_audit", "all"):
        for idx, (fid, fpath) in enumerate([
            (DRIVE_P1_PQ_ID, P1_PQ),
            (DRIVE_P1_CSV_ID, P1_CSV),
            (DRIVE_VOC_PQ_ID, VOC_PQ),
            (DRIVE_VOC_CSV_ID, VOC_CSV),
        ]):
            if idx > 0:
                time.sleep(8)
            if fpath.exists():
                out = run_gdrive_with_retry(["gdrive", "mutate", "update", fid, str(fpath)])
                print(f"  [Drive Sync] {fpath.name} -> {out}", flush=True)
        subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
        subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
