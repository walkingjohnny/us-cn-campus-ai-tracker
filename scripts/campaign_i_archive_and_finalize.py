#!/usr/bin/env python3
"""
Campaign I Finalizer & Lossless Google Drive Archiver:
1. Runs finalize_campaign_f_audit.py (enforcing Rate_Out_Of_[0,1]=0, Duplicate_Keys=0,
   syncing tracker-data.json with updated P1 micro-panel & Campaign I totals, and syncing standalone HTML)
   and generate_full_completeness_audit.py.
2. Packs newly downloaded Campaign I-1 official PDFs (excluding tech_net_cn voc345 which are already
   archived in the 2011-2023 Tech Net CN Drive archive) into lossless ZIP_STORED volumes and uploads
   with retry/backoff + manifest caching.
3. Updates vocational_2024_2025_metrics.{parquet,csv} on Google Drive.
"""
from __future__ import annotations

import json
import pathlib
import subprocess
import time
import zipfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
I_DIR = ROOT / "data" / "campaign_i"
ZIP_DIR = ROOT / "data" / "campaign_i_gdrive_zips"
MANIFEST_JSON = ZIP_DIR / "uploaded_manifest.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

DRIVE_UG_ROOT = "1jbm1pTAS46uQtP85yKvybcj6PD1jiLlN"
DRIVE_VOC_2024 = "1qZ2xbSjvdQfpSw51AXmevyplcGMV9yDe"
DRIVE_VOC_2025 = "1nEW8JbMHAk3Jg-9FMF3-cdAioO5g3bMy"
DRIVE_VOC_PQ_ID = "1Jf_i1Kdqzwuzgd4-spe38rur3JNIsiC9"
DRIVE_VOC_CSV_ID = "1rzoQykouWvu4mmXIBYljGKsR1_HcvFg5"


def run_gdrive_with_retry(cmd: list[str], max_attempts: int = 5) -> str:
    for attempt in range(1, max_attempts + 1):
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode == 0:
            return res.stdout.strip()
        err = (res.stderr or res.stdout or "").strip()
        if any(tok in err for tok in ("rateLimitExceeded", "403", "429", "503")):
            wait = 20 * attempt
            print(f"    [Retry {attempt}/{max_attempts}] Drive transient rate limit, sleeping {wait}s...", flush=True)
            time.sleep(wait)
            continue
        raise RuntimeError(f"gdrive failed: {err[:400]}")
    raise RuntimeError(f"gdrive failed after {max_attempts} retries: {' '.join(cmd)}")


def pack_and_upload(pdfs: list[pathlib.Path], prefix: str, drive_folder_id: str, manifest: dict[str, str], max_vol_mb: int = 450) -> list[str]:
    if not pdfs:
        return []
    ZIP_DIR.mkdir(parents=True, exist_ok=True)
    pdfs = sorted(pdfs, key=lambda p: p.name)
    vols: list[list[pathlib.Path]] = []
    cur: list[pathlib.Path] = []
    cur_sz = 0
    for p in pdfs:
        sz = p.stat().st_size
        if cur and cur_sz + sz > max_vol_mb * 1024 * 1024:
            vols.append(cur)
            cur = []
            cur_sz = 0
        cur.append(p)
        cur_sz += sz
    if cur:
        vols.append(cur)

    uploaded = []
    for idx, grp in enumerate(vols, 1):
        zname = f"{prefix}_vol{idx:02d}_{len(grp)}pdfs.zip"
        zpath = ZIP_DIR / zname
        if not zpath.exists():
            with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_STORED) as zf:
                for p in grp:
                    zf.write(p, arcname=p.name)
        mb = zpath.stat().st_size / (1024 * 1024)
        if zname in manifest:
            print(f"  [SKIP already uploaded] {zname} -> {manifest[zname]}", flush=True)
            uploaded.append(f"{zname}: {manifest[zname]}")
            continue
        print(f"  Uploading {zname} ({mb:.1f} MB, {len(grp)} PDFs) -> Drive folder {drive_folder_id}...", flush=True)
        out = run_gdrive_with_retry(["gdrive", "mutate", "upload", str(zpath), "--parent", drive_folder_id])
        print(f"    -> {out}", flush=True)
        manifest[zname] = out
        MANIFEST_JSON.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        uploaded.append(f"{zname}: {out}")
        time.sleep(3)
    return uploaded


def main() -> int:
    # 1. Final invariant audit + tracker-data.json + standalone HTML sync + completeness audit
    subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)

    # 2. Pack & upload new Campaign I-1 official PDFs (excluding voc345 which are already in Drive 2011-2023 archive)
    ug_pdfs = {}
    voc_2024 = {}
    voc_2025 = {}
    for p in sorted(I_DIR.rglob("*.pdf")):
        if "voc345" in p.parts:
            continue
        if any("ug_pdfs" in part for part in p.parts):
            ug_pdfs[p.name] = p
        elif any("voc_pdfs" in part for part in p.parts):
            if "_2024_" in p.name:
                voc_2024[p.name] = p
            else:
                voc_2025[p.name] = p

    print(
        f"\n[Campaign I Archive] Unique new I-1 PDFs: UG={len(ug_pdfs)} "
        f"| VOC_2024={len(voc_2024)} | VOC_2025={len(voc_2025)}",
        flush=True,
    )
    ZIP_DIR.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(MANIFEST_JSON.read_text(encoding="utf-8")) if MANIFEST_JSON.exists() else {}

    pack_and_upload(list(ug_pdfs.values()), "campaign_i_undergrad_2018_2026_official_pdfs", DRIVE_UG_ROOT, manifest)
    pack_and_upload(list(voc_2024.values()), "campaign_i_vocational_2024_official_pdfs", DRIVE_VOC_2024, manifest)
    pack_and_upload(list(voc_2025.values()), "campaign_i_vocational_2025_official_pdfs", DRIVE_VOC_2025, manifest)

    print("  Updating vocational_2024_2025_metrics.parquet on Drive...", flush=True)
    print("    ->", run_gdrive_with_retry(["gdrive", "mutate", "update", DRIVE_VOC_PQ_ID, str(VOC_PQ)]), flush=True)
    print("  Updating vocational_2024_2025_metrics.csv on Drive...", flush=True)
    print("    ->", run_gdrive_with_retry(["gdrive", "mutate", "update", DRIVE_VOC_CSV_ID, str(VOC_CSV)]), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
