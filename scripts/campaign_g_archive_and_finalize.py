#!/usr/bin/env python3
"""
Archive all newly downloaded Campaign G 2024-2026 official PDFs (Undergrad + Vocational)
into lossless ZIP_STORED volumes on Google Drive, run final Campaign F/G invariant audit,
update Vocational 2024-2025 export tables on Google Drive, and print exact before/after metrics.
"""
from __future__ import annotations

import pathlib
import subprocess
import sys
import zipfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
G_DIR = ROOT / "data" / "campaign_g"
ZIP_DIR = ROOT / "data" / "campaign_g_gdrive_zips"

# Verified Google Drive folder & file IDs
DRIVE_UG_ROOT = "1jbm1pTAS46uQtP85yKvybcj6PD1jiLlN"
DRIVE_VOC_2024 = "1qZ2xbSjvdQfpSw51AXmevyplcGMV9yDe"
DRIVE_VOC_2025 = "1nEW8JbMHAk3Jg-9FMF3-cdAioO5g3bMy"
DRIVE_VOC_PQ_ID = "1Jf_i1Kdqzwuzgd4-spe38rur3JNIsiC9"
DRIVE_VOC_CSV_ID = "1rzoQykouWvu4mmXIBYljGKsR1_HcvFg5"


import json
import time

MANIFEST_JSON = ZIP_DIR / "uploaded_manifest.json"


def run_gdrive_with_retry(cmd: list[str], max_attempts: int = 5) -> str:
    for attempt in range(1, max_attempts + 1):
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode == 0:
            return res.stdout.strip()
        err = (res.stderr or res.stdout or "").strip()
        if "rateLimitExceeded" in err or "403" in err or "429" in err or "503" in err:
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
    # 1. Run final audit & completeness check first (local, zero Drive dependency)
    subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)

    # 2. Deduplicate by filename across g1 & g2 dirs
    ug_pdfs = {}
    voc_2024 = {}
    voc_2025 = {}
    for p in sorted(G_DIR.rglob("*.pdf")):
        if "ug_pdfs" in p.parts:
            ug_pdfs[p.name] = p
        elif "voc_pdfs" in p.parts:
            if "_2024_" in p.name:
                voc_2024[p.name] = p
            else:
                voc_2025[p.name] = p

    print(
        f"\n[Campaign G Archive] Unique new PDFs: UG={len(ug_pdfs)} "
        f"| VOC_2024={len(voc_2024)} | VOC_2025={len(voc_2025)}",
        flush=True,
    )
    ZIP_DIR.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(MANIFEST_JSON.read_text(encoding="utf-8")) if MANIFEST_JSON.exists() else {}

    pack_and_upload(list(ug_pdfs.values()), "campaign_g_undergrad_2024_2026_official_pdfs", DRIVE_UG_ROOT, manifest)
    pack_and_upload(list(voc_2024.values()), "campaign_g_vocational_2024_official_pdfs", DRIVE_VOC_2024, manifest)
    pack_and_upload(list(voc_2025.values()), "campaign_g_vocational_2025_official_pdfs", DRIVE_VOC_2025, manifest)

    # 3. Update Vocational 2024-2025 export tables on Google Drive
    print("  Updating vocational_2024_2025_metrics.parquet on Drive...", flush=True)
    print("    ->", run_gdrive_with_retry(["gdrive", "mutate", "update", DRIVE_VOC_PQ_ID, str(ROOT / "data/vocational_2024_2025/vocational_2024_2025_metrics.parquet")]), flush=True)
    print("  Updating vocational_2024_2025_metrics.csv on Drive...", flush=True)
    print("    ->", run_gdrive_with_retry(["gdrive", "mutate", "update", DRIVE_VOC_CSV_ID, str(ROOT / "data/vocational_2024_2025/vocational_2024_2025_metrics.csv")]), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
