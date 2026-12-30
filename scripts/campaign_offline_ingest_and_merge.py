#!/usr/bin/env python3
"""
campaign_offline_ingest_and_merge.py
====================================
Cloud-side receiver for Option A (Offline China-IP + WeChat Gap-Filling Kit):
  1. (--stage pull) Lists & downloads any newly uploaded ZIP/PDF/HTML drops from Google Drive
     folder `00_Offline_China_IP_Dropoff` (ID: `1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq`),
     skipping already-ingested Drive file IDs and `offline_china_ip_gap_kit_*.zip`.
  2. (--stage parse_and_queue) Unpacks new drops into `data/offline_ingest/<drop_id>/`,
     validates `%PDF`/`%%EOF` & SHA-256, extracts text metrics from text PDFs / DOCX / HTMLs,
     queues scanned & WeChat-infographic PDFs into `data/offline_ingest/offline_mineru_queue.json`
     for MinerU VLM (`model_version="vlm"`, `<= 40`/batch), and prints a complete verbatim
     audit report (`data/offline_ingest/verbatim_audit_candidates.jsonl`) BEFORE any merge!

Strict discipline: NEVER auto-merge unverified numbers — always inspect the verbatim audit
report first, then run audited merge + Drive archive + Ledger + P1 + GitHub Pages deploy!
"""

from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import zipfile

from bs4 import BeautifulSoup

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_i_archive_and_finalize import run_gdrive_with_retry
from finalize_campaign_f_audit import is_t1

DRIVE_DROPOFF_FOLDER_ID = "1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq"
INGEST_ROOT = ROOT / "data" / "offline_ingest"
STATE_JSON = INGEST_ROOT / "ingested_drive_ids.json"
MINERU_QUEUE_JSON = INGEST_ROOT / "offline_mineru_queue.json"
AUDIT_JSONL = INGEST_ROOT / "verbatim_audit_candidates.jsonl"


def _list_dropoff_items() -> list[dict]:
    out = run_gdrive_with_retry(["gdrive", "files", "ls", "--parent", DRIVE_DROPOFF_FOLDER_ID, "--json"])
    if not out:
        return []
    try:
        data = json.loads(out)
        if isinstance(data, dict):
            return data.get("files") or data.get("items") or []
        return data if isinstance(data, list) else []
    except Exception:
        return []


def stage_pull() -> int:
    INGEST_ROOT.mkdir(parents=True, exist_ok=True)
    state = json.loads(STATE_JSON.read_text(encoding="utf-8")) if STATE_JSON.exists() else {"done_ids": []}
    done_ids = set(state.get("done_ids", []))

    items = _list_dropoff_items()
    new_cnt = 0
    for it in items:
        fid = it.get("id", "")
        name = it.get("name", "")
        if not fid or fid in done_ids:
            continue
        # Skip the starter toolkit ZIP itself
        if name.startswith("offline_china_ip_gap_kit"):
            continue
        drop_dir = INGEST_ROOT / f"drop_{fid[:10]}"
        drop_dir.mkdir(parents=True, exist_ok=True)
        dest = drop_dir / name
        run_gdrive_with_retry(["gdrive", "files", "download", fid, "--output", str(dest)])
        if dest.exists():
            print(f"  [PULLED] {name} ({dest.stat().st_size // 1024} KB) -> {dest}")
            if dest.suffix.lower() == ".zip":
                with zipfile.ZipFile(dest, "r") as zf:
                    zf.extractall(drop_dir / "unpacked")
                print(f"    -> Unpacked into {drop_dir / 'unpacked'}")
            done_ids.add(fid)
            new_cnt += 1

    state["done_ids"] = sorted(done_ids)
    STATE_JSON.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[OFFLINE PULL DONE] newly_pulled={new_cnt} | total_tracked={len(done_ids)}")
    return 0


def stage_parse_and_queue() -> int:
    INGEST_ROOT.mkdir(parents=True, exist_ok=True)
    reg = {r["uni_name_cn"]: r for r in json.loads((ROOT / "data/cn_master_university_registry.json").read_text(encoding="utf-8"))}
    panel = json.loads((ROOT / "config/cn_uni_employment_panel.json").read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    mineru_q: list[dict] = []
    audit_rows: list[dict] = []
    seen_sha: set[str] = set()

    # Load all manifest.jsonl files from unpacked drops
    for mf in sorted(INGEST_ROOT.rglob("manifest.jsonl")):
        base_files = mf.parent / "files"
        for ln in mf.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            uni = rec.get("uni_name_cn", "")
            yr = int(rec.get("cohort_year") or 0)
            fn = rec.get("local_file", "")
            fp = base_files / fn if fn else None
            if not fp or not fp.exists():
                continue
            raw = fp.read_bytes()
            sha = hashlib.sha256(raw).hexdigest()
            if sha in seen_sha:
                continue
            seen_sha.add(sha)

            rinfo = reg.get(uni, {})
            grp = "UG" if rinfo.get("level") == "本科" else "VOC"
            rel_la = str(fp.relative_to(ROOT))
            ext = fp.suffix.lower()

            if ext == ".pdf":
                if raw[:4] != b"%PDF" or b"%%EOF" not in raw[-4096:]:
                    print(f"  [SKIP CORRUPT PDF] {rel_la}")
                    continue
                txt = subprocess.run(["pdftotext", str(fp), "-"], capture_output=True, text=True).stdout
                if len(txt.strip()) < 200 or "_wximgs.pdf" in fn or "_img.pdf" in fn:
                    if (uni, yr) not in t1_dest:
                        mineru_q.append({
                            "group": grp,
                            "uni_name_cn": uni,
                            "uni_tier": rinfo.get("uni_tier", ""),
                            "province": rinfo.get("province", ""),
                            "cohort_year": yr,
                            "source_url": rec.get("source_url", ""),
                            "sha256": sha,
                            "local_archive": rel_la,
                            "status": "pdf_imggallery" if ("_wximgs" in fn or "_img" in fn) else "pdf_scanned",
                            "via": "offline_ingest",
                        })
                    continue
                metrics = parse_text_upgraded(txt, yr) or {}
                snippet = " ".join(txt[:600].split())
            elif ext in (".html", ".htm"):
                html = raw.decode("utf-8", errors="ignore")
                soup = BeautifulSoup(html, "html.parser")
                body = soup.find(id="js_content") or soup
                txt = body.get_text(" ", strip=True)
                metrics = parse_text_upgraded(txt, yr) or {}
                snippet = " ".join(txt[:600].split())
            else:
                continue

            audit_rows.append({
                "uni_name_cn": uni,
                "cohort_year": yr,
                "group": grp,
                "already_t1_dest": (uni, yr) in t1_dest,
                "source_type": rec.get("source_type", ""),
                "source_url": rec.get("source_url", ""),
                "local_archive": rel_la,
                "sha256": sha,
                "metrics": metrics,
                "audit_snippet": snippet[:260],
            })

    MINERU_QUEUE_JSON.write_text(json.dumps(mineru_q, ensure_ascii=False, indent=2), encoding="utf-8")
    with AUDIT_JSONL.open("w", encoding="utf-8") as fh:
        for r in audit_rows:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(
        f"[OFFLINE PARSE DONE] text_candidates_for_audit={len(audit_rows)} -> {AUDIT_JSONL}\n"
        f"                     mineru_vlm_queue={len(mineru_q)} -> {MINERU_QUEUE_JSON}"
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["pull", "parse_and_queue", "all"], default="all")
    args = ap.parse_args()
    if args.stage in ("pull", "all"):
        stage_pull()
    if args.stage in ("parse_and_queue", "all"):
        stage_parse_and_queue()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
