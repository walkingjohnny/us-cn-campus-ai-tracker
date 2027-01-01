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
    out = run_gdrive_with_retry(["gdrive", "readonly", "ls", DRIVE_DROPOFF_FOLDER_ID, "--max", "0", "--json"])
    if not out:
        return []
    try:
        data = json.loads(out)
        if isinstance(data, dict):
            return data.get("files") or data.get("items") or []
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _extract_docx_text(fp: pathlib.Path) -> str:
    import xml.etree.ElementTree as ET
    try:
        with zipfile.ZipFile(fp, "r") as zf:
            xml_bytes = zf.read("word/document.xml")
        root = ET.fromstring(xml_bytes)
        return " ".join(t.text for t in root.iter() if t.text)
    except Exception:
        return ""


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
        if name.startswith("offline_china_ip_gap_kit"):
            continue
        m_grp = re.match(r"(offline_dropoff_\d{8}_\d{4}(?:_[a-z0-9]+)?)_vol\d+", name)
        drop_tag = f"drop_{m_grp.group(1)}" if m_grp else f"drop_{fid[:10]}"
        drop_dir = INGEST_ROOT / drop_tag
        drop_dir.mkdir(parents=True, exist_ok=True)
        dest = drop_dir / name
        print(f"  [PULLING] {name} (ID={fid}) ...", flush=True)
        run_gdrive_with_retry(["gdrive", "readonly", "download", fid, "--out", str(dest)])
        if dest.exists() and dest.stat().st_size > 0:
            print(f"  [PULLED] {name} ({dest.stat().st_size / (1024*1024):.1f} MB)", flush=True)
            if dest.suffix.lower() == ".zip":
                with zipfile.ZipFile(dest, "r") as zf:
                    zf.extractall(drop_dir / "unpacked")
                print(f"    -> Unpacked into {drop_dir / 'unpacked'} (removing local zip copy to save disk)", flush=True)
                dest.unlink()
            done_ids.add(fid)
            new_cnt += 1

    state["done_ids"] = sorted(done_ids)
    STATE_JSON.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[OFFLINE PULL DONE] newly_pulled={new_cnt} | total_tracked={len(done_ids)}", flush=True)
    return 0


def stage_parse_and_queue(only_drop: str = "") -> int:
    INGEST_ROOT.mkdir(parents=True, exist_ok=True)
    reg = {r["uni_name_cn"]: r for r in json.loads((ROOT / "data/cn_master_university_registry.json").read_text(encoding="utf-8"))}
    panel = json.loads((ROOT / "config/cn_uni_employment_panel.json").read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    t1_any = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", ""))
    }

    # Global filename lookup across all unpacked volumes
    file_index: dict[str, pathlib.Path] = {}
    for p in INGEST_ROOT.rglob("files/*"):
        if p.is_file():
            file_index[p.name] = p

    mineru_q: list[dict] = []
    audit_rows: list[dict] = []
    seen_sha: set[str] = set()
    skipped_corrupt = 0
    skipped_missing = 0
    skipped_irrelevant = 0

    for mf in sorted(INGEST_ROOT.rglob("manifest.jsonl")):
        if only_drop and only_drop not in str(mf):
            continue
        base_files = mf.parent / "files"
        for ln in mf.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            uni = rec.get("uni_name_cn", "")
            yr = int(rec.get("cohort_year") or 0)
            fn = rec.get("local_file", "")
            fp = (base_files / fn) if (fn and (base_files / fn).exists()) else file_index.get(fn)
            if not fp or not fp.exists():
                skipped_missing += 1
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
            title_hint = (rec.get("title_hint") or rec.get("wechat_title") or "").strip()

            if ext == ".pdf":
                if raw[:4] != b"%PDF" or b"%%EOF" not in raw[-4096:]:
                    skipped_corrupt += 1
                    continue
                txt = subprocess.run(["pdftotext", str(fp), "-"], capture_output=True, text=True).stdout
                if len(txt.strip()) < 200 or "_wximgs.pdf" in fn or "_img.pdf" in fn:
                    # Relevance check before queuing scanned PDF to MinerU VLM
                    is_rel = any(k in title_hint for k in ("就业", "质量", "毕业", "去向", "本科教学", "年报", "去哪儿")) or ("_wximgs" in fn)
                    if not is_rel:
                        skipped_irrelevant += 1
                        continue
                    if (uni, yr) not in t1_dest:
                        mineru_q.append({
                            "group": grp,
                            "uni_name_cn": uni,
                            "uni_tier": rinfo.get("uni_tier", ""),
                            "province": rinfo.get("province", ""),
                            "cohort_year": yr,
                            "source_url": rec.get("source_url", ""),
                            "title_hint": title_hint[:100],
                            "sha256": sha,
                            "local_archive": rel_la,
                            "status": "pdf_imggallery" if ("_wximgs" in fn or "_img" in fn) else "pdf_scanned",
                            "via": "offline_ingest",
                        })
                    continue
                metrics, m_snip = parse_text_upgraded(txt, yr, grp == "UG")
                snippet = " ".join(txt[:400].split())
            elif ext == ".docx":
                txt = _extract_docx_text(fp)
                metrics, m_snip = parse_text_upgraded(txt, yr, grp == "UG")
                snippet = " ".join(txt[:400].split())
            elif ext in (".html", ".htm"):
                html = raw.decode("utf-8", errors="ignore")
                soup = BeautifulSoup(html, "html.parser")
                body = soup.find(id="js_content") or soup
                txt = body.get_text(" ", strip=True)
                metrics, m_snip = parse_text_upgraded(txt, yr, grp == "UG")
                snippet = " ".join(txt[:400].split())
            else:
                continue

            audit_rows.append({
                "uni_name_cn": uni,
                "cohort_year": yr,
                "group": grp,
                "uni_tier": rinfo.get("uni_tier", ""),
                "already_t1_dest": (uni, yr) in t1_dest,
                "already_t1_any": (uni, yr) in t1_any,
                "source_type": rec.get("source_type", ""),
                "source_url": rec.get("source_url", ""),
                "title_hint": title_hint[:120],
                "local_archive": rel_la,
                "sha256": sha,
                "raw_bytes": len(raw),
                "metrics": metrics or {},
                "matched_snippet": (m_snip or "")[:280],
                "audit_snippet": snippet[:280],
            })

    MINERU_QUEUE_JSON.write_text(json.dumps(mineru_q, ensure_ascii=False, indent=2), encoding="utf-8")
    with AUDIT_JSONL.open("w", encoding="utf-8") as fh:
        for r in audit_rows:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(
        f"[OFFLINE PARSE DONE] only_drop={only_drop or 'ALL'} | unique_files={len(seen_sha)} | text_candidates={len(audit_rows)} | "
        f"mineru_vlm_queue={len(mineru_q)} | corrupt={skipped_corrupt} | missing={skipped_missing} | "
        f"irrelevant_scanned={skipped_irrelevant}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["pull", "parse_and_queue", "all"], default="all")
    ap.add_argument("--only-drop", default="", help="Only parse unpacked drop folders matching this substring")
    args = ap.parse_args()
    if args.stage in ("pull", "all"):
        stage_pull()
    if args.stage in ("parse_and_queue", "all"):
        stage_parse_and_queue(only_drop=args.only_drop)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
