#!/usr/bin/env python3
"""
Campaign H Unified MinerU v4 Cloud VLM Submit/Harvest/Merge (with LaTeX math unwrapping)
AND Lossless ZIP_STORED Google Drive Archiver + Final Audit Runner.

Stages:
  --stage submit   Submit all H-2 & H-3 pdf_scanned / pdf_no_dest official PDFs to MinerU v4 VLM (<=40/batch, 65s pacing)
  --stage harvest  Poll & parse ready MinerU batches with clean_mineru_markdown + 0.55<=dest_rate<0.998 guard
  --stage merge    Merge harvested MinerU results into Master Panel + Vocational 2024-2025 export tables
  --stage archive  Run final invariant audit, pack all new Campaign H PDFs into ZIP_STORED volumes, upload to Drive w/ retry, and update Drive export tables
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import pathlib
import subprocess
import sys
import time
import zipfile
from collections import Counter
from typing import Any

import pandas as pd
import requests

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h0_mineru_latex_reparse import parse_clean_md
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

H_DIR = ROOT / "data" / "campaign_h"
H2_JSONL = H_DIR / "h2_rescued.jsonl"
H3_JSONL = H_DIR / "h3" / "h3_fetched.jsonl"
BATCHES_JSON = H_DIR / "mineru_batches_h.json"
RESULTS_JSONL = H_DIR / "mineru_results_h.jsonl"

ZIP_DIR = ROOT / "data" / "campaign_h_gdrive_zips"
MANIFEST_JSON = ZIP_DIR / "uploaded_manifest.json"

DRIVE_UG_ROOT = "1jbm1pTAS46uQtP85yKvybcj6PD1jiLlN"
DRIVE_VOC_2024 = "1qZ2xbSjvdQfpSw51AXmevyplcGMV9yDe"
DRIVE_VOC_2025 = "1nEW8JbMHAk3Jg-9FMF3-cdAioO5g3bMy"
DRIVE_VOC_PQ_ID = "1Jf_i1Kdqzwuzgd4-spe38rur3JNIsiC9"
DRIVE_VOC_CSV_ID = "1rzoQykouWvu4mmXIBYljGKsR1_HcvFg5"
MINERU_API_BASE = "https://mineru.net/api/v4"


def stage_submit() -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        print("ERROR: MINERU_API_KEY not set", file=sys.stderr)
        return 1

    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8")) if BATCHES_JSON.exists() else []
    already = {it["data_id"] for b in batches for it in b.get("items", [])}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_t1_dest = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    queue = []
    seen_k = set()
    for jp in (H2_JSONL, H3_JSONL):
        if not jp.exists():
            continue
        for ln in jp.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            st = r.get("status") or ""
            if st not in ("pdf_scanned", "pdf_no_dest"):
                continue
            k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
            if k in have_t1_dest or k in seen_k:
                continue
            pu = (r.get("pdf_url") or "").strip()
            if not pu or not pu.startswith("http"):
                continue
            low = pu.lower()
            if "viewer.html" in low or "download.jsp" in low or low.endswith((".htm", ".html", ".shtml", ".jsp", ".asp")):
                continue
            did = f"h_{hashlib.md5((k[0] + '_' + str(k[1])).encode()).hexdigest()[:12]}"
            if did in already:
                continue
            seen_k.add(k)
            queue.append({
                "data_id": did,
                "url": pu,
                "group": r.get("group", "UG"),
                "uni_name_cn": k[0],
                "uni_tier": r.get("uni_tier", ""),
                "province": r.get("province", ""),
                "cohort_year": k[1],
                "sha256": r.get("sha256", ""),
                "local_pdf": r.get("local_pdf", ""),
            })

    print(f"[Campaign H MinerU Submit] Queue size={len(queue)} (scanned/no_dest PDFs)...", flush=True)
    if not queue:
        return 0
    hdrs = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    for idx in range(0, len(queue), 40):
        chunk = queue[idx : idx + 40]
        payload = {"model_version": "vlm", "files": [{"url": it["url"], "data_id": it["data_id"], "is_ocr": True} for it in chunk]}
        for attempt in range(4):
            r = requests.post(f"{MINERU_API_BASE}/extract/task/batch", json=payload, headers=hdrs, timeout=30)
            try:
                js = r.json()
            except Exception:
                js = r.text[:200]
            bid = ((js.get("data") or {}).get("batch_id")) if isinstance(js, dict) else None
            if bid:
                batches.append({"batch_id": bid, "submitted_at": time.time(), "closed": False, "items": chunk})
                BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
                print(f"  Submitted batch {bid} ({len(chunk)} items)", flush=True)
                break
            print(f"  WARN submit attempt {attempt+1}: {str(js)[:140]} — retrying in 65s", flush=True)
            time.sleep(65)
        if idx + 40 < len(queue):
            time.sleep(65)
    return 0


def stage_harvest(wait_seconds: int = 120) -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key or not BATCHES_JSON.exists():
        return 0
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
    done_ids = {json.loads(ln)["data_id"] for ln in RESULTS_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()} if RESULTS_JSONL.exists() else set()
    hdrs = {"Authorization": f"Bearer {api_key}"}

    deadline = time.time() + max(0, wait_seconds)
    while True:
        open_batches = [b for b in batches if not b.get("closed")]
        if not open_batches:
            print("[Campaign H MinerU Harvest] All batches closed.", flush=True)
            break
        any_active = 0
        with open(RESULTS_JSONL, "a", encoding="utf-8") as fout:
            for b in open_batches:
                bid = b["batch_id"]
                item_map = {it["data_id"]: it for it in b["items"]}
                r = requests.get(f"{MINERU_API_BASE}/extract-results/batch/{bid}", headers=hdrs, timeout=30)
                ex_list = ((r.json()).get("data") or {}).get("extract_result") or []
                st_cnt = Counter(x.get("state") for x in ex_list)
                new_done = [x for x in ex_list if x.get("state") == "done" and x.get("data_id") not in done_ids]
                print(f"  [MinerU H] batch {bid}: {dict(st_cnt)} | new_ready={len(new_done)}", flush=True)
                for x in new_done:
                    did = x["data_id"]
                    meta = item_map.get(did, {})
                    md_text = ""
                    zurl = x.get("full_zip_url", "")
                    if zurl:
                        try:
                            zr = requests.get(zurl, timeout=45)
                            if zr.status_code == 200:
                                with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                                    for name in zf.namelist():
                                        if name.endswith(".md"):
                                            md_text += zf.read(name).decode("utf-8", "ignore") + "\n"
                        except Exception:
                            pass
                    is_ug = meta.get("group", "UG") == "UG"
                    yr = int(meta.get("cohort_year", 2024))
                    merged: dict[str, Any] = {}
                    snip = ""
                    if len(md_text) > 200:
                        merged, snip = parse_clean_md(md_text, yr, is_ug)
                    fout.write(json.dumps({
                        "data_id": did,
                        "group": meta.get("group", "UG"),
                        "uni_name_cn": meta.get("uni_name_cn", ""),
                        "uni_tier": meta.get("uni_tier", ""),
                        "province": meta.get("province", ""),
                        "cohort_year": yr,
                        "pdf_url": meta.get("url", ""),
                        "sha256": meta.get("sha256", ""),
                        "local_pdf": meta.get("local_pdf", ""),
                        "text_len": len(md_text),
                        "metrics": merged,
                        "audit_snippet": snip,
                    }, ensure_ascii=False) + "\n")
                    fout.flush()
                    done_ids.add(did)
                active = sum(st_cnt.get(s, 0) for s in ("pending", "running", "waiting-file", "converting"))
                any_active += active
                if ex_list and active == 0:
                    b["closed"] = True
                    print(f"  [MinerU H] CLOSED {bid}", flush=True)
        BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        if any_active == 0 or time.time() >= deadline:
            break
        time.sleep(25)
    return 0


def stage_merge() -> int:
    if not RESULTS_JSONL.exists():
        return 0
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    rows = [json.loads(ln) for ln in RESULTS_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]

    added = upgraded = filled = enriched = 0
    by_gy = Counter()
    voc_add_rows = []
    for rec in rows:
        k = (rec["uni_name_cn"].strip(), int(rec["cohort_year"]))
        m = rec.get("metrics") or {}
        clean_m: dict[str, Any] = {}
        for mk, mv in m.items():
            if mv is None:
                continue
            if mk in RATE_COLS:
                fv = float(mv)
                if 1.0 < fv <= 100.0:
                    fv /= 100.0
                if 0.0 <= fv <= 1.0:
                    clean_m[mk] = round(fv, 4)
            elif mk == "monthly_income_rmb":
                fv = float(mv)
                if 1200.0 <= fv <= 35000.0:
                    clean_m[mk] = round(fv, 2)
            else:
                clean_m[mk] = mv
        if not any(clean_m.get(c) is not None for c in ("dest_rate", "total_graduates", "further_study_rate", "grad_rate", "monthly_income_rmb")):
            continue
        tag = f"{'undergrad' if rec.get('group')=='UG' else 'vocational'}_campaign_h_mineru_vlm"
        cur = by_key.get(k)
        if cur is None:
            by_key[k] = {
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec.get("uni_tier", "")),
                "province": reg_map.get(k[0], {}).get("province", rec.get("province", "")),
                "cohort_year": k[1],
                "source_url": rec.get("pdf_url", ""),
                "sha256": rec.get("sha256") or None,
                "local_archive": rec.get("local_pdf") or None,
                "extraction_method": tag,
                **clean_m,
            }
            added += 1
            by_gy[(rec.get("group", "UG"), k[1])] += 1
        elif not is_t1(cur.get("extraction_method", "")):
            cur["source_url"] = rec.get("pdf_url") or cur.get("source_url")
            if rec.get("sha256"):
                cur["sha256"] = rec["sha256"]
            if rec.get("local_pdf"):
                cur["local_archive"] = rec["local_pdf"]
            cur["extraction_method"] = tag
            for mk, mv in clean_m.items():
                if mv is not None:
                    cur[mk] = mv
            upgraded += 1
            by_gy[(rec.get("group", "UG"), k[1])] += 1
        else:
            ch = False
            if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
                cur["dest_rate"] = clean_m["dest_rate"]
                filled += 1
                by_gy[(rec.get("group", "UG"), k[1])] += 1
                ch = True
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        if rec.get("group") == "VOC" and k[1] in (2024, 2025):
            voc_add_rows.append({
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec.get("uni_tier", "")),
                "province": reg_map.get(k[0], {}).get("province", rec.get("province", "")),
                "cohort_year": k[1],
                "pdf_url": rec.get("pdf_url", ""),
                "page_url": "",
                "pdf_sha256": rec.get("sha256", ""),
                "source_method": tag,
                **clean_m,
            })

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    for r in out_rows:
        for col in RATE_COLS:
            v = r.get(col)
            if v is not None:
                assert 0.0 <= float(v) <= 1.0, f"Bad rate {r['uni_name_cn']} {r['cohort_year']} {col}={v}"
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    if VOC_PQ.exists() and voc_add_rows:
        vdf = pd.read_parquet(VOC_PQ)
        dedup_voc = {(vr["uni_name_cn"], int(vr["cohort_year"])): vr for vr in voc_add_rows}
        existing_idx = {(str(u), int(y)): i for i, (u, y) in enumerate(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))}
        to_add = []
        enr_v = 0
        for vk, vr in dedup_voc.items():
            if vk not in existing_idx:
                to_add.append(vr)
            else:
                idx = existing_idx[vk]
                row_ch = False
                for col, val in vr.items():
                    if val is None or col in ("uni_name_cn", "cohort_year", "uni_tier", "province"):
                        continue
                    if col in vdf.columns and (pd.isna(vdf.at[idx, col]) or str(vdf.at[idx, col]).strip() == ""):
                        vdf.at[idx, col] = val
                        row_ch = True
                if row_ch:
                    enr_v += 1
        if to_add:
            vdf = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
        if to_add or enr_v:
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            print(f"  [MinerU H VOC Table] added={len(to_add)} enriched={enr_v} total={len(vdf)}", flush=True)

    print(f"[MinerU H Merge DONE] added={added} upgraded={upgraded} filled_dest={filled} enriched={enriched} | by={dict(sorted(by_gy.items()))}", flush=True)
    return 0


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


def stage_archive() -> int:
    # 1. Run final audit & completeness check first
    subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)

    # 2. Deduplicate all newly downloaded Campaign H PDFs
    ug_pdfs = {}
    voc_2024 = {}
    voc_2025 = {}
    for p in sorted(H_DIR.rglob("*.pdf")):
        if any("ug_pdfs" in part for part in p.parts):
            ug_pdfs[p.name] = p
        elif any("voc_pdfs" in part for part in p.parts):
            if "_2024_" in p.name:
                voc_2024[p.name] = p
            else:
                voc_2025[p.name] = p

    print(
        f"\n[Campaign H Archive] Unique new PDFs: UG={len(ug_pdfs)} "
        f"| VOC_2024={len(voc_2024)} | VOC_2025={len(voc_2025)}",
        flush=True,
    )
    ZIP_DIR.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(MANIFEST_JSON.read_text(encoding="utf-8")) if MANIFEST_JSON.exists() else {}

    pack_and_upload(list(ug_pdfs.values()), "campaign_h_undergrad_2018_2026_official_pdfs", DRIVE_UG_ROOT, manifest)
    pack_and_upload(list(voc_2024.values()), "campaign_h_vocational_2024_official_pdfs", DRIVE_VOC_2024, manifest)
    pack_and_upload(list(voc_2025.values()), "campaign_h_vocational_2025_official_pdfs", DRIVE_VOC_2025, manifest)

    print("  Updating vocational_2024_2025_metrics.parquet on Drive...", flush=True)
    print("    ->", run_gdrive_with_retry(["gdrive", "mutate", "update", DRIVE_VOC_PQ_ID, str(VOC_PQ)]), flush=True)
    print("  Updating vocational_2024_2025_metrics.csv on Drive...", flush=True)
    print("    ->", run_gdrive_with_retry(["gdrive", "mutate", "update", DRIVE_VOC_CSV_ID, str(VOC_CSV)]), flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["submit", "harvest", "merge", "archive"])
    ap.add_argument("--wait-seconds", type=int, default=120)
    args = ap.parse_args()
    if args.stage == "submit":
        return stage_submit()
    if args.stage == "harvest":
        return stage_harvest(args.wait_seconds)
    if args.stage == "merge":
        return stage_merge()
    if args.stage == "archive":
        return stage_archive()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
