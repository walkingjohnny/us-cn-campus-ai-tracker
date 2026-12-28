#!/usr/bin/env python3
"""
Submit & harvest Campaign G (G-1 + G-2) scanned / no-dest official 2024-2026 PDFs
via MinerU v4 Cloud VLM (model_version="vlm", <=40/batch, 65s pacing, strict HTML/JSP filter),
then parse markdown with upgraded extract_precision_dest_rate + extract_voc_scorecard_ratio
and merge cleanly into Master Panel + Vocational 2024-2025 export tables.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import pathlib
import sys
import time
import zipfile
from collections import Counter
from typing import Any

import pandas as pd
import requests

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import extract_voc_scorecard_ratio
from harvest_undergrad_quality_reports import extract_undergrad_metrics
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields
from rescue_campaign_f_pending_local import RATE_COLS, extract_precision_dest_rate, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

G1_JSONL = ROOT / "data" / "campaign_g" / "g1_rescued.jsonl"
G2_JSONL = ROOT / "data" / "campaign_g" / "g2" / "fetched_g2.jsonl"
G4_JSONL = ROOT / "data" / "campaign_g" / "g4_curated_fetched.jsonl"
BATCHES_JSON = ROOT / "data" / "campaign_g" / "mineru_batches_g.json"
RESULTS_JSONL = ROOT / "data" / "campaign_g" / "mineru_results_g.jsonl"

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
    for jp in (G1_JSONL, G2_JSONL, G4_JSONL):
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
            did = f"g_{hashlib.md5((k[0] + '_' + str(k[1])).encode()).hexdigest()[:12]}"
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

    print(f"[Campaign G MinerU Submit] Queue size={len(queue)} (scanned/no_dest 2024-2026 PDFs)...", flush=True)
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
            print("[Campaign G MinerU Harvest] All batches closed.", flush=True)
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
                print(f"  [MinerU G] batch {bid}: {dict(st_cnt)} | new_ready={len(new_done)}", flush=True)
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
                    yr = int(meta.get("cohort_year", 2025))
                    merged: dict[str, Any] = {}
                    if len(md_text) > 200:
                        m1 = extract_undergrad_metrics(md_text, cohort_year=yr) if is_ug else extract_vocational_metrics_v2(md_text, index_year=yr)
                        m2 = extract_structural_fields(md_text, is_undergrad=is_ug)
                        merged = {**m2, **{k: v for k, v in m1.items() if v is not None}}
                        if not is_ug:
                            m_sc = extract_voc_scorecard_ratio(md_text, cohort_year=yr)
                            for k, v in m_sc.items():
                                if v is not None and (merged.get(k) is None or k == "dest_rate"):
                                    merged[k] = v
                        if merged.get("dest_rate") is None:
                            dr, _ = extract_precision_dest_rate(md_text, is_undergrad=is_ug)
                            if dr is not None:
                                merged["dest_rate"] = dr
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
                    }, ensure_ascii=False) + "\n")
                    fout.flush()
                    done_ids.add(did)
                active = sum(st_cnt.get(s, 0) for s in ("pending", "running", "waiting-file", "converting"))
                any_active += active
                if ex_list and active == 0:
                    b["closed"] = True
                    print(f"  [MinerU G] CLOSED {bid}", flush=True)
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
    by_grp_yr = Counter()
    voc_add_rows = []
    for rec in rows:
        k = (rec["uni_name_cn"].strip(), int(rec["cohort_year"]))
        m = rec.get("metrics") or {}
        clean_m = {}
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
        if clean_m.get("dest_rate") is None and clean_m.get("total_graduates") is None:
            continue
        tag = f"{'undergrad' if rec.get('group')=='UG' else 'vocational'}_campaign_g_mineru_vlm"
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
            by_grp_yr[(rec.get("group", "UG"), k[1])] += 1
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
            by_grp_yr[(rec.get("group", "UG"), k[1])] += 1
        else:
            ch = False
            if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
                cur["dest_rate"] = clean_m["dest_rate"]
                filled += 1
                by_grp_yr[(rec.get("group", "UG"), k[1])] += 1
                ch = True
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        if rec.get("group") == "VOC" and k[1] in (2024, 2025) and (clean_m.get("dest_rate") is not None or clean_m.get("total_graduates") is not None):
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
        # Deduplicate voc_add_rows keeping last
        dedup_voc = {}
        for vr in voc_add_rows:
            dedup_voc[(vr["uni_name_cn"], int(vr["cohort_year"]))] = vr
        existing_idx = {(str(u), int(y)): i for i, (u, y) in enumerate(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))}
        to_add = []
        updated_existing = 0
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
                    updated_existing += 1
        if to_add:
            vdf = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
        if to_add or updated_existing:
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            print(f"  [VOC 24-25 Table] added={len(to_add)} | enriched_existing={updated_existing} | total={len(vdf)}", flush=True)

    print(f"[MinerU G Merge DONE] added={added} upgraded={upgraded} filled_dest={filled} enriched={enriched} | by={dict(sorted(by_grp_yr.items()))}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["submit", "harvest", "merge"])
    ap.add_argument("--wait-seconds", type=int, default=150)
    args = ap.parse_args()
    if args.stage == "submit":
        return stage_submit()
    if args.stage == "harvest":
        return stage_harvest(args.wait_seconds)
    if args.stage == "merge":
        return stage_merge()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
