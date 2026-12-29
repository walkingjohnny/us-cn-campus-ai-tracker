#!/usr/bin/env python3
"""
Campaign K-4: Consolidated MinerU v4 Cloud VLM Pipeline for Campaign K
(K-0 local no-dest/scanned + K-1 provincial/elite + K-2/K-3 2024-2026 scanned/imggallery/no-dest).
Applies BOTH `parse_text_upgraded()` AND J-0's `parse_mineru_html_tables()` (MOE Table-1/2 HTML table parser)!

Stages:
  --stage submit --scope [k0_priority|k23|all]   Upload real %PDF files to MinerU v4 VLM (<=40/batch, 65s pacing)
  --stage harvest --wait-seconds 420             Poll, download markdowns, parse with upgraded + HTML-table parser
  --stage merge                                  Merge verified results into Master Panel & VOC 2024-2025
"""
from __future__ import annotations

import argparse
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

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_j0_mineru_i2_html_table_rescue import parse_mineru_html_tables
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_k" / "k4_mineru"
BATCHES_JSON = OUT_DIR / "k4_batches.json"
RESULTS_JSONL = OUT_DIR / "k4_results.jsonl"
MINERU_BASE = "https://mineru.net/api/v4"


def _hdrs() -> dict[str, str]:
    tok = os.environ.get("MINERU_API_KEY", "").strip()
    if not tok:
        raise RuntimeError("MINERU_API_KEY not set")
    return {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}


def _gather_candidates(scope: str) -> list[tuple[str, dict[str, Any], pathlib.Path]]:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8")) if BATCHES_JSON.exists() else []
    already_did = {it["data_id"] for b in batches for it in b.get("items", [])}
    seen_sha = {it.get("sha256", "") for b in batches for it in b.get("items", []) if it.get("sha256")}

    cands: list[tuple[str, dict[str, Any], pathlib.Path]] = []

    def try_add(tag: str, r: dict[str, Any], rel_pdf: str):
        lp = ROOT / rel_pdf
        if not rel_pdf or not lp.exists() or lp.stat().st_size < 5000 or lp.stat().st_size > 180 * 1024 * 1024:
            return
        if lp.read_bytes()[:4] != b"%PDF":
            return
        sha = str(r.get("sha256") or "")
        if not sha or sha in seen_sha:
            return
        did = f"{tag}_{sha[:12]}_{int(r['cohort_year'])}"
        if did in already_did:
            return
        seen_sha.add(sha)
        already_did.add(did)
        cands.append((did, {
            "data_id": did,
            "tag": tag,
            "group": r["group"],
            "uni_name_cn": r["uni_name_cn"],
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "cohort_year": int(r["cohort_year"]),
            "source_url": r.get("source_url", ""),
            "sha256": sha,
            "local_archive": rel_pdf,
            "raw_bytes": lp.stat().st_size,
            "via": r.get("via", tag),
        }, lp))

    if scope in ("k0_priority", "all"):
        k0p = ROOT / "data/campaign_k/k0/k0_mineru_queue.json"
        if k0p.exists():
            for r in json.loads(k0p.read_text(encoding="utf-8")):
                if scope == "all" or r.get("status") == "scanned" or int(r["cohort_year"]) >= 2024:
                    try_add("k0", r, r.get("local_pdf", ""))
        k1p = ROOT / "data/campaign_k/k1/k1_fetched.jsonl"
        if k1p.exists():
            for ln in k1p.read_text(encoding="utf-8").splitlines():
                if not ln.strip():
                    continue
                r = json.loads(ln)
                if r.get("status") in ("pdf_scanned", "pdf_no_dest", "pdf_imggallery"):
                    try_add("k1", r, r.get("local_archive", ""))

    if scope in ("k23", "all"):
        for tag, rel in [
            ("k23", "data/campaign_k/k23/k23_fetched.jsonl"),
            ("k6", "data/campaign_k/k6_dxsbb_edu/k6_fetched.jsonl"),
            ("k7", "data/campaign_k/k7_wildcard/k7_fetched.jsonl"),
        ]:
            jp = ROOT / rel
            if jp.exists():
                for ln in jp.read_text(encoding="utf-8").splitlines():
                    if not ln.strip():
                        continue
                    r = json.loads(ln)
                    if r.get("status") in ("pdf_scanned", "pdf_no_dest", "pdf_imggallery"):
                        try_add(tag, r, r.get("local_archive", ""))

    return cands


def stage_submit(scope: str) -> int:
    cands = _gather_candidates(scope)
    print(f"[K-4 MINERU SUBMIT scope={scope}] Candidates={len(cands)}", flush=True)
    if not cands:
        return 0
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8")) if BATCHES_JSON.exists() else []
    hdrs = _hdrs()

    for i in range(0, len(cands), 40):
        chunk = cands[i : i + 40]
        if i > 0:
            time.sleep(65)
        files_payload = [{"name": lp.name, "data_id": did} for did, _, lp in chunk]
        resp = requests.post(
            f"{MINERU_BASE}/file-urls/batch",
            headers=hdrs,
            json={"enable_formula": True, "enable_table": True, "model_version": "vlm", "files": files_payload},
            timeout=30,
        ).json()
        if resp.get("code") != 0:
            print(f"  [K-4 MINERU ERROR] {resp}", flush=True)
            break
        bid = resp["data"]["batch_id"]
        furls = resp["data"]["file_urls"]
        items = []
        ok_up = 0
        for (did, meta, lp), put_u in zip(chunk, furls):
            try:
                with lp.open("rb") as fobj:
                    pr = requests.put(put_u, data=fobj, timeout=180)
                if pr.status_code in (200, 201):
                    ok_up += 1
                    items.append(meta)
            except Exception as e:
                print(f"    PUT fail {lp.name}: {e}", flush=True)
        batches.append({"batch_id": bid, "scope": scope, "submitted_at": time.time(), "closed": False, "items": items})
        BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"  [K-4 MINERU] batch={bid} uploaded={ok_up}/{len(chunk)}", flush=True)
    return 0


def stage_harvest(wait_seconds: int) -> int:
    if not BATCHES_JSON.exists():
        print("[K-4 HARVEST] No batches JSON", flush=True)
        return 0
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
    hdrs = _hdrs()
    done_dids = set()
    if RESULTS_JSONL.exists():
        for ln in RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_dids.add(json.loads(ln)["data_id"])

    deadline = time.time() + wait_seconds
    while True:
        any_open = False
        for b in batches:
            if b.get("closed"):
                continue
            bid = b["batch_id"]
            item_map = {it["data_id"]: it for it in b["items"]}
            try:
                resp = requests.get(f"{MINERU_BASE}/extract-results/batch/{bid}", headers=hdrs, timeout=30).json()
            except Exception as e:
                print(f"  [K-4 HARVEST] poll err {bid}: {e}", flush=True)
                any_open = True
                continue
            res_list = resp.get("data", {}).get("extract_result", [])
            st_cnt = Counter(x.get("state") for x in res_list)
            new_ready = 0
            with RESULTS_JSONL.open("a", encoding="utf-8") as fh:
                for x in res_list:
                    did = x.get("data_id")
                    if not did or did in done_dids or did not in item_map:
                        continue
                    if x.get("state") == "done" and x.get("full_zip_url"):
                        it = item_map[did]
                        try:
                            zr = requests.get(x["full_zip_url"], timeout=90)
                            md = ""
                            with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                                for nm in zf.namelist():
                                    if nm.endswith(".md"):
                                        md = zf.read(nm).decode("utf-8", errors="ignore")
                                        break
                            is_ug = it["group"] == "UG"
                            m, snip = parse_text_upgraded(md, int(it["cohort_year"]), is_ug)
                            # Fallback to J-0 HTML table MOE scorecard parser!
                            if m.get("dest_rate") is None and md:
                                tbl = parse_mineru_html_tables(md)
                                if tbl.get("status", "").startswith("ok_table_") and tbl.get("dest_rate") is not None:
                                    m["dest_rate"] = tbl["dest_rate"]
                                    if tbl.get("total_graduates") and not m.get("total_graduates"):
                                        m["total_graduates"] = tbl["total_graduates"]
                                    snip = tbl.get("snip", snip)
                            out_rec = {
                                **it,
                                "mineru_state": "done",
                                "md_len": len(md),
                                "metrics": m,
                                "audit_snippet": snip,
                                "status": "mineru_ok" if m.get("dest_rate") is not None else "mineru_no_dest",
                            }
                            fh.write(json.dumps(out_rec, ensure_ascii=False) + "\n")
                            fh.flush()
                            done_dids.add(did)
                            new_ready += 1
                        except Exception as e:
                            print(f"    zip err {did}: {e}", flush=True)
                    elif x.get("state") == "failed":
                        it = item_map[did]
                        fh.write(json.dumps({**it, "mineru_state": "failed", "status": "mineru_failed", "metrics": {}}, ensure_ascii=False) + "\n")
                        fh.flush()
                        done_dids.add(did)
            pending = st_cnt.get("pending", 0) + st_cnt.get("running", 0) + st_cnt.get("waiting-file", 0) + st_cnt.get("converting", 0)
            print(f"  [K-4 HARVEST] batch {bid}: {dict(st_cnt)} | new_ready={new_ready}", flush=True)
            if pending == 0:
                b["closed"] = True
            else:
                any_open = True
        BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        if not any_open or time.time() >= deadline:
            break
        time.sleep(25)
    return 0


def stage_merge() -> int:
    if not RESULTS_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    added = upgraded = enriched = 0

    for ln in RESULTS_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") != "mineru_ok":
            continue
        m = o.get("metrics") or {}
        dr = m.get("dest_rate")
        if dr is None:
            continue
        fv = float(dr) / 100.0 if float(dr) > 1.0 else float(dr)
        if not (0.50 <= fv <= 1.0):
            continue
        uni = o["uni_name_cn"].strip()
        yr = int(o["cohort_year"])
        mth = f"{'undergrad' if o['group']=='UG' else 'vocational'}_campaign_k4_mineru_vlm"

        clean_m = {}
        for k, v in m.items():
            if v is None:
                continue
            if k in RATE_COLS:
                rv = float(v) / 100.0 if float(v) > 1.0 else float(v)
                if 0.0 <= rv <= 1.0:
                    clean_m[k] = round(rv, 4)
            else:
                clean_m[k] = v
        clean_m["dest_rate"] = round(fv, 4)

        ex_row = by_key.get((uni, yr))
        if ex_row is not None:
            if is_t1(ex_row.get("extraction_method", "")) and ex_row.get("dest_rate") is not None:
                continue
            was_t2 = not is_t1(ex_row.get("extraction_method", ""))
            for k, v in clean_m.items():
                if k == "dest_rate" or ex_row.get(k) is None or was_t2:
                    ex_row[k] = v
            if was_t2 or not ex_row.get("source_url"):
                ex_row["source_url"] = o.get("source_url", "")
            if was_t2 or not ex_row.get("sha256"):
                ex_row["sha256"] = o.get("sha256", "")
            if was_t2 or not ex_row.get("local_archive"):
                ex_row["local_archive"] = o.get("local_archive", "")
            if was_t2:
                ex_row["extraction_method"] = mth
                upgraded += 1
            else:
                enriched += 1
            ex_row["audit_note"] = f"campaign_k4_mineru | {o.get('via','')} | {o.get('audit_snippet','')[:60]}"
        else:
            by_key[(uni, yr)] = {
                "uni_name_cn": uni,
                "uni_tier": o["uni_tier"],
                "province": o["province"],
                "cohort_year": yr,
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": o.get("local_archive", ""),
                "raw_format": "pdf",
                "raw_bytes": o.get("raw_bytes"),
                "extraction_method": mth,
                "audit_note": f"campaign_k4_mineru_new | {o.get('via','')}",
                **clean_m,
            }
            added += 1

    out_rows = sorted(by_key.values(), key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_df = df[df["uni_tier"].astype(str).str.startswith("Vocational_College") & df["cohort_year"].isin([2024, 2025]) & df["extraction_method"].map(is_t1)].copy()
    voc_df.to_parquet(VOC_PQ, index=False)
    voc_df.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
    print(f"[K-4 MERGE DONE] added={added} | upgraded_T2={upgraded} | enriched_T1={enriched} | Master={len(df)} | VOC_2425={len(voc_df)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["submit", "harvest", "merge"])
    ap.add_argument("--scope", default="all", choices=["k0_priority", "k23", "all"])
    ap.add_argument("--wait-seconds", type=int, default=420)
    args = ap.parse_args()
    if args.stage == "submit":
        return stage_submit(args.scope)
    if args.stage == "harvest":
        return stage_harvest(args.wait_seconds)
    return stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
