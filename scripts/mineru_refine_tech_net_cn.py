#!/usr/bin/env python3
"""
mineru_refine_tech_net_cn.py
============================
Ultra-fast MinerU Official v4 Direct URL Batch API (`https://mineru.net/api/v4/extract/task/batch`)
refinement pipeline for the 2011-2023 `tech.net.cn` MOE Vocational Quality Annual Report archive.

Zero local PDF download/re-upload overhead: submits up to 80 official `tech.net.cn` PDF URLs per
cloud batch with surgical `page_ranges` (including negative reverse ranges `-8--1` supported natively
by MinerU v4!) using `model_version="vlm"`, polls batch status, fetches only `full.md` from each
completed `full_zip_url`, converts HTML tables cleanly to line-aligned text, and injects into yearly
fulltext Parquets for uniform v2 metric extraction.

Targets (in strict priority order):
  - Priority 1 (~192 PDFs): ALL scanned PDFs across 2012-2023
    (`scanned_deferred`, `rapidocr_front_back`, `rapidocr_6p`).
  - Priority 2 (~860 PDFs): ALL 2018-2023 native-text school PDFs still missing
    `dest_rate` (primarily PDFs whose `表 1 人才培养质量计分卡` is an embedded image!).
  - Priority 3 (optional, `--include-p3`, ~829 PDFs): 2012-2017 native-text school
    PDFs still missing `dest_rate`.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import io
import json
import os
import re
import sys
import time
import zipfile
from pathlib import Path
from typing import Any

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from harvest_tech_net_cn_all import ALL_YEARS, OUT_DIR, STATE_DIR, YEARLY_DIR  # noqa: E402
from postprocess_tech_net_cn import extract_vocational_metrics_v2  # noqa: E402

MINERU_JSONL = STATE_DIR / "mineru_refined_results.jsonl"
MASTER_PQ = OUT_DIR / "tech_net_cn_all_2011_2023_metrics.parquet"
MINERU_V4_BATCH_POST = "https://mineru.net/api/v4/extract/task/batch"
MINERU_V4_BATCH_GET = "https://mineru.net/api/v4/extract-results/batch/{batch_id}"


def mineru_md_to_clean_lines(md: str) -> str:
    """Converts MinerU HTML tables & Markdown into clean single-row-per-line text for exact regex parsing."""
    if not md:
        return ""
    txt = md
    txt = re.sub(r"</tr\s*>", "\n", txt, flags=re.I)
    txt = re.sub(r"</t[dh]\s*>", "  ", txt, flags=re.I)
    txt = re.sub(r"<br\s*/?>", " ", txt, flags=re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = re.sub(r"[|*#`>]", " ", txt)
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in txt.splitlines()]
    return "\n".join(ln for ln in lines if ln)


def _locate_scorecard_pages(full_text: str) -> str | None:
    """Uses form-feed `\\x0c` offsets in pdftotext output to pinpoint exact 1-based page range of `计分卡`."""
    if not full_text or "计分卡" not in full_text:
        return None
    pages = full_text.split("\x0c")
    n_pages = len(pages)
    if n_pages < 3:
        return None
    hit_p = None
    for idx in range(n_pages - 1, -1, -1):
        if "计分卡" in pages[idx]:
            hit_p = idx + 1  # 1-based PDF page index
            break
    if hit_p is None:
        return None
    p_lo = max(1, hit_p)
    p_hi = min(n_pages, hit_p + 2)
    return f"{p_lo}-{p_hi}"


def build_target_queue(include_p2_2018_2023: bool = True, include_p3_2012_2017: bool = False) -> list[dict[str, Any]]:
    """Builds prioritized list of target reports to refine via MinerU v4 Cloud URL Batch API."""
    df = pd.read_parquet(MASTER_PQ)
    ok = df[df["status"] == "ok"].copy()

    page_hints: dict[tuple[int, str], str] = {}
    if include_p2_2018_2023:
        for yr in [2023, 2022, 2021, 2020, 2019, 2018]:
            t_path = YEARLY_DIR / f"tech_net_cn_fulltext_{yr}.parquet"
            if not t_path.exists():
                continue
            t_df = pd.read_parquet(t_path, columns=["art_id", "full_text"])
            m_yr = ok[(ok["index_year"] == yr) & (ok["extraction_mode"] == "pdftotext") & (ok["dest_rate"].isna())]
            need_ids = set(m_yr["art_id"].astype(str).tolist())
            if not need_ids:
                continue
            sub_t = t_df[t_df["art_id"].astype(str).isin(need_ids)]
            for _, row in sub_t.iterrows():
                hint = _locate_scorecard_pages(row["full_text"] if isinstance(row["full_text"], str) else "")
                if hint:
                    page_hints[(yr, str(row["art_id"]))] = hint

    targets: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    def add_row(rec: dict[str, Any], prio: int, page_spec: str, reason: str) -> None:
        key = f"{int(rec['index_year'])}__{rec['art_id']}"
        if key in seen_keys:
            return
        seen_keys.add(key)
        targets.append({
            "key": key,
            "priority": prio,
            "reason": reason,
            "index_year": int(rec["index_year"]),
            "region": str(rec["region"]),
            "report_type": str(rec["report_type"]),
            "school_name": str(rec["school_name"]),
            "art_id": str(rec["art_id"]),
            "pdf_url": str(rec["pdf_url"]),
            "pdf_filename": str(rec.get("pdf_filename") or ""),
            "old_mode": str(rec.get("extraction_mode") or ""),
            "pages": page_spec,
        })

    # Priority 1: ALL scanned PDFs across 2012-2023 (descending year)
    sc = ok[ok["extraction_mode"].isin(["scanned_deferred", "rapidocr_front_back", "rapidocr_6p"])].sort_values(
        ["index_year", "school_name"], ascending=[False, True]
    )
    for rec in sc.to_dict(orient="records"):
        yr = int(rec["index_year"])
        pgs = "1-5,-8--1" if yr >= 2018 else "2-8,-3--1"
        add_row(rec, 1, pgs, f"scanned_{rec['extraction_mode']}")

    # Priority 2: ALL 2018-2023 native-text school PDFs missing dest_rate (image scorecards & complex tables)
    if include_p2_2018_2023:
        p2 = ok[
            (ok["index_year"] >= 2018)
            & (ok["report_type"] == "school")
            & (ok["extraction_mode"] == "pdftotext")
            & (ok["dest_rate"].isna())
        ].sort_values(["index_year", "has_scorecard", "school_name"], ascending=[False, False, True])
        for rec in p2.to_dict(orient="records"):
            yr = int(rec["index_year"])
            aid = str(rec["art_id"])
            hint = page_hints.get((yr, aid))
            if hint:
                pgs = f"{hint},1-3"
                reason = "image_scorecard_pinpointed"
            else:
                pgs = "1-5,-7--1"
                reason = "complex_table_no_dest"
            add_row(rec, 2, pgs, reason)

    # Priority 3 (optional): 2012-2017 native-text school PDFs missing dest_rate
    if include_p3_2012_2017:
        p3 = ok[
            (ok["index_year"] < 2018)
            & (ok["index_year"] >= 2012)
            & (ok["report_type"] == "school")
            & (ok["extraction_mode"] == "pdftotext")
            & (ok["dest_rate"].isna())
        ].sort_values(["index_year", "school_name"], ascending=[False, True])
        for rec in p3.to_dict(orient="records"):
            add_row(rec, 3, "2-8,-4--1", "historical_complex_table")

    return targets


PENDING_BATCHES_JSON = STATE_DIR / "mineru_pending_batches.json"


def build_scorecard_queue() -> list[dict[str, Any]]:
    """Builds laser-guided 2-page queue for ALL 2018-2023 has_scorecard==1 PDFs missing dest_rate/graduates/monthly_income (2023->2018 desc)."""
    df = pd.read_parquet(MASTER_PQ)
    ok = df[(df["status"] == "ok") & (df["report_type"] == "school") & (df["index_year"] >= 2018) & (df["has_scorecard"] == 1)].copy()
    need = ok[ok["dest_rate"].isna() | ok["total_graduates"].isna() | ok["monthly_income_rmb"].isna()].copy()
    need["miss_dest"] = need["dest_rate"].isna().astype(int)
    # Prioritize 2023 -> 2022 -> 2021 -> 2020 -> 2019 -> 2018 (highest empirical value first!)
    need = need.sort_values(["index_year", "miss_dest", "school_name"], ascending=[False, False, True])

    page_hints: dict[tuple[int, str], str] = {}
    for yr in [2023, 2022, 2021, 2020, 2019, 2018]:
        t_path = YEARLY_DIR / f"tech_net_cn_fulltext_{yr}.parquet"
        if not t_path.exists():
            continue
        need_ids = set(need[need["index_year"] == yr]["art_id"].astype(str).tolist())
        if not need_ids:
            continue
        t_df = pd.read_parquet(t_path, columns=["art_id", "full_text"])
        sub_t = t_df[t_df["art_id"].astype(str).isin(need_ids)]
        for _, row in sub_t.iterrows():
            txt = row["full_text"] if isinstance(row["full_text"], str) else ""
            pages = txt.split("\x0c")
            hit_p = None
            for idx in range(len(pages) - 1, -1, -1):
                if "计分卡" in pages[idx]:
                    hit_p = idx + 1
                    break
            if hit_p is not None and len(pages) >= 3:
                p_hi = min(len(pages), hit_p + 1)
                page_hints[(yr, str(row["art_id"]))] = f"{hit_p}-{p_hi}"

    targets: list[dict[str, Any]] = []
    seen: set[str] = set()
    for rec in need.to_dict(orient="records"):
        yr = int(rec["index_year"])
        aid = str(rec["art_id"])
        key = f"{yr}__{aid}"
        if key in seen:
            continue
        seen.add(key)
        pgs = page_hints.get((yr, aid), "-7--1")
        targets.append({
            "key": key,
            "priority": 1 if pd.isna(rec["dest_rate"]) else 2,
            "reason": "scorecard_image_2p",
            "index_year": yr,
            "region": str(rec["region"]),
            "report_type": "school",
            "school_name": str(rec["school_name"]),
            "art_id": aid,
            "pdf_url": str(rec["pdf_url"]),
            "pdf_filename": str(rec.get("pdf_filename") or ""),
            "old_mode": str(rec.get("extraction_mode") or ""),
            "pages": pgs,
        })
    return targets


def _fetch_full_md_from_zip(zip_url: str) -> str:
    """Downloads MinerU output zip in memory and extracts only `full.md`."""
    for att in range(3):
        try:
            r = requests.get(zip_url, timeout=(10, 45))
            if r.status_code == 200 and len(r.content) > 100:
                with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
                    for nm in zf.namelist():
                        if nm.endswith("full.md"):
                            return zf.read(nm).decode("utf-8", errors="ignore")
        except Exception:
            time.sleep(1.5 * (att + 1))
    return ""


def _harvest_pending_batches(
    pending: dict[str, dict[str, Any]],
    target_by_key: dict[str, dict[str, Any]],
    done_ok_keys: set[str],
    v4_failed_keys: set[str],
    hdr: dict[str, str],
    fout: Any,
) -> dict[str, int]:
    """Polls all open MinerU v4 batch_ids once, harvests any newly completed items, and retires finished/expired batches."""
    stats = {"ok": 0, "fail": 0, "dest": 0, "grads": 0, "inc": 0, "still_open": 0}
    now = time.time()
    to_remove: list[str] = []

    for bid, bmeta in list(pending.items()):
        poll_url = MINERU_V4_BATCH_GET.format(batch_id=bid)
        try:
            rp = requests.get(poll_url, headers=hdr, timeout=25)
            jp = rp.json()
            if jp.get("code") != 0:
                stats["still_open"] += 1
                continue
        except Exception:
            stats["still_open"] += 1
            continue

        items = jp.get("data", {}).get("extract_result", [])
        done_zips: list[tuple[str, str]] = []
        n_unfinished = 0
        for x in items:
            did = x.get("data_id")
            st = x.get("state")
            if not did or did in done_ok_keys or did in v4_failed_keys:
                continue
            if st == "done" and x.get("full_zip_url"):
                done_zips.append((did, x["full_zip_url"]))
            elif st == "failed":
                it = target_by_key.get(did) or (bmeta.get("items") or {}).get(did) or {"key": did, "index_year": int(did.split("__")[0]) if "__" in did else 2023, "art_id": did.split("__")[-1]}
                rec = {**it, "mineru_status": "v4_failed", "batch_id": bid, "mineru_err": str(x.get("err_msg") or "")[:200], "clean_text": "", "md_chars": 0}
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                v4_failed_keys.add(did)
                stats["fail"] += 1
            else:
                n_unfinished += 1

        if done_zips:
            with ThreadPoolExecutor(max_workers=16) as dl_pool:
                futs = {dl_pool.submit(_fetch_full_md_from_zip, zurl): did for did, zurl in done_zips}
                for fut, did in futs.items():
                    md_txt = fut.result()
                    if not md_txt:
                        n_unfinished += 1
                        continue
                    it = target_by_key.get(did) or (bmeta.get("items") or {}).get(did) or {"key": did, "index_year": int(did.split("__")[0]) if "__" in did else 2023, "art_id": did.split("__")[-1]}
                    clean_txt = mineru_md_to_clean_lines(md_txt)
                    m = extract_vocational_metrics_v2(clean_txt, int(it["index_year"]))
                    rec = {
                        **it,
                        "mineru_status": "ok",
                        "batch_id": bid,
                        "clean_text": clean_txt,
                        "md_chars": len(md_txt),
                        "dest_rate_hit": m.get("dest_rate"),
                        "grads_hit": m.get("total_graduates"),
                        "income_hit": m.get("monthly_income_rmb"),
                    }
                    fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    done_ok_keys.add(did)
                    stats["ok"] += 1
                    if m.get("dest_rate") is not None:
                        stats["dest"] += 1
                    if m.get("total_graduates") is not None:
                        stats["grads"] += 1
                    if m.get("monthly_income_rmb") is not None:
                        stats["inc"] += 1
            fout.flush()

        age_s = now - float(bmeta.get("submitted_at", now))
        if n_unfinished == 0 and len(items) > 0:
            to_remove.append(bid)
        elif age_s > 2400:
            # Retire stale >40min batch cleanly
            to_remove.append(bid)
        else:
            stats["still_open"] += 1

    for bid in to_remove:
        pending.pop(bid, None)
    return stats


def stage_parse(batch_size: int = 45, max_runtime: int = 420, include_p3: bool = False, mode: str = "scorecards") -> dict[str, Any]:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("MINERU_API_KEY environment variable is not set!")
    hdr = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}

    done_ok_keys: set[str] = set()
    v4_failed_keys: set[str] = set()
    if MINERU_JSONL.exists():
        for ln in MINERU_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                try:
                    o = json.loads(ln)
                    if o.get("mineru_status") == "ok":
                        done_ok_keys.add(o["key"])
                    elif o.get("mineru_status") == "v4_failed":
                        v4_failed_keys.add(o["key"])
                except Exception:
                    pass

    pending: dict[str, dict[str, Any]] = json.loads(PENDING_BATCHES_JSON.read_text(encoding="utf-8")) if PENDING_BATCHES_JSON.exists() else {}

    if mode == "scorecards":
        targets = build_scorecard_queue()
    else:
        targets = build_target_queue(include_p2_2018_2023=True, include_p3_2012_2017=include_p3)
    target_by_key = {t["key"]: t for t in targets}

    # Avoid re-submitting keys already in an open pending batch
    in_flight_keys: set[str] = set()
    for bmeta in pending.values():
        in_flight_keys.update(bmeta.get("keys", []))

    skip_keys = done_ok_keys | v4_failed_keys | in_flight_keys
    todo = [t for t in targets if t["key"] not in skip_keys]
    print(
        f"[MinerU v4 Pipelined ({mode})] targets={len(targets)} | done_ok_all={len(done_ok_keys)} | "
        f"open_batches={len(pending)} ({len(in_flight_keys)} keys) | todo_submit={len(todo)}",
        flush=True,
    )

    t0 = time.time()
    tot_submitted = 0
    tot_ok = 0
    tot_dest = 0
    tot_grads = 0
    tot_inc = 0
    idx = 0
    last_submit_t = 0.0

    def save_pending() -> None:
        tmp = PENDING_BATCHES_JSON.with_suffix(".tmp")
        tmp.write_text(json.dumps(pending, ensure_ascii=False), encoding="utf-8")
        tmp.replace(PENDING_BATCHES_JSON)

    with MINERU_JSONL.open("a", encoding="utf-8") as fout:
        # Initial harvest of any already-open batches from previous wave
        if pending:
            st = _harvest_pending_batches(pending, target_by_key, done_ok_keys, v4_failed_keys, hdr, fout)
            tot_ok += st["ok"]; tot_dest += st["dest"]; tot_grads += st["grads"]; tot_inc += st["inc"]
            save_pending()
            print(f"  [Initial Harvest] +ok={st['ok']} (dest={st['dest']} grads={st['grads']} inc={st['inc']}) | open_batches={st['still_open']}", flush=True)

        # Pipelined loop: submit up to 45 URLs every 64s while harvesting ALL open batches every 15s!
        while time.time() - t0 < max_runtime:
            can_submit = (idx < len(todo)) and (len(pending) < 18) and ((last_submit_t == 0.0) or (time.time() - last_submit_t >= 64.0))
            if can_submit:
                batch = todo[idx : idx + batch_size]
                payload = {
                    "files": [{"url": it["pdf_url"], "data_id": it["key"], "page_ranges": it["pages"]} for it in batch],
                    "model_version": "vlm",
                }
                bid = None
                for att in range(3):
                    try:
                        r = requests.post(MINERU_V4_BATCH_POST, headers=hdr, json=payload, timeout=30)
                        if r.status_code == 429:
                            print(f"  [429 rate-limit] sleeping 20s...", flush=True)
                            time.sleep(20)
                            continue
                        j = r.json()
                        if r.status_code == 200 and j.get("code") == 0:
                            bid = j["data"]["batch_id"]
                            break
                        print(f"  [Submit err] HTTP {r.status_code} {str(j)[:160]}", flush=True)
                    except Exception as exc:
                        print(f"  [Submit exc] {exc}", flush=True)
                    time.sleep(4)
                if bid:
                    idx += len(batch)
                    tot_submitted += len(batch)
                    last_submit_t = time.time()
                    pending[bid] = {
                        "submitted_at": last_submit_t,
                        "keys": [it["key"] for it in batch],
                        "label": f"{batch[0]['index_year']} {batch[0]['school_name'][:14]}",
                    }
                    save_pending()
                    print(
                        f"  [Submitted +{len(batch)}] bid={bid[:8]}.. ({batch[0]['index_year']} {batch[0]['school_name'][:14]} pg={batch[0]['pages']}) | "
                        f"open={len(pending)} | rem_todo={len(todo)-idx} | {time.time()-t0:.0f}s",
                        flush=True,
                    )
                else:
                    last_submit_t = time.time()

            # Sleep 15s and harvest all open batches
            if pending:
                time.sleep(15)
                st = _harvest_pending_batches(pending, target_by_key, done_ok_keys, v4_failed_keys, hdr, fout)
                tot_ok += st["ok"]; tot_dest += st["dest"]; tot_grads += st["grads"]; tot_inc += st["inc"]
                save_pending()
                if st["ok"] > 0 or st["fail"] > 0:
                    print(
                        f"  [Harvest {time.time()-t0:.0f}s] +ok={st['ok']} +fail={st['fail']} (dest=+{st['dest']} grads=+{st['grads']} inc=+{st['inc']}) | "
                        f"run_ok={tot_ok} | open={st['still_open']} | total_done_ok={len(done_ok_keys)}",
                        flush=True,
                    )
            elif idx >= len(todo):
                break
            else:
                time.sleep(5)

    status_tag = "COMPLETE" if (idx >= len(todo) and len(pending) == 0) else "CHECKPOINT"
    summary = {
        "status": status_tag,
        "submitted_this_run": tot_submitted,
        "harvested_ok_this_run": tot_ok,
        "dest_hits_this_run": tot_dest,
        "grads_hits_this_run": tot_grads,
        "income_hits_this_run": tot_inc,
        "open_batches_remaining": len(pending),
        "todo_remaining": len(todo) - idx,
        "total_done_ok": len(done_ok_keys),
        "elapsed_s": round(time.time() - t0, 1),
    }
    print(f"[MinerU v4 Pipelined Summary] {json.dumps(summary, ensure_ascii=False)}", flush=True)
    return summary


def stage_inject() -> dict[str, Any]:
    """Injects all MinerU parsed clean texts into yearly fulltext Parquets (preserving narrative text & adding Scorecard tables)."""
    if not MINERU_JSONL.exists():
        print("No mineru_refined_results.jsonl found!")
        return {}

    by_year: dict[int, dict[str, dict[str, Any]]] = {}
    total_ok = 0
    for ln in MINERU_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        rec = json.loads(ln)
        if rec.get("mineru_status") != "ok":
            continue
        ct = (rec.get("clean_text") or "").strip()
        if len(ct) < 40:
            continue
        yr = int(rec["index_year"])
        aid = str(rec["art_id"])
        by_year.setdefault(yr, {})[aid] = rec
        total_ok += 1

    injected_scanned = 0
    injected_tables = 0
    for yr in sorted(by_year.keys(), reverse=True):
        t_path = YEARLY_DIR / f"tech_net_cn_fulltext_{yr}.parquet"
        if not t_path.exists():
            continue
        t_df = pd.read_parquet(t_path)
        yr_map = by_year[yr]
        changed = False
        for idx_r, row in t_df.iterrows():
            aid = str(row["art_id"])
            if aid not in yr_map:
                continue
            m_rec = yr_map[aid]
            clean_txt = m_rec["clean_text"]
            old_mode = str(row.get("extraction_mode") or "")
            old_txt = str(row.get("full_text") or "")

            if old_mode in ("scanned_deferred", "rapidocr_front_back", "rapidocr_6p", "mineru_remote_ocr"):
                # Replace with high-fidelity MinerU VLM OCR text
                if ("计分卡" in clean_txt) or len(clean_txt) >= len(old_txt) * 0.4:
                    t_df.at[idx_r, "full_text"] = clean_txt
                    t_df.at[idx_r, "text_chars"] = len(clean_txt)
                    t_df.at[idx_r, "extraction_mode"] = "mineru_vlm_ocr"
                    injected_scanned += 1
                    changed = True
            else:
                # Native text PDF with embedded image Scorecard / complex table:
                # Append MinerU-parsed table section AT THE END so `compact.rfind('计分卡')` hits MinerU's structured table FIRST!
                marker = "\n\n=== MINERU_VLM_TABLE_REFINEMENT ===\n"
                base_txt = old_txt.split(marker)[0]
                merged_txt = base_txt + marker + clean_txt
                t_df.at[idx_r, "full_text"] = merged_txt
                t_df.at[idx_r, "text_chars"] = len(merged_txt)
                t_df.at[idx_r, "extraction_mode"] = "pdftotext+mineru_vlm"
                injected_tables += 1
                changed = True

        if changed:
            t_df.to_parquet(t_path, index=False, compression="zstd")
            print(f"  [Inject {yr}] updated fulltext Parquet ({len(yr_map)} MinerU VLM records)", flush=True)

    res = {"total_mineru_ok": total_ok, "injected_scanned": injected_scanned, "injected_tables": injected_tables}
    print(f"[Inject Summary] {json.dumps(res, ensure_ascii=False)}", flush=True)
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["parse", "inject"], required=True)
    ap.add_argument("--mode", choices=["scorecards", "legacy"], default="scorecards")
    ap.add_argument("--batch-size", type=int, default=45)
    ap.add_argument("--max-runtime", type=int, default=420)
    ap.add_argument("--include-p3", action="store_true", help="Also include 2012-2017 native-text PDFs missing dest_rate")
    args = ap.parse_args()

    if args.stage == "parse":
        stage_parse(batch_size=args.batch_size, max_runtime=args.max_runtime, include_p3=args.include_p3, mode=args.mode)
    elif args.stage == "inject":
        stage_inject()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
