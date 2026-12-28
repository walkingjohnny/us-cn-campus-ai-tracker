#!/usr/bin/env python3
"""
Campaign I-2: Historical Vocational 345 (326 tech_net_cn_official_pdf + 19 tech_net_cn_official_ocr)
Missing dest_rate Precision Refinement Pipeline.
  --stage local_pass      Download all 345 tech.net.cn PDFs locally and run upgraded CJK-despace +
                          extract_voc_scorecard_ratio + extract_precision_dest_rate first (zero API cost).
  --stage mineru_submit   Submit ALL remaining scanned / no_dest PDFs to MinerU v4 Cloud VLM
                          (model_version="vlm", is_ocr=True, <=40/batch, 65s pacing).
  --stage mineru_harvest  Poll & download completed MinerU v4 VLM markdown zips with LaTeX unwrapping.
  --stage merge           Cleanly merge all Stage 1 (local) + Stage 3 (MinerU VLM) verified dest_rate
                          and structural fields into Master Panel.
"""
from __future__ import annotations

import argparse
import concurrent.futures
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
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf
from campaign_h0_mineru_latex_reparse import parse_clean_md
from campaign_h2_historical_url_rescue import parse_pdf_upgraded
from rescue_campaign_f_pending_local import RATE_COLS

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"

I_DIR = ROOT / "data" / "campaign_i" / "voc345"
PDF_DIR = I_DIR / "pdfs"
LOCAL_JSONL = I_DIR / "voc345_local_pass.jsonl"
BATCHES_JSON = I_DIR / "voc345_mineru_batches.json"
MINERU_JSONL = I_DIR / "voc345_mineru_results.jsonl"

MINERU_API_BASE = "https://mineru.net/api/v4"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"


def _download_and_parse_one(r: dict[str, Any]) -> dict[str, Any]:
    uni = r["uni_name_cn"].strip()
    yr = int(r["cohort_year"])
    url = (r.get("source_url") or "").strip()
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    rec = {
        "uni_name_cn": uni,
        "cohort_year": yr,
        "source_url": url,
        "old_method": r.get("extraction_method", ""),
        "status": "init",
        "sha256": "",
        "local_pdf": "",
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }
    st, out_p, sha = _stream_download_pdf(sess, url, "https://www.tech.net.cn/", PDF_DIR, uni, yr, timeout_s=65)
    if st != "ok" or out_p is None:
        rec["status"] = f"dl_{st}"
        return rec
    m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug=False)
    rec.update({
        "sha256": sha,
        "local_pdf": str(out_p.relative_to(ROOT)),
        "text_len": tlen,
        "metrics": m,
        "audit_snippet": snip,
        "status": "local_ok" if m.get("dest_rate") is not None else ("scanned" if tlen < 300 else "no_dest"),
    })
    return rec


def stage_local_pass() -> int:
    PDF_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    targets = [
        r for r in panel
        if "tech_net_cn" in (r.get("extraction_method") or "") and r.get("dest_rate") is None and (r.get("source_url") or "").startswith("http")
    ]
    done_keys = set()
    if LOCAL_JSONL.exists():
        for ln in LOCAL_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))
    todo = [r for r in targets if (r["uni_name_cn"].strip(), int(r["cohort_year"])) not in done_keys]
    print(f"[I-2 Local Pass] Total targets={len(targets)} | todo={len(todo)} (downloading & running upgraded pdftotext)...", flush=True)
    if not todo:
        return 0
    t0 = time.time()
    cnt = Counter()
    done = 0
    with open(LOCAL_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
            futs = [ex.submit(_download_and_parse_one, r) for r in todo]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    cnt[f"worker_{type(e).__name__}"] += 1
                    continue
                cnt[rec["status"]] += 1
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if done % 40 == 0 or done == len(todo):
                    fout.flush()
                    print(f"  [{done}/{len(todo)}] dt={time.time()-t0:.1f}s | {dict(cnt)}", flush=True)
    print(f"[I-2 Local Pass DONE in {time.time()-t0:.1f}s] {dict(cnt)}", flush=True)
    return 0


def stage_mineru_submit(max_batches: int = 12) -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        print("ERROR: MINERU_API_KEY not set", file=sys.stderr)
        return 1
    if not LOCAL_JSONL.exists():
        print("ERROR: Run --stage local_pass first!", file=sys.stderr)
        return 1

    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8")) if BATCHES_JSON.exists() else []
    already = {it["data_id"] for b in batches for it in b.get("items", [])}

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_dest = {(r["uni_name_cn"].strip(), int(r["cohort_year"])) for r in panel if r.get("dest_rate") is not None}

    rows = [json.loads(ln) for ln in LOCAL_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]
    # Prioritize true scanned PDFs first, then no_dest PDFs
    scanned_q = []
    nodest_q = []
    seen_k = set()
    for r in rows:
        st = r.get("status", "")
        if st not in ("scanned", "no_dest"):
            continue
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        if k in have_dest or k in seen_k:
            continue
        url = (r.get("source_url") or "").strip()
        if not url.startswith("http"):
            continue
        did = f"i2_{hashlib.md5((k[0] + '_' + str(k[1])).encode()).hexdigest()[:12]}"
        if did in already:
            continue
        seen_k.add(k)
        item = {
            "data_id": did,
            "url": url,
            "uni_name_cn": k[0],
            "cohort_year": k[1],
            "local_status": st,
            "sha256": r.get("sha256", ""),
        }
        if st == "scanned":
            scanned_q.append(item)
        else:
            nodest_q.append(item)

    queue = scanned_q + nodest_q
    print(f"[I-2 MinerU Submit] Queue={len(queue)} (scanned={len(scanned_q)}, no_dest={len(nodest_q)})...", flush=True)
    if not queue:
        return 0

    hdrs = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    submitted_now = 0
    for idx in range(0, len(queue), 40):
        if submitted_now >= max_batches:
            break
        chunk = queue[idx : idx + 40]
        payload = {"model_version": "vlm", "files": [{"url": it["url"], "data_id": it["data_id"], "is_ocr": True} for it in chunk]}
        ok_bid = None
        quota_hit = False
        for attempt in range(3):
            r = requests.post(f"{MINERU_API_BASE}/extract/task/batch", json=payload, headers=hdrs, timeout=30)
            try:
                js = r.json()
            except Exception:
                js = r.text[:200]
            bid = ((js.get("data") or {}).get("batch_id")) if isinstance(js, dict) else None
            if bid:
                ok_bid = bid
                break
            msg = str(js)
            if "quota" in msg.lower() or "limit" in msg.lower() or "exceed" in msg.lower() or "429" in msg:
                print(f"  [MinerU I-2] Quota/rate warning on attempt {attempt+1}: {msg[:160]}", flush=True)
                if "daily" in msg.lower() or "insufficient" in msg.lower():
                    quota_hit = True
                    break
            time.sleep(65)
        if ok_bid:
            batches.append({"batch_id": ok_bid, "submitted_at": time.time(), "closed": False, "items": chunk})
            BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
            submitted_now += 1
            print(f"  Submitted batch {submitted_now}: {ok_bid} ({len(chunk)} items)", flush=True)
            if idx + 40 < len(queue) and submitted_now < max_batches:
                time.sleep(65)
        else:
            print(f"  Stopping submission cleanly (quota_hit={quota_hit}) after {submitted_now} batches.", flush=True)
            break
    return 0


def stage_mineru_harvest(wait_seconds: int = 240) -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key or not BATCHES_JSON.exists():
        return 0
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
    done_ids = {json.loads(ln)["data_id"] for ln in MINERU_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()} if MINERU_JSONL.exists() else set()
    hdrs = {"Authorization": f"Bearer {api_key}"}

    deadline = time.time() + max(0, wait_seconds)
    while True:
        open_batches = [b for b in batches if not b.get("closed")]
        if not open_batches:
            print("[I-2 MinerU Harvest] All batches closed!", flush=True)
            break
        any_active = 0
        with open(MINERU_JSONL, "a", encoding="utf-8") as fout:
            for b in open_batches:
                bid = b["batch_id"]
                item_map = {it["data_id"]: it for it in b["items"]}
                try:
                    r = requests.get(f"{MINERU_API_BASE}/extract-results/batch/{bid}", headers=hdrs, timeout=30)
                    ex_list = ((r.json()).get("data") or {}).get("extract_result") or []
                except Exception as e:
                    print(f"  WARN poll {bid}: {e}", flush=True)
                    any_active += 1
                    continue
                st_cnt = Counter(x.get("state") for x in ex_list)
                new_done = [x for x in ex_list if x.get("state") == "done" and x.get("data_id") not in done_ids]
                print(f"  [MinerU I-2] batch {bid}: {dict(st_cnt)} | new_ready={len(new_done)}", flush=True)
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
                    yr = int(meta.get("cohort_year", 2022))
                    merged: dict[str, Any] = {}
                    snip = ""
                    if len(md_text) > 200:
                        merged, snip = parse_clean_md(md_text, yr, is_ug=False)
                    fout.write(json.dumps({
                        "data_id": did,
                        "uni_name_cn": meta.get("uni_name_cn", ""),
                        "cohort_year": yr,
                        "source_url": meta.get("url", ""),
                        "sha256": meta.get("sha256", ""),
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
                    print(f"  [MinerU I-2] CLOSED {bid}", flush=True)
        BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        if any_active == 0 or time.time() >= deadline:
            break
        time.sleep(30)
    return 0


def stage_merge() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    updates: dict[tuple[str, int], tuple[str, dict[str, Any]]] = {}
    if LOCAL_JSONL.exists():
        for ln in LOCAL_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            if r.get("status") == "local_ok":
                updates[(r["uni_name_cn"].strip(), int(r["cohort_year"]))] = ("tech_net_cn_official_pdf_i2_local", r.get("metrics") or {})
    if MINERU_JSONL.exists():
        for ln in MINERU_JSONL.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            m = r.get("metrics") or {}
            k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
            if m.get("dest_rate") is not None or k not in updates:
                updates[k] = ("tech_net_cn_official_mineru_vlm_i2", m)

    filled_dest = 0
    enriched = 0
    by_yr = Counter()
    by_src = Counter()
    for k, (tag, m) in updates.items():
        cur = by_key.get(k)
        if cur is None:
            continue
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
        # Guard dest_rate [0.55, 0.998)
        if clean_m.get("dest_rate") is not None and not (0.55 <= clean_m["dest_rate"] < 0.998):
            clean_m.pop("dest_rate", None)

        ch = False
        if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
            cur["dest_rate"] = clean_m["dest_rate"]
            cur["extraction_method"] = tag
            filled_dest += 1
            by_yr[k[1]] += 1
            by_src[tag] += 1
            ch = True
        for mk, mv in clean_m.items():
            if mv is not None and cur.get(mk) is None:
                cur[mk] = mv
                ch = True
        if ch:
            enriched += 1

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

    print(
        f"[I-2 Merge DONE]\n"
        f"  filled_dest_rate={filled_dest} | enriched_rows={enriched}\n"
        f"  by_source={dict(by_src)} | by_year={dict(sorted(by_yr.items()))}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["local_pass", "mineru_submit", "mineru_harvest", "merge"])
    ap.add_argument("--wait-seconds", type=int, default=240)
    ap.add_argument("--max-batches", type=int, default=12)
    args = ap.parse_args()
    if args.stage == "local_pass":
        return stage_local_pass()
    if args.stage == "mineru_submit":
        return stage_mineru_submit(args.max_batches)
    if args.stage == "mineru_harvest":
        return stage_mineru_harvest(args.wait_seconds)
    if args.stage == "merge":
        return stage_merge()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
