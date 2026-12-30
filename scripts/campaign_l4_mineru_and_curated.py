#!/usr/bin/env python3
"""
Campaign L-4: Curated 2024-2026 Direct Official URL Harvester + Unified MinerU VLM Consolidator
for ALL Campaign L scanned/image-gallery PDFs (L-0, L-2, L-3, curated).

Strict MinerU policy: `model_version="vlm"`, `<= 40` files/batch, `65s` inter-batch pacing,
verify `%PDF` magic bytes before upload, never double-submit already-processed SHA-256s.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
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
from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import parse_appendix15_layout
from campaign_l2_deep_homepage_click_crawl import fetch_l2_one
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_l" / "l4"
CURATED_JSONL = OUT_DIR / "l4_curated_fetched.jsonl"
BATCHES_JSON = OUT_DIR / "l4_mineru_batches.json"
MD_DIR = OUT_DIR / "mineru_md"
MERGED_JSONL = OUT_DIR / "l4_mineru_parsed.jsonl"

CURATED_TARGETS = [
    ("中国农业大学", 2024, "UG", "https://xxgk.cau.edu.cn/art/2025/7/24/art_16434_1076766.html"),
    ("上海交通大学", 2024, "UG", "https://gk.sjtu.edu.cn/Assets/userfiles/sys_eb538c1c-65ff-4e82-8e6a-a1ef01127fed/files/20241217/20241217100740133.pdf"),
    ("中国地质大学（武汉）", 2025, "UG", "https://xxgk.cug.edu.cn/info/1056/4979.htm"),
    ("中国地质大学（北京）", 2025, "UG", "https://jwc.cugb.edu.cn/zlpj/zlbg/"),
    ("华东理工大学", 2025, "UG", "https://shpg.ecust.edu.cn/2026/0813/c13989a192727/page.htm"),
    ("安徽信息工程学院", 2025, "UG", "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0"),
    ("昆明理工大学", 2025, "UG", "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf"),
    ("榆林学院", 2025, "UG", "https://fzghc.yulinu.edu.cn/info/1057/86470.htm"),
    ("浙江商业职业技术学院", 2024, "VOC", "https://www.zjcst.edu.cn/UploadFile/202501/202501060042493088.pdf"),
    ("湖南机电职业技术学院", 2025, "VOC", "https://www.hnjdzy.edu.cn/upload/files/2025/2/966b4f963355e643.pdf"),
    ("广东理工职业学院", 2025, "VOC", "https://jxzl.ougd.cn/gzjy/gdzyjyzlnb.htm"),
    ("承德护理职业学院", 2025, "VOC", "https://www.cdnvc.edu.cn/xxgk2/dwzwgk.htm"),
    ("陕西能源职业技术学院", 2025, "VOC", "http://www.snein.edu.cn/jxzlkzzx_new/jxzl/zlnb.htm"),
]


def stage_curated() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc = []

    added = upgraded = 0
    with CURATED_JSONL.open("w", encoding="utf-8") as fout:
        for uni, yr, grp, url in CURATED_TARGETS:
            key = (uni, yr)
            if key in by_key and is_t1(panel[by_key[key]].get("extraction_method", "")) and panel[by_key[key]].get("dest_rate") is not None:
                continue
            rinfo = reg.get(uni, {"uni_tier": "Regional_Applied_Public" if grp == "UG" else "Vocational_College_Public", "province": ""})
            res = fetch_l2_one({
                "group": grp,
                "uni_name_cn": uni,
                "uni_tier": rinfo.get("uni_tier", ""),
                "province": rinfo.get("province", ""),
                "cohort_year": yr,
                "url": url,
                "via": "l4_curated",
            })
            fout.write(json.dumps(res, ensure_ascii=False) + "\n")
            m = res.get("metrics") or {}
            print(f"  [CURATED] {uni} {yr} -> {res['status']} dest={m.get('dest_rate')} tlen={res.get('text_len')}", flush=True)
            if res["status"] in ("pdf_ok", "docx_ok", "html_ok") and m.get("dest_rate") is not None:
                method = f"{'undergrad' if grp == 'UG' else 'vocational'}_campaign_l4_curated_{res.get('raw_format','pdf')}"
                if key in by_key:
                    ex = panel[by_key[key]]
                    if not is_t1(ex.get("extraction_method", "")):
                        ex.update({
                            "extraction_method": method,
                            "source_url": res["source_url"],
                            "sha256": res["sha256"],
                            "local_archive": res["local_archive"],
                            "raw_format": res.get("raw_format", "pdf"),
                            "raw_bytes": res.get("raw_bytes", 0),
                            "audit_note": f"L4_curated: {str(res.get('audit_snippet',''))[:120]}",
                        })
                        for col, val in m.items():
                            if val is not None:
                                ex[col] = val
                        upgraded += 1
                else:
                    row = {
                        "uni_name_cn": uni,
                        "uni_tier": rinfo.get("uni_tier", ""),
                        "province": rinfo.get("province", ""),
                        "cohort_year": yr,
                        "source_url": res["source_url"],
                        "sha256": res["sha256"],
                        "local_archive": res["local_archive"],
                        "extraction_method": method,
                        "raw_format": res.get("raw_format", "pdf"),
                        "raw_bytes": res.get("raw_bytes", 0),
                        "audit_note": f"L4_curated: {str(res.get('audit_snippet',''))[:120]}",
                    }
                    for col, val in m.items():
                        if val is not None:
                            row[col] = val
                    panel.append(row)
                    by_key[key] = len(panel) - 1
                    added += 1
                if grp == "VOC" and yr in (2024, 2025) and key not in voc_keys:
                    voc_keys.add(key)
                    new_voc.append({
                        "uni_name_cn": uni,
                        "province": rinfo.get("province", ""),
                        "cohort_year": yr,
                        "dest_rate": m.get("dest_rate"),
                        "total_graduates": m.get("total_graduates"),
                        "monthly_income_rmb": m.get("monthly_income_rmb"),
                        "major_match_rate": m.get("major_match_rate"),
                        "employer_satisfaction": m.get("employer_satisfaction"),
                        "source_url": res["source_url"],
                        "sha256": res["sha256"],
                        "local_archive": res["local_archive"],
                        "extraction_method": method,
                    })

    if added + upgraded > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(f"[L-4 CURATED DONE] added={added} upgraded={upgraded} new_voc={len(new_voc)} Master={len(panel)}", flush=True)
    return 0


def _collect_mineru_candidates() -> list[dict[str, Any]]:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    already_sub_shas = set()
    for bf in (ROOT / "data/campaign_k/k4_mineru/k4_batches.json", BATCHES_JSON):
        if bf.exists():
            try:
                data = json.loads(bf.read_text(encoding="utf-8"))
                batches = data if isinstance(data, list) else data.get("batches", [])
                for b in batches:
                    for item in b.get("items", []):
                        if item.get("sha256"):
                            already_sub_shas.add(item["sha256"])
            except Exception:
                pass

    cands = []
    seen_keys = set()
    sources = [
        ROOT / "data/offline_ingest/offline_mineru_queue.json",
        ROOT / "data/campaign_ac/ac3_mineru_queue.json",
        ROOT / "data/campaign_ab/ab9_mineru_queue.json",
        ROOT / "data/campaign_aa/aa7_normalized_retry.json",
        ROOT / "data/campaign_aa/aa1/aa1_fetched.jsonl",
        ROOT / "data/campaign_aa/aa2/aa2_fetched.jsonl",
        ROOT / "data/campaign_aa/aa4/aa4_fetched.jsonl",
        ROOT / "data/campaign_aa/aa5/aa5_fetched.jsonl",
        ROOT / "data/campaign_aa/aa6/aa6_fetched.jsonl",
        ROOT / "data/campaign_z/z1/z1_unsubmitted_scanned.json",
        ROOT / "data/campaign_z/z2/z2_fetched.jsonl",
        ROOT / "data/campaign_z/z3/z3_fetched.jsonl",
        ROOT / "data/campaign_z/z4/z4_fetched.jsonl",
        ROOT / "data/campaign_z/z5/z5_fetched.jsonl",
        ROOT / "data/campaign_z/z6/z6_fetched.jsonl",
        ROOT / "data/campaign_z/z7/z7_fetched.jsonl",
        ROOT / "data/campaign_z/z8/z8_fetched.jsonl",
        ROOT / "data/campaign_y/y1/y1_fetched.jsonl",
        ROOT / "data/campaign_y/y2/y2_fetched.jsonl",
        ROOT / "data/campaign_y/y3/y3_fetched.jsonl",
        ROOT / "data/campaign_y/y4/y4_fetched.jsonl",
        ROOT / "data/campaign_y/y5/y5_fetched.jsonl",
        ROOT / "data/campaign_y/y6/y6_fetched.jsonl",
        ROOT / "data/campaign_y/y7/y7_fetched.jsonl",
        ROOT / "data/campaign_y/y8/y8_fetched.jsonl",
        ROOT / "data/campaign_x/x1/x1_fetched.jsonl",
        ROOT / "data/campaign_x/x2/x2_fetched.jsonl",
        ROOT / "data/campaign_x/x3/x3_fetched.jsonl",
        ROOT / "data/campaign_x/x4/x4_fetched.jsonl",
        ROOT / "data/campaign_v/v1/v1_fetched.jsonl",
        ROOT / "data/campaign_w/w1/w1_fetched.jsonl",
        ROOT / "data/campaign_r/r1/r1_fetched.jsonl",
        ROOT / "data/campaign_s/s1/s1_fetched.jsonl",
        ROOT / "data/campaign_s/s2/s2_fetched.jsonl",
        ROOT / "data/campaign_t/t1/t1_pw_fetched.jsonl",
        ROOT / "data/campaign_q/q1/q1_fetched.jsonl",
        ROOT / "data/campaign_q/q2/q2_fetched.jsonl",
        ROOT / "data/campaign_q/q3/q3_pw_fetched.jsonl",
        ROOT / "data/campaign_q/q4/q4_mineru_extra_queue.json",
        ROOT / "data/campaign_p/p1/p1_fetched.jsonl",
        ROOT / "data/campaign_o/o1/o1_cms_search_fetched.jsonl",
        ROOT / "data/campaign_n/n1/n1_fetched.jsonl",
        ROOT / "data/campaign_n/n1/n1_pw_fetched.jsonl",
        ROOT / "data/campaign_m/m2/m2_fetched.jsonl",
        ROOT / "data/campaign_l/l2/l2_fetched.jsonl",
        ROOT / "data/campaign_l/l3/l3_js_detail_fetched.jsonl",
        CURATED_JSONL,
    ]
    for lf in sources:
        if not lf.exists():
            continue
        raw_s = lf.read_text(encoding="utf-8", errors="ignore").strip()
        if not raw_s:
            continue
        if raw_s.startswith("["):
            try:
                objs = json.loads(raw_s)
                if not isinstance(objs, list):
                    objs = []
            except Exception:
                objs = []
        else:
            objs = []
            for ln in raw_s.splitlines():
                if ln.strip():
                    objs.append(json.loads(ln))
        for o in objs:
            if o.get("status") not in ("pdf_scanned", "pdf_imggallery"):
                continue
            la = o.get("local_archive") or o.get("pdf_path") or ""
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or fp.stat().st_size > 150_000_000:
                continue
            if fp.read_bytes()[:4] != b"%PDF":
                continue
            key = (o["uni_name_cn"], int(o["cohort_year"]))
            sha = o.get("sha256") or o.get("pdf_sha256") or ""
            if key in t1_dest or key in seen_keys or (sha and sha in already_sub_shas):
                continue
            seen_keys.add(key)
            cands.append({
                "group": o.get("group", "UG"),
                "uni_name_cn": o["uni_name_cn"],
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": int(o["cohort_year"]),
                "source_url": o.get("source_url") or o.get("pdf_url") or "",
                "sha256": sha,
                "local_archive": la,
                "filename": fp.name,
            })
    return cands


def stage_submit() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key:
        print("[L-4 SUBMIT] MINERU_API_KEY not set!")
        return 1
    cands = _collect_mineru_candidates()
    print(f"[L-4 SUBMIT] Found {len(cands)} new scanned/imggallery PDFs for MinerU VLM...", flush=True)
    if not cands:
        return 0

    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8")) if BATCHES_JSON.exists() else []
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}

    for start in range(0, len(cands), 40):
        chunk = cands[start : start + 40]
        if start > 0:
            time.sleep(65)
        payload = {
            "enable_formula": False,
            "enable_table": True,
            "language": "ch",
            "model_version": "vlm",
            "files": [{"name": it["filename"], "data_id": f"l4_{it['sha256'][:12] or idx}"} for idx, it in enumerate(chunk)],
        }
        r = requests.post("https://mineru.net/api/v4/file-urls/batch", headers=headers, json=payload, timeout=30)
        js = r.json()
        if js.get("code") != 0:
            print(f"  [L-4 SUBMIT ERR] {js}", flush=True)
            continue
        batch_id = js["data"]["batch_id"]
        urls = js["data"]["file_urls"]
        ok_items = []
        for it, up_u in zip(chunk, urls):
            fp = ROOT / it["local_archive"]
            try:
                ur = requests.put(up_u, data=fp.read_bytes(), timeout=120)
                if ur.status_code in (200, 201):
                    it["data_id"] = f"l4_{it['sha256'][:12]}"
                    ok_items.append(it)
            except Exception as e:
                print(f"  upload err {it['filename']}: {e}", flush=True)
        batches.append({"batch_id": batch_id, "submitted_at": time.time(), "items": ok_items})
        BATCHES_JSON.write_text(json.dumps(batches, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"  [L-4 SUBMITTED] batch_id={batch_id} uploaded={len(ok_items)}/{len(chunk)}", flush=True)
    return 0


def stage_harvest(wait_seconds: int = 0) -> int:
    MD_DIR.mkdir(parents=True, exist_ok=True)
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key or not BATCHES_JSON.exists():
        print("[L-4 HARVEST] No batches or API key.")
        return 0
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
    headers = {"Authorization": f"Bearer {api_key}"}
    deadline = time.time() + wait_seconds

    while True:
        pending_total = 0
        for b in batches:
            bid = b["batch_id"]
            r = requests.get(f"https://mineru.net/api/v4/extract-results/batch/{bid}", headers=headers, timeout=30)
            js = r.json()
            if js.get("code") != 0:
                continue
            res_list = js["data"].get("extract_result", [])
            st_c = Counter(x.get("state") for x in res_list)
            new_dl = 0
            for x in res_list:
                if x.get("state") == "done" and x.get("full_zip_url"):
                    fn = x.get("file_name", "")
                    md_out = MD_DIR / f"{bid[:8]}_{fn}.md"
                    if not md_out.exists():
                        try:
                            zr = requests.get(x["full_zip_url"], timeout=60)
                            if zr.status_code == 200:
                                import io
                                with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                                    mds = [n for n in zf.namelist() if n.endswith(".md")]
                                    if mds:
                                        md_out.write_bytes(zf.read(mds[0]))
                                        new_dl += 1
                        except Exception:
                            pass
                elif x.get("state") in ("waiting-file", "pending", "running", "converting"):
                    pending_total += 1
            print(f"  [L-4 HARVEST] batch {bid[:8]}: {dict(st_c)} new_dl={new_dl}", flush=True)
        if pending_total == 0 or time.time() >= deadline:
            break
        time.sleep(20)
    return 0


def stage_merge() -> int:
    if not BATCHES_JSON.exists():
        return 0
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc = []
    added = upgraded = 0

    for b in batches:
        bid = b["batch_id"]
        for it in b.get("items", []):
            md_p = MD_DIR / f"{bid[:8]}_{it['filename']}.md"
            if not md_p.exists():
                continue
            raw_txt = md_p.read_text(encoding="utf-8", errors="ignore")
            from bs4 import BeautifulSoup
            from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
            txt = BeautifulSoup(raw_txt, "html.parser").get_text(" ", strip=True) if "<table" in raw_txt else raw_txt
            txt = re.sub(r"\$\s*([0-9]+(?:\.[0-9]+)?)\s*\\%\s*\$", r"\1%", txt)
            txt = txt.replace(r"\%", "%")
            is_ug = it.get("group") == "UG"
            yr = int(it["cohort_year"])
            m_raw, snip = parse_text_upgraded(txt, yr, is_ug)
            m = _norm_metrics(m_raw)
            if m.get("dest_rate") is None:
                continue
            uni = it["uni_name_cn"]
            key = (uni, yr)
            method = f"{'undergrad' if is_ug else 'vocational'}_campaign_l4_mineru_vlm"
            fp = ROOT / it["local_archive"]
            rbytes = fp.stat().st_size if fp.exists() else 0
            if key in by_key:
                ex = panel[by_key[key]]
                if is_t1(ex.get("extraction_method", "")):
                    if ex.get("dest_rate") is None:
                        ex["dest_rate"] = m["dest_rate"]
                        ex["audit_note"] = f"L4_mineru_latex_fix: {snip[:110]}"
                        upgraded += 1
                    continue
                ex.update({
                    "extraction_method": method,
                    "source_url": it["source_url"],
                    "sha256": it["sha256"],
                    "local_archive": it["local_archive"],
                    "raw_format": "pdf",
                    "raw_bytes": rbytes,
                    "audit_note": f"L4_mineru: {snip[:120]}",
                })
                for col, val in m.items():
                    if val is not None:
                        ex[col] = val
                upgraded += 1
            else:
                row = {
                    "uni_name_cn": uni,
                    "uni_tier": it.get("uni_tier", ""),
                    "province": it.get("province", ""),
                    "cohort_year": yr,
                    "source_url": it["source_url"],
                    "sha256": it["sha256"],
                    "local_archive": it["local_archive"],
                    "extraction_method": method,
                    "raw_format": "pdf",
                    "raw_bytes": rbytes,
                    "audit_note": f"L4_mineru: {snip[:120]}",
                }
                for col, val in m.items():
                    if val is not None:
                        row[col] = val
                panel.append(row)
                by_key[key] = len(panel) - 1
                added += 1
            if not is_ug and yr in (2024, 2025) and key not in voc_keys:
                voc_keys.add(key)
                new_voc.append({
                    "uni_name_cn": uni,
                    "province": it.get("province", ""),
                    "cohort_year": yr,
                    "dest_rate": m.get("dest_rate"),
                    "total_graduates": m.get("total_graduates"),
                    "monthly_income_rmb": m.get("monthly_income_rmb"),
                    "major_match_rate": m.get("major_match_rate"),
                    "employer_satisfaction": m.get("employer_satisfaction"),
                    "source_url": it["source_url"],
                    "sha256": it["sha256"],
                    "local_archive": it["local_archive"],
                    "extraction_method": method,
                })

    if added + upgraded > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(f"[L-4 MINERU MERGE DONE] added={added} upgraded={upgraded} new_voc={len(new_voc)} Master={len(panel)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["curated", "submit", "harvest", "merge"], required=True)
    ap.add_argument("--wait-seconds", type=int, default=0)
    args = ap.parse_args()
    if args.stage == "curated":
        return stage_curated()
    if args.stage == "submit":
        return stage_submit()
    if args.stage == "harvest":
        return stage_harvest(wait_seconds=args.wait_seconds)
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
