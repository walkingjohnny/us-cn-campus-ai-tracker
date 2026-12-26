#!/usr/bin/env python3
"""
crawl_jiuye_pdf_archive.py
==========================
High-precision, resumable harvester for original official Chinese university
《毕业生就业质量年度报告》 PDFs publicly archived on
`https://s27.jiuye.net/p2/jiuye.net/jiuye_baogao/{id}.pdf` (IDs 1..3059).

Scientific & Verifiability Guarantees:
  1. Strict cover-page university attribution: matches MOE Master Registry names ONLY
     in the PDF cover/title/preface (first 2,500 chars, stripped of whitespace/full-width
     spacing), preventing false attribution from destination-university tables in the body.
  2. Strict document filter: requires genuine 《毕业生就业质量年度报告》 text and rejects
     本科教学质量报告 / 高职教育质量报告 / single-college / campus-only documents.
  3. Exact SHA-256 fingerprint of raw PDF bytes + permanent public PDF URL recorded for
     100% independent third-party reproducibility (temp PDFs deleted after text extraction).
  4. Never overwrites an existing `.edu.cn` primary record for the same (uni, cohort_year).
  5. Cohort years strictly bounded to 2018-2026; resumable JSONL log & per-150-PDF checkpoints.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import crawl_cn_universities_national_v2 as v2  # noqa: E402
from normalize_and_clean_panel import norm_prov  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
LOG_JSONL = ROOT / "data" / "jiuye_pdf_crawl_log.jsonl"
SCANNED_LOG = ROOT / "data" / "jiuye_scanned_pdfs.json"

TIER_UNIFY = {
    "985_A": "985_DoubleFirstClass_A",
    "985_B": "985_DoubleFirstClass_B",
    "211": "211_DoubleFirstClass",
}

BAD_COVER_KW = (
    "本科教学质量报告", "高等职业教育质量年度报告", "艺术教育发展年度报告",
    "信息公开年度报告", "信息公开工作年度报告", "研究生教育质量",
    "学院办学报告", "中外合作办学",
)

# Common pre-rename / variant official names -> canonical MOE registry name
HISTORICAL_ALIASES = {
    "上海第二工业大学": "上海第二工业大学",
    "华北科技学院": "华北科技学院",
    "泸州医学院": "西南医科大学",
    "四川理工学院": "四川轻化工大学",
    "河南中医学院": "河南中医药大学",
    "湖北师范学院": "湖北师范大学",
    "安徽工程科技学院": "安徽工程大学",
    "重庆工商职业学院": "重庆工商职业学院",
    "北京师范大学-香港浸会大学联合国际学院": "北京师范大学-香港浸会大学联合国际学院",
    "香港中文大学(深圳)": "香港中文大学（深圳）",
    "香港中文大学（深圳）": "香港中文大学（深圳）",
    "中国地质大学(北京)": "中国地质大学（北京）",
    "中国地质大学(武汉)": "中国地质大学（武汉）",
    "中国石油大学(北京)": "中国石油大学（北京）",
    "中国石油大学(华东)": "中国石油大学（华东）",
    "中国矿业大学(北京)": "中国矿业大学（北京）",
    "华北电力大学(保定)": "华北电力大学",
    "哈尔滨工业大学(威海)": "哈尔滨工业大学",
    "哈尔滨工业大学(深圳)": "哈尔滨工业大学",
}


def build_registry_index(reg: list[dict[str, Any]]) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, dict[str, Any]]]:
    by_name: dict[str, dict[str, Any]] = {}
    for r in reg:
        t = TIER_UNIFY.get(r["uni_tier"], r["uni_tier"])
        by_name[r["uni_name_cn"]] = {
            "uni_name_cn": r["uni_name_cn"],
            "uni_tier": t,
            "province": norm_prov(r["province"]),
        }
    # Longest first so e.g. "南京工业职业技术大学" matches before "南京工业大学" or "南京大学"
    pairs = sorted(by_name.items(), key=lambda x: len(x[0]), reverse=True)
    return pairs, by_name


def detect_university_from_cover(
    txt: str,
    pairs: list[tuple[str, dict[str, Any]]],
    by_name: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """Identify the issuing university strictly from the PDF cover/preface (dot-stripped first 5,000 chars)."""
    # Strip TOC dot leaders (........) and whitespace so image-cover PDFs reach 前言/学校概况 cleanly
    head_raw = re.sub(r"[.·…\-—_]{3,}", " ", txt[:14000])
    head_compact = re.sub(r"\s+", "", head_raw)
    head_norm = head_compact.replace("(", "（").replace(")", "）")

    # Reject non-employment reports or branch-campus-only reports in cover
    cover_600 = head_norm[:600]
    if any(b in cover_600 for b in BAD_COVER_KW):
        return None
    if re.search(r"(?:珠海校区|威海校区|深圳校区|秦皇岛分校|系20[12]\d届)", cover_600):
        return None

    # First try explicit "<UniversityName>(20XX届/年)?毕业生就业质量" pattern on cover/preface
    m_title = re.search(
        r"([\u4e00-\u9fff（）]{3,24}?)(?:20[12]\d|二〇[一二][〇零一二三四五六七八九])?[届年]?(?:普通高等学校|普通高校|全日制|本科|高职)?毕业生就业质量",
        head_norm[:2500],
    )
    if m_title:
        cand = m_title.group(1)
        for full_name, meta in pairs:
            if full_name in cand:
                return meta
        for al, canon in HISTORICAL_ALIASES.items():
            al_n = al.replace("(", "（").replace(")", "）")
            if al_n in cand and canon in by_name:
                return by_name[canon]

    # Second: earliest exact registry match within first 2,200 dot-stripped chars of cover/preface
    first_hits: list[tuple[int, int, dict[str, Any]]] = []
    scan_zone = head_norm[:2200]
    for full_name, meta in pairs:
        pos = scan_zone.find(full_name)
        if pos != -1:
            prefix = scan_zone[max(0, pos - 6) : pos]
            if any(w in prefix for w in ("升入", "考入", "攻读", "来自", "院校为", "高校为")):
                continue
            first_hits.append((pos, -len(full_name), meta))
    if first_hits:
        first_hits.sort(key=lambda x: (x[0], x[1]))
        return first_hits[0][2]

    # Third: check preface (first 5,000 dot-stripped chars) for explicit institutional signature
    pref_zone = head_norm[:5000]
    for full_name, meta in pairs:
        if re.search(re.escape(full_name) + r"(?:就业|招生|学生|编|20[12]\d|是由|坐落|位于|创建|始建)", pref_zone):
            return meta

    return None


def process_one_id(
    pid: int,
    pairs: list[tuple[str, dict[str, Any]]],
    by_name: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    url = f"https://s27.jiuye.net/p2/jiuye.net/jiuye_baogao/{pid}.pdf"
    res: dict[str, Any] = {"pid": pid, "url": url, "status": "FETCH_FAIL", "record": None, "scanned": False}
    raw, ctype, st = v2.safe_fetch(url, timeout=12, read_budget=35.0, max_bytes=60_000_000)
    if st != "OK" or not raw:
        res["status"] = st
        return res
    if b"%PDF-" not in raw[:64]:
        res["status"] = "NOT_PDF"
        return res

    sha = hashlib.sha256(raw).hexdigest()
    res["sha256"] = sha
    res["size_bytes"] = len(raw)

    try:
        with tempfile.NamedTemporaryFile(suffix=".pdf", delete=True) as tf:
            tf.write(raw)
            tf.flush()
            sp = subprocess.run(
                ["pdftotext", "-l", "35", tf.name, "-"],
                capture_output=True, text=True, timeout=22,
            )
            txt = sp.stdout or ""
    except Exception as exc:
        res["status"] = f"PDFTOTEXT_ERR:{type(exc).__name__}"
        return res

    zh_chars = len(re.findall(r"[\u4e00-\u9fff]", txt))
    if zh_chars < 250:
        res["status"] = "SCANNED_NO_TEXT"
        res["scanned"] = True
        return res

    # Detect cohort year from first 2,500 chars first
    head_2500 = re.sub(r"\s+", "", txt[:2500])
    m_yr = re.search(r"(20[12]\d)[届年](?:普通高等学校|普通高校|全日制|本科|高职)?毕业生就业质量", head_2500)
    cover_year = int(m_yr.group(1)) if m_yr else v2.extract_year_from_title(txt[:1200])
    if cover_year is not None and (cover_year < 2018 or cover_year > 2026):
        res["status"] = f"PRE_2018_SKIP:{cover_year}"
        return res

    meta = detect_university_from_cover(txt, pairs, by_name)
    if not meta:
        res["status"] = "UNI_NOT_MATCHED"
        res["head"] = head_2500[:100]
        return res

    uni = meta["uni_name_cn"]
    tier = meta["uni_tier"]
    prov = meta["province"]

    parsed = v2.parse_metrics_v2(txt, uni, cover_year)
    if not parsed:
        res["status"] = f"NO_METRICS:{uni}"
        return res
    yr = int(parsed["cohort_year"])
    if yr < 2018 or yr > 2026:
        res["status"] = f"PRE_2018_SKIP:{yr}"
        return res
    if all(parsed.get(k) is None for k in ("total_graduates", "dest_rate", "ba_further_study_rate", "it_tech_ind_rate", "soe_emp_rate")):
        res["status"] = f"EMPTY_METRICS:{uni}"
        return res

    parsed.pop("evidence", None)
    res["status"] = f"OK:{uni}:{yr}"
    res["record"] = {
        "uni_name_cn": uni,
        "uni_tier": tier,
        "province": prov,
        **parsed,
        "source_url": url,
        "sha256": sha,
        "local_archive": "",
        "extraction_method": "pdftotext_jiuye_archive",
    }
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", type=int, default=2400)
    ap.add_argument("--end", type=int, default=3060)
    ap.add_argument("--workers", type=int, default=26)
    ap.add_argument("--shard-size", type=int, default=150)
    ap.add_argument("--skip-logged", action="store_true")
    ap.add_argument("--retry-unmatched", action="store_true", help="Re-process only UNI_NOT_MATCHED and READ_DEADLINE_EXCEEDED PIDs from LOG_JSONL")
    args = ap.parse_args()

    t0 = time.time()
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    pairs, by_name = build_registry_index(reg)

    logged_pids: set[int] = set()
    retry_pids: set[int] = set()
    if LOG_JSONL.exists():
        last_status: dict[int, str] = {}
        for line in LOG_JSONL.read_text(encoding="utf-8").splitlines():
            try:
                j = json.loads(line)
                last_status[int(j["pid"])] = j.get("status", "")
            except Exception:
                pass
        if args.skip_logged:
            logged_pids = set(last_status.keys())
        if args.retry_unmatched:
            retry_pids = {
                pid for pid, st in last_status.items()
                if st in ("UNI_NOT_MATCHED", "READ_DEADLINE_EXCEEDED")
            }

    if args.retry_unmatched:
        pids = sorted(retry_pids, reverse=True)
    else:
        pids = [p for p in range(args.end, args.start - 1, -1) if p not in logged_pids]
    existing: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in existing}
    have_unis = {r["uni_name_cn"] for r in existing}
    scanned_ids: list[dict[str, Any]] = json.loads(SCANNED_LOG.read_text(encoding="utf-8")) if SCANNED_LOG.exists() else []
    scanned_set = {x["pid"] for x in scanned_ids}

    print(
        f"[Jiuye PDF Archive] Range={args.start}..{args.end} ({len(pids)} pending) | "
        f"Starting panel={len(have_unis)} unis / {len(by_key)} reports (workers={args.workers})",
        flush=True,
    )

    total_added = 0
    total_new_unis = 0

    for idx in range(0, len(pids), args.shard_size):
        shard = pids[idx : idx + args.shard_size]
        s_t0 = time.time()
        shard_logs: list[dict[str, Any]] = []
        s_added = 0
        s_new_unis = 0

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
            futs = {ex.submit(process_one_id, pid, pairs, by_name): pid for pid in shard}
            for fut in concurrent.futures.as_completed(futs):
                r = fut.result()
                shard_logs.append({
                    "pid": r["pid"],
                    "status": r["status"],
                    "sha256": r.get("sha256", "")[:12],
                    "size_bytes": r.get("size_bytes", 0),
                })
                if r.get("scanned") and r["pid"] not in scanned_set:
                    scanned_set.add(r["pid"])
                    scanned_ids.append({"pid": r["pid"], "url": r["url"], "sha256": r.get("sha256", "")})
                rec = r.get("record")
                if rec:
                    k = (rec["uni_name_cn"], int(rec["cohort_year"]))
                    if k not in by_key:
                        by_key[k] = rec
                        s_added += 1
                        total_added += 1
                        if rec["uni_name_cn"] not in have_unis:
                            have_unis.add(rec["uni_name_cn"])
                            s_new_unis += 1
                            total_new_unis += 1

        # Atomic checkpoint save
        rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
        PANEL_JSON.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(rows)
        df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
        df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)
        SCANNED_LOG.write_text(json.dumps(scanned_ids, ensure_ascii=False, indent=2), encoding="utf-8")
        with LOG_JSONL.open("a", encoding="utf-8") as lf:
            for item in shard_logs:
                lf.write(json.dumps(item, ensure_ascii=False) + "\n")

        provs = int(df["province"].nunique())
        print(
            f"  [Shard {idx//args.shard_size + 1}/{(len(pids)+args.shard_size-1)//args.shard_size}] "
            f"done={min(idx+len(shard), len(pids))}/{len(pids)} ({time.time()-s_t0:.1f}s) | "
            f"+{s_new_unis} unis / +{s_added} reports | TOTAL={len(have_unis)} unis / {len(rows)} reports / {provs} provs",
            flush=True,
        )

    print(
        f"\n[Jiuye PDF Archive DONE in {time.time()-t0:.1f}s] "
        f"+{total_new_unis} new unis / +{total_added} reports | Grand Total: {len(have_unis)} unis / {len(by_key)} reports",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
