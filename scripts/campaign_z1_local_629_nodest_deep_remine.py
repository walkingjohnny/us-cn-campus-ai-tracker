#!/usr/bin/env python3
"""
campaign_z1_local_629_nodest_deep_remine.py
===========================================
Campaign Z1 (Round 1 of Z-series 10-Round Sweep):
  Deep local re-mining of ALL 629+ unfulfilled `pdf_no_dest` official PDFs already
  archived on disk across ALL Campaigns A-Y, PLUS auditing the 266 unfulfilled
  `pdf_scanned` PDFs to identify any genuine reports never yet submitted to MinerU VLM.

  Strict anti-false-positive safeguards:
    - Rejects non-report PDFs (信息公开工作年度报告, 办法, 通知, 简报, 预算, 决算, 巡查通报, etc.)
    - Rejects graduate-only rates (毕业研究生/硕士毕业生/博士毕业生) unless the college is grad-only
    - Rejects industry/region/satisfaction/further-study/graduation-rate shares
    - Runs BOTH `pdftotext -layout` AND `pdftotext -raw` + upgraded & expanded whole-school
      employment-destination regexes with mandatory verbatim snippet logging.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
import subprocess
import sys
import time
from collections import Counter
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
BATCHES_JSON = ROOT / "data" / "campaign_l" / "l4" / "l4_mineru_batches.json"

OUT_DIR = ROOT / "data" / "campaign_z" / "z1"
RESCUE_JSONL = OUT_DIR / "z1_rescued.jsonl"
UNSUB_SCANNED_JSON = OUT_DIR / "z1_unsubmitted_scanned.json"

BAD_DOC_TITLE = (
    "信息公开工作年度报告", "信息公开年度报告", "信息公开办法", "信息公开实施办法",
    "评价办法", "实施条例", "建设指南", "信息摘要", "评估实施方案", "合格评估办法",
    "巡查情况通报", "工作简报", "高教动态", "申报书", "部门预算", "部门决算",
    "单位预算", "单位决算", "招生章程", "中外合作办学", "年度工作计划",
    "专业课程体系", "审计报告", "校历", "收费公示",
)
GOOD_DOC_TITLE = (
    "本科教学质量报告", "毕业生就业质量", "就业质量年度报告", "就业质量报告",
    "高等职业教育质量年度报告", "高等职业教育质量报告", "职业教育质量年度报告",
    "职业教育质量报告", "升学就业质量报告", "本科教育质量报告", "质量年度报告",
    "教学质量年度报告", "毕业去向落实率", "就业率",
)

STRICT_WHOLE_DEST_PATS = [
    re.compile(r"(?:应届本科(?:毕业)?生|本科毕业生|全校毕业生|毕业生|高职毕业生|专科毕业生|本校毕业生|学校毕业生|总体)(?:初次|年终|年度|毕业)?(?:毕业去向落实率|去向落实率|就业落实率|就业率)(?:为|达|达到|保持在|稳定在|高达|约|约为|是|[:：]|【|（|\()?\s*([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
    re.compile(r"(?:初次|年终|总体|年度)?(?:毕业去向落实率|去向落实率|就业落实率)(?:为|达|达到|保持在|稳定在|高达|约为|是|[:：]|【)?\s*([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
    re.compile(r"20(?:1[89]|2[0-6])届(?:本科|专科|高职|全校)?毕业生[^\n。]{0,36}?(?:去向落实率|落实率|就业率)(?:为|达|达到|保持在|稳定在|高达|[:：])?\s*([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
    re.compile(r"毕业去向落实人数[^\n。]{0,30}?落实率(?:达|为|达到)?\s*([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
]

# Context exclusions that indicate the % is NOT whole-school employment destination rate
BAD_MATCH_CTX = (
    "医药卫生行业", "去向为", "流向", "行业", "满意度", "对口率", "留省", "留本地",
    "留京", "留沪", "留粤", "省内", "升学率", "深造率", "考研", "出国", "毕业率",
    "学位授予", "获证率", "及格率", "双师", "博士", "硕士", "毕业研究生", "研究生",
    "困难", "建档立卡", "脱贫", "少数民族", "女生", "男生", "某专业", "最高", "最低",
    "签约率", "协议", "同比", "提升", "提高", "增长", "下降", "高于", "低于", "全国",
    "全省", "平均",
)


def _is_genuine_report(head: str) -> bool:
    h260 = head[:320]
    if any(b in h260 for b in BAD_DOC_TITLE) and not any(g in h260 for g in GOOD_DOC_TITLE[:12]):
        return False
    return any(g in head[:3000] for g in GOOD_DOC_TITLE)


def _extract_strict(txt: str, yr: int, is_ug: bool) -> tuple[dict[str, Any], str]:
    m, snip = parse_text_upgraded(txt, yr, is_ug)
    m = _norm_metrics(m or {})
    if m.get("dest_rate") is not None:
        s_clean = (snip or "").replace("\n", " ")
        # Re-verify snippet isn't grad-only or industry share
        if not any(b in s_clean for b in ("毕业研究生", "硕士毕业生", "博士毕业生", "去向为")):
            return m, s_clean[:130]
        m.pop("dest_rate", None)

    clean = re.sub(r"[ \t]{2,}", " ", txt)
    for pat in STRICT_WHOLE_DEST_PATS:
        for match in pat.finditer(clean):
            s0 = max(0, match.start() - 35)
            s1 = min(len(clean), match.end() + 28)
            ctx = clean[s0:s1].replace("\n", " ")
            near = clean[max(0, match.start() - 18):min(len(clean), match.end() + 14)].replace("\n", " ")
            if any(b in near for b in BAD_MATCH_CTX):
                continue
            val = float(match.group(1))
            if 50.0 <= val <= 100.0:
                m["dest_rate"] = round(val / 100.0, 4)
                return m, ctx[:130]
    return m, ""


def _mine_one(item: dict[str, Any]) -> dict[str, Any] | None:
    fp = ROOT / item["local_archive"]
    yr = int(item["cohort_year"])
    is_ug = item["group"] == "UG"
    if not fp.exists() or fp.stat().st_size < 5000:
        return None

    for flag in ("-layout", "-raw"):
        try:
            txt = subprocess.check_output(["pdftotext", flag, str(fp), "-"], stderr=subprocess.DEVNULL, timeout=16).decode("utf-8", "ignore")
        except Exception:
            continue
        if len(txt.strip()) < 300:
            continue
        if not _is_genuine_report(txt[:3200]):
            return None
        m, snip = _extract_strict(txt, yr, is_ug)
        if m.get("dest_rate") is not None:
            return {**item, "status": f"rescued_{flag.lstrip('-')}", "metrics": m, "audit_snippet": snip}
    return None


def stage_mine() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    already_sub_shas: set[str] = set()
    for bf in (ROOT / "data/campaign_k/k4_mineru/k4_batches.json", BATCHES_JSON):
        if bf.exists():
            try:
                data = json.loads(bf.read_text(encoding="utf-8"))
                batches = data if isinstance(data, list) else data.get("batches", [])
                for b in batches:
                    for it in b.get("items", []):
                        if it.get("sha256"):
                            already_sub_shas.add(it["sha256"])
            except Exception:
                pass

    jls = sorted((ROOT / "data").glob("campaign_*/*/*fetched*.jsonl"))
    nodest_cands: list[dict[str, Any]] = []
    unsub_scanned: list[dict[str, Any]] = []
    seen_nd: set[tuple[str, int, str]] = set()
    seen_sc: set[tuple[str, int]] = set()

    for jf in jls:
        for ln in jf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            uni = o.get("uni_name_cn")
            yr = o.get("cohort_year")
            la = o.get("local_archive", "")
            if not uni or not yr or not la:
                continue
            yr = int(yr)
            if not (2018 <= yr <= 2026) or (uni, yr) in t1_dest:
                continue
            fp = ROOT / la
            if not fp.exists() or fp.suffix.lower() != ".pdf" or fp.stat().st_size < 5000 or fp.stat().st_size > 120_000_000:
                continue
            if fp.read_bytes()[:4] != b"%PDF":
                continue
            sha = o.get("sha256", "")
            st = o.get("status", "")
            rec = {
                "uni_name_cn": uni,
                "cohort_year": yr,
                "group": o.get("group", "UG"),
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "source_url": o.get("source_url", ""),
                "sha256": sha,
                "local_archive": la,
                "raw_bytes": fp.stat().st_size,
            }
            if st == "pdf_no_dest":
                k = (uni, yr, sha)
                if k not in seen_nd:
                    seen_nd.add(k)
                    nodest_cands.append(rec)
            elif st in ("pdf_scanned", "pdf_imggallery"):
                if sha not in already_sub_shas and (uni, yr) not in seen_sc:
                    seen_sc.add((uni, yr))
                    unsub_scanned.append({**rec, "status": st})

    UNSUB_SCANNED_JSON.write_text(json.dumps(unsub_scanned, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Z1 DEEP REMINE] Re-mining {len(nodest_cands)} unfulfilled A-Y pdf_no_dest PDFs (16 threads) | unsubmitted scanned={len(unsub_scanned)}", flush=True)

    t0 = time.time()
    rescued: list[dict[str, Any]] = []
    seen_uy: set[tuple[str, int]] = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        for res in ex.map(_mine_one, nodest_cands):
            if not res:
                continue
            k = (res["uni_name_cn"], int(res["cohort_year"]))
            if k in seen_uy:
                continue
            seen_uy.add(k)
            rescued.append(res)
            print(
                f"  [Z1-HIT] {res['uni_name_cn']} ({res['group']}) {res['cohort_year']} | "
                f"{res['status']} | dest={res['metrics'].get('dest_rate')} | {res['audit_snippet'][:85]}",
                flush=True,
            )

    with RESCUE_JSONL.open("w", encoding="utf-8") as f:
        for r in rescued:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"[Z1 REMINE DONE in {time.time()-t0:.1f}s] rescued={len(rescued)} | unsubmitted_scanned={len(unsub_scanned)}", flush=True)
    return 0


def stage_merge() -> int:
    if not RESCUE_JSONL.exists():
        print("[Z1 MERGE] Missing z1_rescued.jsonl", flush=True)
        return 1
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ)
    voc_keys = {(str(r["uni_name_cn"]), int(r["cohort_year"])) for _, r in voc_df.iterrows()}

    added = upgraded_t2 = upgraded_t1 = 0
    by_gy = Counter()
    new_voc_rows: list[dict[str, Any]] = []

    for ln in RESCUE_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        if m.get("dest_rate") is None:
            continue
        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_z1_{o['status']}"

        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    for col, val in m.items():
                        if val is not None and ex.get(col) is None:
                            ex[col] = val
                    ex["audit_note"] = f"Z1_local_remine: {str(o.get('audit_snippet',''))[:120]}"
                    upgraded_t1 += 1
                    by_gy[(o["group"], yr)] += 1
                continue
            ex.update({
                "extraction_method": method,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": "pdf",
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Z1_local_remine: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
                "raw_format": "pdf",
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Z1_local_remine: {str(o.get('audit_snippet',''))[:120]}",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            added += 1
            by_gy[(o["group"], yr)] += 1

        if not is_ug and yr in (2024, 2025) and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
                "uni_name_cn": uni,
                "province": o.get("province", ""),
                "cohort_year": yr,
                "dest_rate": m.get("dest_rate"),
                "total_graduates": m.get("total_graduates"),
                "monthly_income_rmb": m.get("monthly_income_rmb"),
                "major_match_rate": m.get("major_match_rate"),
                "employer_satisfaction": m.get("employer_satisfaction"),
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
            })

    if added + upgraded_t2 + upgraded_t1 > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)

    print(
        f"[Z1 MERGE DONE] added={added} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1} | "
        f"new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["mine", "merge"], required=True)
    args = ap.parse_args()
    return stage_mine() if args.stage == "mine" else stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
