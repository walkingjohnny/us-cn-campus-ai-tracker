#!/usr/bin/env python3
"""
campaign_z9_audit_and_rescue.py
===============================
Campaign Z9 (Round 9 of Z-series 10-Round Sweep):
  1. (--stage sanitize) Strictly audit & sanitize ALL `data/campaign_z/z{2..8}/*_fetched.jsonl`:
     - Enforce `%PDF` magic bytes for PDFs
     - Run `pdftotext -l 2` head inspection to purge non-reports (信息公开工作年度报告,
       人才培养方案, 参与高等职业教育人才培养报告, 省级质量报告, 通知, 实施办法, 简报, etc.)
     - Normalize canonical MOE registry names where applicable
     - Print verbatim surrounding text around every extracted `dest_rate` for 100% transparency
  2. (--stage remine_nodest) Deep local `pdftotext -layout` & `-raw` re-mining of ALL
     `data/campaign_z/z{2..8}` `pdf_no_dest` PDFs (emitting verbatim candidate table for review;
     only `--apply` merges explicitly verified rows).
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import subprocess
import sys
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

HARD_BAD_HEAD = (
    "信息公开工作年度报告", "信息公开年度报告", "信息公开报告",
    "人才培养方案", "实施办法", "管理办法", "工作方案", "工作简报",
    "巡察整改", "巡视整改", "申报书", "评审标准", "招标公告", "采购公告",
    "参与高等职业教育人才培养报告", "企业参与职业教育", "企业年报",
    "关于做好", "关于开展", "关于编制", "工作通知", "决算公开", "预算公开",
    "艺术教育发展年度报告", "体育工作年度报告", "师德师风", "章程",
)
PROVINCIAL_HEAD = (
    "江苏省高等职业教育质量报告", "广东省高等职业教育质量报告",
    "浙江省高等职业教育质量报告", "山东省高等职业教育质量报告",
    "河南省高等职业教育质量报告", "四川省高等职业教育质量报告",
    "全国高等职业教育质量年度报告", "中国职业教育质量年度报告",
)
GOOD_HEAD = (
    "本科教学质量报告", "毕业生就业质量", "就业质量年度报告", "就业质量报告",
    "高等职业教育质量年度报告", "高等职业教育质量报告", "职业教育质量年度报告",
    "职业教育质量报告", "教学质量年度报告", "质量年度报告",
)

NAME_ALIASES = {
    "长春职业技术大学": "长春职业技术学院",
    "深圳信息职业技术大学": "深圳信息职业技术学院",
    "重庆科技学院": "重庆科技大学",
    "潍坊医学院": "山东第二医科大学",
    "深圳职业技术学院": "深圳职业技术大学",
    "四川建筑职业技术大学": "四川建筑职业技术学院",
    "成都航空职业技术大学": "成都航空职业技术学院",
    "顺德职业技术大学": "顺德职业技术学院",
    "重庆城市管理职业大学": "重庆城市管理职业学院",
    "江西职业技术大学": "九江职业技术学院",
}


def _extract_head(fp: pathlib.Path) -> str:
    if not fp.exists():
        return ""
    if fp.suffix.lower() == ".pdf":
        try:
            return subprocess.check_output(
                ["pdftotext", "-l", "3", str(fp), "-"],
                stderr=subprocess.DEVNULL, timeout=8,
            ).decode("utf-8", "ignore")[:900].replace("\n", " ")
        except Exception:
            return ""
    return ""


def _extract_full(fp: pathlib.Path, mode: str = "layout") -> str:
    if not fp.exists():
        return ""
    if fp.suffix.lower() == ".pdf":
        cmd = ["pdftotext", f"-{mode}", str(fp), "-"] if mode in ("layout", "raw") else ["pdftotext", str(fp), "-"]
        try:
            return subprocess.check_output(cmd, stderr=subprocess.DEVNULL, timeout=15).decode("utf-8", "ignore")
        except Exception:
            return ""
    if fp.suffix.lower() == ".doc":
        try:
            return subprocess.check_output(["antiword", str(fp)], stderr=subprocess.DEVNULL, timeout=10).decode("utf-8", "ignore")
        except Exception:
            return ""
    return ""


def stage_sanitize(tags: list[str]) -> None:
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    for tag in tags:
        p = ROOT / f"data/campaign_z/{tag}/{tag}_fetched.jsonl"
        if not p.exists():
            print(f"[SANITIZE {tag}] not found, skipping.")
            continue
        lines = [ln for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
        kept = []
        purged = []
        for ln in lines:
            o = json.loads(ln)
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or fp.stat().st_size < 2000:
                purged.append((o["uni_name_cn"], o["cohort_year"], "missing_or_tiny"))
                continue
            if o.get("raw_format") == "pdf" and fp.read_bytes()[:4] != b"%PDF":
                fp.unlink(missing_ok=True)
                purged.append((o["uni_name_cn"], o["cohort_year"], "not_pdf_magic"))
                continue
            snip = str(o.get("audit_snippet", ""))
            url = str(o.get("source_url", ""))
            head = _extract_head(fp)
            combined = f"{snip} {head}"

            # Check provincial reports or enterprise participation reports
            if any(b in combined for b in PROVINCIAL_HEAD) and o["uni_name_cn"] not in head.replace(" ", ""):
                fp.unlink(missing_ok=True)
                purged.append((o["uni_name_cn"], o["cohort_year"], "provincial_report"))
                continue
            if any(b in combined for b in ("参与高等职业教育人才培养报告", "企业参与职业教育", "企业年报", "人才培养方案")):
                fp.unlink(missing_ok=True)
                purged.append((o["uni_name_cn"], o["cohort_year"], "non_school_report"))
                continue
            if head and any(b in head for b in HARD_BAD_HEAD) and not any(g in head for g in GOOD_HEAD):
                fp.unlink(missing_ok=True)
                purged.append((o["uni_name_cn"], o["cohort_year"], f"bad_head:{head[:50]}"))
                continue
            if any(b in snip for b in ("信息公开工作年度报告", "信息公开年度报告", "艺术教育发展年度报告", "体育工作年度报告")) and not any(g in combined for g in GOOD_HEAD):
                fp.unlink(missing_ok=True)
                purged.append((o["uni_name_cn"], o["cohort_year"], f"bad_snip:{snip[:50]}"))
                continue

            # Normalize canonical registry name
            u_new = NAME_ALIASES.get(o["uni_name_cn"], o["uni_name_cn"])
            if u_new != o["uni_name_cn"] and u_new in reg:
                o["uni_name_cn"] = u_new
                o["uni_tier"] = reg[u_new].get("uni_tier", o.get("uni_tier", ""))
                o["province"] = reg[u_new].get("province", o.get("province", ""))
            kept.append(o)

        # Save sanitized JSONL
        p.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in kept) + ("\n" if kept else ""), encoding="utf-8")
        print(f"\n=== SANITIZE {tag.upper()}: kept={len(kept)} | purged={len(purged)} ===", flush=True)
        for u, yr, rsn in purged:
            print(f"  [PURGED] {u} {yr} -> {rsn}")
        # Print verbatim audit for every rate-bearing hit
        for o in kept:
            if o.get("status") not in ("pdf_ok", "docx_ok", "doc_ok"):
                continue
            d = (o.get("metrics") or {}).get("dest_rate")
            if d is None:
                continue
            fp = ROOT / o["local_archive"]
            txt = _extract_full(fp, "default")
            pct = f"{d*100:.2f}" if d <= 1.0 else f"{d:.2f}"
            pct1 = pct.rstrip("0").rstrip(".")
            ctx = ""
            for m in re.finditer(re.escape(pct1), txt):
                s = max(0, m.start() - 45)
                e = min(len(txt), m.end() + 45)
                c = re.sub(r"\s+", " ", txt[s:e]).strip()
                if any(k in c for k in ("落实", "就业", "毕业", "去向")):
                    ctx = c[:125]
                    break
            print(f"  [RATE-OK] {o['uni_name_cn']} ({o['group']}) {o['cohort_year']} | {o['status']} | dest={d} | ctx={ctx}")


def stage_remine_nodest(tags: list[str]) -> None:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    pats = [
        re.compile(r"(?:总体|全校|学校|本科|应届|届)?(?:毕业生)?(?:初次|年终|年底|最终)?(?:毕业)?(?:去向)?(?:落实率|就业率)\s*(?:为|达到|达|是|约|约为|保持在|稳定在|高达)?\s*([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
        re.compile(r"(?:毕业去向落实率|初次就业率|年终就业率)\s*[:：]?\s*([5-9]\d(?:\.\d{1,2})?|100(?:\.0{1,2})?)\s*[%％]"),
    ]
    bad_ctx = ("目标", "力争", "确保", "不低于", "预计", "该专业", "本专业", "专升本", "研究生毕业去向落实率", "硕士", "博士", "困难", "建档立卡", "省内", "企业", "满意度", "对口", "专业相关")

    found = []
    seen = set()
    for tag in tags:
        p = ROOT / f"data/campaign_z/{tag}/{tag}_fetched.jsonl"
        if not p.exists():
            continue
        for ln in p.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") != "pdf_no_dest":
                continue
            k = (o["uni_name_cn"], int(o["cohort_year"]))
            if k in t1_dest or k in seen:
                continue
            fp = ROOT / o["local_archive"]
            if not fp.exists():
                continue
            for mode in ("layout", "raw"):
                txt = _extract_full(fp, mode)
                if not txt:
                    continue
                hit = None
                for pat in pats:
                    for m in pat.finditer(txt):
                        s = max(0, m.start() - 50)
                        e = min(len(txt), m.end() + 50)
                        ctx = re.sub(r"\s+", " ", txt[s:e]).strip()
                        if any(b in ctx for b in bad_ctx):
                            continue
                        val = float(m.group(1))
                        if 50.0 <= val <= 100.0:
                            hit = (val / 100.0, ctx)
                            break
                    if hit:
                        break
                if hit:
                    seen.add(k)
                    found.append((tag, o, hit[0], hit[1]))
                    break

    print(f"\n=== Z9 LOCAL LAYOUT/RAW REMINE CANDIDATES: {len(found)} ===", flush=True)
    for tag, o, val, ctx in found:
        print(f"  [{tag.upper()}] {o['uni_name_cn']} ({o['group']}) {o['cohort_year']} | dest={val:.4f} | file={o['local_archive']} | ctx={ctx[:120]}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["sanitize", "remine_nodest"], required=True)
    ap.add_argument("--tags", default="z2,z3,z4,z5,z6,z7,z8")
    args = ap.parse_args()
    tags = [t.strip() for t in args.tags.split(",") if t.strip()]
    if args.stage == "sanitize":
        stage_sanitize(tags)
    else:
        stage_remine_nodest(tags)
