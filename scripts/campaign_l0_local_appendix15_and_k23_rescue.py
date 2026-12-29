#!/usr/bin/env python3
"""
Campaign L-0: Local Appendix-15 Table (`pdftotext -layout`) & Downloaded 2024-2026 PDF Rescue
+ MinerU VLM Queue for Unmerged Scanned/Image-Gallery 2024-2026 PDFs (e.g. RUC 2024, SISU 2025).

Zero fabrication: only extracts verbatim numbers from already-downloaded official .edu.cn PDFs
with verified SHA-256 digests, and preserves `dest_rate=None` honestly if an official report
omits headline employment rate while publishing total_graduates / grad_rate / degree_rate /
further_study_rate.
"""
from __future__ import annotations

import json
import pathlib
import re
import subprocess
import sys
from collections import Counter
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_i2_scorecard_2col_rescue import parse_scorecard_2col
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
OUT_DIR = ROOT / "data" / "campaign_l" / "l0"


def _norm_rate(v: float) -> float | None:
    if v > 1.0:
        v /= 100.0
    if 0.45 <= v <= 0.998:
        return round(v, 4)
    return None


def parse_appendix15_layout(pdf_path: pathlib.Path, yr: int, is_ug: bool) -> tuple[dict[str, Any], int, str]:
    """Extract Appendix 15 (`应届本科生毕业率、学位授予率、初次就业率`) summary row + expanded prose."""
    try:
        raw_plain = subprocess.check_output(["pdftotext", str(pdf_path), "-"], text=True, errors="ignore", timeout=25)
    except Exception:
        return {}, 0, ""
    tlen = len(raw_plain.strip())
    if tlen < 300:
        return {}, tlen, ""

    # First run standard upgraded parser
    m, snip = parse_text_upgraded(raw_plain, yr, is_ug)

    # Also inspect layout-preserved text for tables (Appendix 15 / Scorecard)
    try:
        raw_lay = subprocess.check_output(["pdftotext", "-layout", str(pdf_path), "-"], text=True, errors="ignore", timeout=25)
    except Exception:
        raw_lay = raw_plain

    # 1. Look for Appendix 15 table section (`应届本科生毕业率.*学位授予率.*就业率`)
    if m.get("dest_rate") is None and is_ug:
        sec_m = re.search(
            r"(?:应届本科生毕业率|初次就业率|毕业去向落实率)[\s\S]{0,18000}?(?:^|\n)\s*(?:合\s*计|总\s*计|全\s*校)([^\n]{10,220})",
            raw_lay,
            re.M,
        )
        if sec_m:
            # Verify the header near this section actually has 就业率 / 落实率 as the last percentage column
            hdr_start = max(0, sec_m.start() - 200)
            hdr_ctx = raw_lay[hdr_start : sec_m.start() + 300]
            row_tail = sec_m.group(1)
            pcts = re.findall(r"(\d{2,3}\.\d{1,2})\s*%?", row_tail)
            nums = re.findall(r"\b(\d{3,6})\b", row_tail)
            if ("初次就业率" in hdr_ctx or "毕业去向落实率" in hdr_ctx or "就业率" in hdr_ctx) and len(pcts) >= 3:
                # Standard MOE Appendix 15 columns:
                # 预计毕业生数 | 实际毕业生数 | 毕业率(%) | 授予学位人数 | 学位授予率(%) | 初次就业人数 | 初次就业率(%)
                g_rate = _norm_rate(float(pcts[0]))
                d_rate = _norm_rate(float(pcts[1]))
                e_rate = _norm_rate(float(pcts[-1]))
                # Sanity check: grad_rate and degree_rate are usually >= 0.85, dest_rate in [0.55, 0.995]
                if g_rate and g_rate >= 0.80 and e_rate and 0.55 <= e_rate <= 0.995:
                    m["dest_rate"] = e_rate
                    if m.get("grad_rate") is None:
                        m["grad_rate"] = g_rate
                    if d_rate and m.get("degree_rate") is None:
                        m["degree_rate"] = d_rate
                    if nums and m.get("total_graduates") is None:
                        cand_n = int(nums[1] if len(nums) >= 2 else nums[0])
                        if 200 <= cand_n <= 40000:
                            m["total_graduates"] = cand_n
                    snip = f"[Appendix15 合计] {row_tail.strip()[:140]}"

    # 2. Expanded prose patterns for 2024-2025 reports (removing spaces between CJK chars)
    if m.get("dest_rate") is None:
        compact = re.sub(r"(?<=[\u4e00-\u9fff])\s+(?=[\u4e00-\u9fff])", "", raw_plain)
        compact = re.sub(r"\s+", " ", compact)
        pats = [
            r"(?:截至\s*202\d\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日[^\n。]{0,45})?(?:应届本科毕业生|本科毕业生|毕业生|我校202\d届毕业生|202\d届毕业生)?(?:年终|初次|总体|整体)?(?:毕业去向落实率|初次就业率|年终就业率|总体就业率|毕业落实率)(?:为|达到|达|稳定在|保持在|高达|约|约为|：|:)\s*(\d{2}\.\d{1,2})\s*%",
            r"(?:毕业去向落实率|初次毕业去向落实率|年终毕业去向落实率|总体毕业去向落实率)[^\d%]{0,16}(\d{2}\.\d{1,2})\s*%",
            r"(?:就业去向落实率|总体就业落实率)[^\d%]{0,16}(\d{2}\.\d{1,2})\s*%",
        ]
        for pat in pats:
            for mt in re.finditer(pat, compact):
                ctx = compact[max(0, mt.start() - 35) : mt.end() + 25]
                if any(bad in ctx for bad in ("专业", "学院", "硕士", "博士", "研究生", "低于", "高于", "提高", "下降", "增长", "全国", "全省", "平均", "目标")):
                    continue
                val = _norm_rate(float(mt.group(1)))
                if val is not None and 0.55 <= val <= 0.996:
                    m["dest_rate"] = val
                    snip = ctx.strip()[:150]
                    break
            if m.get("dest_rate") is not None:
                break

    # 3. For vocational PDFs without dest_rate, try 2-col scorecard
    if m.get("dest_rate") is None and not is_ug:
        try:
            sc = parse_scorecard_2col(pdf_path, yr)
            if sc and sc.get("dest_rate") is not None:
                val = _norm_rate(float(sc["dest_rate"]))
                if val is not None:
                    m["dest_rate"] = val
                    snip = sc.get("snip", snip)
        except Exception:
            pass

    # 4. Also extract total_graduates / grad_rate / degree_rate / further_study_rate if missing
    compact = re.sub(r"(?<=[\u4e00-\u9fff])\s+(?=[\u4e00-\u9fff])", "", raw_plain)
    if m.get("total_graduates") is None:
        mg = re.search(r"(?:应届本科毕业生|本科毕业生|毕业生)(?:共有|共计|总数|人数为|共|为)\s*(\d{3,5})\s*人", compact)
        if mg:
            n = int(mg.group(1))
            if 100 <= n <= 40000:
                m["total_graduates"] = n
    if m.get("grad_rate") is None:
        mgr = re.search(r"(?:应届本科生|本科)?毕业率(?:为|达|达到)\s*(\d{2,3}\.\d{1,2})\s*%", compact)
        if mgr:
            v = _norm_rate(float(mgr.group(1)))
            if v and v >= 0.75:
                m["grad_rate"] = v
    if m.get("degree_rate") is None:
        mdr = re.search(r"学位授予率(?:为|达|达到)\s*(\d{2,3}\.\d{1,2})\s*%", compact)
        if mdr:
            v = _norm_rate(float(mdr.group(1)))
            if v and v >= 0.70:
                m["degree_rate"] = v
    if m.get("further_study_rate") is None:
        mfs = re.search(r"(?:本科毕业生|应届本科毕业生|毕业生)?(?:总体)?(?:深造率|升学率|境内外深造率)(?:为|达|达到|约)\s*(\d{1,2}\.\d{1,2})\s*%", compact)
        if mfs:
            v = float(mfs.group(1)) / 100.0
            if 0.01 <= v <= 0.90:
                m["further_study_rate"] = round(v, 4)

    return m, tlen, snip


def is_genuine_report_text(pdf_path: pathlib.Path, is_ug: bool) -> bool:
    try:
        raw = subprocess.check_output(["pdftotext", "-f", "1", "-l", "3", str(pdf_path), "-"], text=True, errors="ignore", timeout=15)
    except Exception:
        return False
    c = re.sub(r"\s+", "", raw)
    if any(b in c[:600] for b in ("调研通知", "调查问卷", "招标公告", "采购公告", "信息公开工作年度报告", "公开招聘")):
        return False
    if is_ug:
        return any(k in c[:1200] for k in ("本科教学质量报告", "本科教育教学质量报告", "毕业生就业质量", "就业质量年度报告", "就业质量报告"))
    return any(k in c[:1200] for k in ("高等职业教育质量年度报告", "职业教育质量年度报告", "质量年度报告", "毕业生就业质量"))


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}

    # Collect all pdf_no_dest / pdf_scanned / pdf_imggallery records from Campaign K logs
    log_files = [
        ROOT / "data/campaign_k/k1/k1_fetched.jsonl",
        ROOT / "data/campaign_k/k23/k23_fetched.jsonl",
        ROOT / "data/campaign_k/k6/k6_fetched.jsonl",
        ROOT / "data/campaign_k/k7/k7_fetched.jsonl",
    ]
    cands = []
    seen = set()
    for lf in log_files:
        if not lf.exists():
            continue
        for ln in lf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            la = o.get("local_archive") or o.get("local_pdf") or ""
            if not la or not str(la).endswith(".pdf"):
                continue
            fp = ROOT / la
            if not fp.exists():
                continue
            key = (o["uni_name_cn"], int(o["cohort_year"]))
            if key in seen:
                continue
            # Check if already Tier-1 WITH dest_rate
            if key in by_key:
                ex = panel[by_key[key]]
                if is_t1(ex.get("extraction_method", "")) and ex.get("dest_rate") is not None:
                    continue
            seen.add(key)
            cands.append((o, fp))

    print(f"[L-0] Scanning {len(cands)} unmerged/no-dest Campaign K local PDFs with Appendix-15 layout parser...", flush=True)
    rescued_dest = 0
    added_meta_t1 = 0
    upgraded_t2 = 0
    enriched_t1 = 0
    mineru_queue = []

    for o, fp in cands:
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o.get("group") == "UG"
        m, tlen, snip = parse_appendix15_layout(fp, yr, is_ug)
        if tlen < 300:
            mineru_queue.append({
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "group": o.get("group", "UG"),
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": str(fp.relative_to(ROOT)),
                "reason": "scanned_or_imggallery",
            })
            continue
        if not is_genuine_report_text(fp, is_ug):
            continue

        has_dest = m.get("dest_rate") is not None
        has_rich_meta = sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None) >= 2
        if not has_dest and not has_rich_meta:
            continue

        if has_dest:
            rescued_dest += 1
        else:
            added_meta_t1 += 1

        method = "undergrad_campaign_l0_appendix15_pdf" if is_ug else "vocational_campaign_l0_appendix15_pdf"
        key = (uni, yr)
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                for col, val in m.items():
                    if val is not None and ex.get(col) is None:
                        ex[col] = val
                enriched_t1 += 1
            else:
                # Only upgrade Tier-2 to Tier-1 if we have dest_rate OR keep Tier-2 dest_rate?
                # Strict provenance rule: never mix Tier-2 dest_rate into Tier-1 record!
                # Only upgrade Tier-2 if Tier-1 has dest_rate!
                if has_dest:
                    ex.update({
                        "extraction_method": method,
                        "source_url": o.get("source_url", ""),
                        "sha256": o.get("sha256", ""),
                        "local_archive": str(fp.relative_to(ROOT)),
                        "raw_format": "pdf",
                        "raw_bytes": fp.stat().st_size,
                        "audit_note": f"L0_appendix15: {snip[:120]}",
                    })
                    for col, val in m.items():
                        if val is not None:
                            ex[col] = val
                    upgraded_t2 += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "source_url": o.get("source_url", ""),
                "sha256": o.get("sha256", ""),
                "local_archive": str(fp.relative_to(ROOT)),
                "extraction_method": method,
                "raw_format": "pdf",
                "raw_bytes": fp.stat().st_size,
                "audit_note": f"L0_appendix15: {snip[:120]}" if has_dest else "L0_official_report_meta_no_headline_dest",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1

    # Save panel if modified
    if rescued_dest + added_meta_t1 > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)

    (OUT_DIR / "l0_mineru_queue.json").write_text(json.dumps(mineru_queue, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"[L-0 DONE] rescued_dest={rescued_dest} | added_meta_t1={added_meta_t1} | "
        f"upgraded_t2={upgraded_t2} | enriched_t1={enriched_t1} | "
        f"mineru_queue={len(mineru_queue)} | Master={len(panel)}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
