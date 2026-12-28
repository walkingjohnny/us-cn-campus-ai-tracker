#!/usr/bin/env python3
"""
Local precision rescue for the 105 pending Campaign F MinerU items whose PDFs
are ALREADY downloaded and SHA-256 verified on local disk:
  - Part A: Page-header/whitespace/footnote-resilient pdftotext rescue on all
    local `pdf_no_dest` PDFs (72 unique UG + 19 unique VOC).
  - Part B: TOC-guided RapidOCR local OCR rescue on all local `pdf_scanned`
    PDFs (17 unique UG incl. 5 Elite 211/DoubleFirstClass + 4 VOC 2024-2025).
  - Part C: Strict anti-false-positive audit + clean merge into master panel
    and vocational 2024-2025 table (never touches mineru_batches_*.json).
"""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from harvest_undergrad_quality_reports import extract_undergrad_metrics
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

UG_FETCHED = ROOT / "data" / "undergrad_quality" / "campaign_f" / "fetched_f.jsonl"
VOC_FETCHED = ROOT / "data" / "vocational_2024_2025" / "campaign_f_deep" / "fetched_voc_f.jsonl"
AUDIT_LOG = ROOT / "data" / "undergrad_quality" / "campaign_f" / "local_rescue_audit.jsonl"

BAD_TITLE_WORDS = (
    "中等专业学校",
    "中职",
    "技工学校",
    "附属中学",
    "参与",
    "企业年报",
    "县域",
    "市域",
)

SUBGROUP_PRE_WORDS = (
    "困难",
    "脱贫",
    "低保",
    "建档立卡",
    "残疾",
    "宏志助航",
    "帮扶",
    "党员",
    "实习",
    "公安类",
    "普通类",
    "免费医学",
    "定向生",
    "省内生源",
    "排名前三",
    "前三",
    "前五",
    "个别专业",
    "各专业",
    "师范生",
    "非师范生",
    "专业去向",
    "的专业",
    "本专业",
)

VAGUE_WORDS = ("超过", "高于", "均在", "保持在", "稳定在", "以上", "左右", "平均超过", "连续")

RATE_COLS = (
    "dest_rate",
    "further_study_rate",
    "ba_further_study_rate",
    "direct_emp_rate",
    "flexible_emp_rate",
    "soe_emp_rate",
    "public_sector_rate",
    "home_prov_emp_rate",
    "it_tech_ind_rate",
    "major_match_rate",
    "employer_satisfaction",
    "domestic_grad_rate",
    "abroad_rate",
    "grad_rate",
    "degree_rate",
)


def is_t1(method: str) -> bool:
    m = (method or "").lower()
    return bool(m) and not any(
        x in m for x in ("gaokao_cn", "dxsbb", "secondary", "tier2", "news", "media", "web_search", "aggregator", "inferred")
    )


def _clean_pdf_text(raw: str) -> str:
    """Remove standalone page numbers / running headers and collapse CJK line-wraps."""
    if not raw:
        return ""
    if "<table" in raw or "<td" in raw:
        raw = re.sub(r"</tr\s*>", "\n", raw, flags=re.I)
        raw = re.sub(r"<[^>]+>", " ", raw)
    raw = raw.replace("％", "%").replace("℅", "%").replace("：", ":").replace("，", ",").replace("（", "(").replace("）", ")")
    lines = []
    for ln in raw.splitlines():
        s = ln.strip()
        if not s:
            continue
        # Drop standalone page markers like "56", "-16-", "—23—"
        if re.fullmatch(r"[-—–\s]*\d{1,3}[-—–\s]*", s):
            continue
        # Drop running header lines that only contain year + report title
        if len(s) <= 45 and re.search(r"20\d{2}[—\-－]20\d{2}学年.*本科(?:教育)?教学质量报告$", s):
            continue
        if len(s) <= 45 and re.search(r"^\d{1,3}\s*[\u4e00-\u9fff]{2,18}20\d{2}[—\-－]20\d{2}学年.*质量报告$", s):
            continue
        lines.append(s)
    # Join lines and remove internal whitespace
    joined = "\n".join(lines)
    compact = re.sub(r"\s+", "", joined)
    # Strip mid-sentence running page headers/footers like "56中国传媒大学2023—2024学年本科教学质量报告" or "—23—新疆农业大学2022-2023学年本科教学质量报告"
    compact = re.sub(
        r"(?:[-—–]*\d{1,3}[-—–]*)[\u4e00-\u9fff()（）]{2,22}20\d{2}[—\-－]20\d{2}学年(?:本科(?:教育)?教学质量报告|质量年度报告)",
        "",
        compact,
    )
    return compact


def extract_precision_dest_rate(raw_text: str, is_undergrad: bool = True) -> tuple[float | None, str]:
    """
    Precision extractor for exact whole-school / undergrad graduation destination rate.
    Returns (rate_in_0_100, audit_snippet). Rejects subgroup-only and vague floor claims.
    """
    compact = _clean_pdf_text(raw_text)
    if len(compact) < 100:
        return None, ""

    # Ordered from highest specificity (undergrad / year-end / overall) to general
    patterns = [
        # 1. Explicit year-end / final overall rate
        r"(?:年终(?:总体)?(?:毕业)?(?:就业)?去向落实率|最终(?:毕业)?(?:就业)?去向落实率)(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        # 2. Explicit undergrad overall / initial rate
        r"(?:应届)?本科(?:毕业)?生(?:的)?(?:总体|年终|初次|最终)?(?:毕业)?(?:就业)?去向落实率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"(?:应届)?本科(?:毕业)?生(?:的)?(?:总体|年终|初次|最终)?(?:就业)?落实率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"(?:应届)?本科(?:毕业)?生(?:的)?(?:总体|年终|初次|毕业)?就业率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        # 2b. Tabular (%) header immediately followed by exact decimal rate (e.g. 应届本科生去向落实率(%)92.57)
        r"(?:应届)?本科(?:毕业)?生(?:初次|总体|毕业)?(?:去向落实率|就业率)\(%\)(?:\([^)]{0,16}\))?:?(\d{2}\.\d{1,2})(?!%)",
        # 3. Overall / school-wide destination rate
        r"(?:毕业生|学校|我校|全校|20\d{2}届毕业生|总体)(?:的)?(?:总体|年终|初次|最终)?(?:毕业)?(?:就业)?去向落实率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"(?:毕业生|学校|我校|全校|20\d{2}届毕业生)(?:的)?(?:总体|年终|初次|最终)?(?:就业)?落实率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        # 4. Ratio/count phrasing
        r"(?:已)?落实毕业去向(?:的毕业生)?(?:共|为)?\d{3,5}人[,，]?(?:占(?:应届)?毕业生总数的?|总体落实率为|落实率(?:为|达|达到|是)?)(\d{2,3}(?:\.\d{1,2})?)%",
        r"毕业去向落实人数(?:为)?\d{3,5}人(?:\([^)]{0,30}\))?[,，]?(?:总体|本科)?(?:就业|落实)率(?:为|达|达到|是)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"毕业去向落实\d{3,5}人[,，]?(?:毕业)?(?:去向|就业)?落实率(?:为|达|达到|是)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"落实毕业去向[,，]?总体落实率(?:为|达|达到|是)?(\d{2,3}(?:\.\d{1,2})?)%",
        # 5. General 初次/年终去向落实率 or 就业去向落实率 or 就业落实率
        r"(?:总体|年终|初次|最终)?(?:毕业)?(?:就业)?去向落实率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"(?:总体|年终|初次)?就业落实率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"(?:毕业生|应届毕业生)(?:总体|年终|初次)?就业率(?:\([^)]{0,32}\))?(?:\d{1,2})?(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"毕业去向落实率(?:为|达|达到|达到了|高达|是|:)?(\d{2,3}(?:\.\d{1,2})?)%",
        r"就业率(?:为|达|达到|达到了)(\d{2,3}(?:\.\d{1,2})?)%",
    ]

    for pat in patterns:
        for m in re.finditer(pat, compact):
            val = float(m.group(1))
            if not (25.0 <= val <= 100.0):
                continue
            pre = compact[max(0, m.start() - 35) : m.start()]
            clause_pre = re.split(r"[,，。；;]", pre)[-1]
            post = compact[m.end() : min(len(compact), m.end() + 18)]
            full = compact[max(0, m.start() - 35) : min(len(compact), m.end() + 25)]

            # Reject vague floors like "超过90%" or "95%以上"
            if any(v in m.group(0) for v in VAGUE_WORDS):
                continue
            if post.startswith(("以上", "左右", "余")):
                continue
            if any(clause_pre.endswith(v) for v in ("保持在", "稳定在", "高于", "超过", "均在", "平均超过", "连续")):
                continue

            # Reject subgroup-only rates (evaluated within the same clause!)
            if any(bad in clause_pre for bad in SUBGROUP_PRE_WORDS):
                continue
            if is_undergrad and any(bad in clause_pre[-15:] for bad in ("研究生", "硕士", "博士", "专科")):
                if "本科" not in m.group(0):
                    continue
            # Reject 100% unless clearly whole-school (often subgroup or directional cohort)
            if val == 100.0 and ("总" not in full and "全校" not in full):
                continue
            # Reject if clearly a multi-year comparison list ("2022-2024届...分别为84.7%")
            if "分别为" in m.group(0) or "分别为" in clause_pre[-8:]:
                continue

            return round(val, 4), full
    return None, ""


def pdf_page_count(pdf_path: pathlib.Path) -> int:
    try:
        out = subprocess.check_output(["pdfinfo", str(pdf_path)], stderr=subprocess.DEVNULL, timeout=10).decode("utf-8", "ignore")
        m = re.search(r"Pages:\s+(\d+)", out)
        return int(m.group(1)) if m else 0
    except Exception:
        return 0


def ocr_pdf_targeted(pdf_path: pathlib.Path, ocr_engine: Any, is_undergrad: bool) -> tuple[str, list[int]]:
    """
    Targeted RapidOCR on scanned PDFs:
      - If pages <= 3: OCR all pages (splitting very tall infographics vertically).
      - Else: OCR TOC pages (1-4) to locate employment/scorecard page numbers,
        then OCR candidate pages (employment chapter + appendix/scorecard pages).
    """
    n_pages = pdf_page_count(pdf_path)
    if n_pages <= 0:
        return "", []

    from PIL import Image

    def _ocr_pages(page_nums: list[int], dpi: int = 140) -> dict[int, str]:
        out_map: dict[int, str] = {}
        with tempfile.TemporaryDirectory() as td:
            for pno in page_nums:
                if pno < 1 or pno > n_pages:
                    continue
                prefix = os.path.join(td, f"p{pno}")
                try:
                    subprocess.run(
                        ["pdftoppm", "-png", "-r", str(dpi), "-f", str(pno), "-l", str(pno), str(pdf_path), prefix],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=30,
                        check=True,
                    )
                except Exception:
                    continue
                imgs = sorted(pathlib.Path(td).glob(f"p{pno}*.png"))
                if not imgs:
                    continue
                im = Image.open(imgs[0])
                w, h = im.size
                chunks = []
                # Handle ultra-tall 1-page infographic PDFs (like 立信 2025 1-page 63MB poster)
                if h > 3500 and n_pages <= 3:
                    step = 2200
                    for y in range(0, h, step - 150):
                        crop = im.crop((0, y, w, min(h, y + step)))
                        tmp_c = os.path.join(td, f"crop_{pno}_{y}.png")
                        crop.save(tmp_c)
                        res, _ = ocr_engine(tmp_c)
                        if res:
                            chunks.append("\n".join(item[1] for item in res))
                        if y + step >= h:
                            break
                else:
                    res, _ = ocr_engine(str(imgs[0]))
                    if res:
                        chunks.append("\n".join(item[1] for item in res))
                out_map[pno] = "\n".join(chunks)
        return out_map

    if n_pages <= 3:
        res_map = _ocr_pages(list(range(1, n_pages + 1)), dpi=95 if pdf_path.stat().st_size > 20_000_000 else 120)
        return "\n".join(res_map[k] for k in sorted(res_map)), sorted(res_map.keys())

    # Step 1: OCR TOC pages (2..4) at 100 DPI to pinpoint exact employment/scorecard page numbers
    toc_pages = [p for p in (2, 3, 4) if p <= n_pages]
    ocr_map = _ocr_pages(toc_pages, dpi=100)
    toc_text = "\n".join(ocr_map.values())

    # Parse TOC page numbers specifically for 就业 / 去向 / 学生发展 / 计分卡 / 基本数据
    candidate_pages: list[int] = []
    for ln in toc_text.splitlines():
        if any(kw in ln for kw in ("就业", "去向", "计分卡", "基本数据", "学生发展", "学习效果", "毕业")):
            nums = re.findall(r"(\d{1,3})\s*$", ln.strip())
            if not nums:
                nums = re.findall(r"[.…·\-—\s]{2,}(\d{1,3})", ln)
            for ns in nums:
                pn = int(ns)
                if 2 <= pn <= n_pages:
                    for off in (1, 2, 0, 3):
                        if 1 <= pn + off <= n_pages:
                            candidate_pages.append(pn + off)

    # Fallback high-probability zone if TOC didn't yield pages
    if not candidate_pages:
        if is_undergrad:
            for frac in (0.72, 0.78, 0.84, 0.90, 0.66, 0.95):
                candidate_pages.append(max(5, min(n_pages, int(n_pages * frac))))
        else:
            for p in (5, 6, 7, 8, n_pages - 3, n_pages - 2, n_pages - 1):
                if 1 <= p <= n_pages:
                    candidate_pages.append(p)

    # Deduplicate preserving priority, cap at 8 extra pages per PDF, stop early on exact dest_rate
    seen = set(toc_pages)
    ordered_cands = []
    for p in candidate_pages:
        if p not in seen and 1 <= p <= n_pages:
            seen.add(p)
            ordered_cands.append(p)
    ordered_cands = ordered_cands[:8]

    dr, _ = extract_precision_dest_rate(toc_text, is_undergrad=is_undergrad)
    scanned_pages = list(toc_pages)
    if dr is None:
        for i in range(0, len(ordered_cands), 2):
            batch = ordered_cands[i : i + 2]
            bm = _ocr_pages(batch, dpi=105)
            ocr_map.update(bm)
            scanned_pages.extend(batch)
            combined = "\n".join(ocr_map[k] for k in sorted(ocr_map))
            dr, _ = extract_precision_dest_rate(combined, is_undergrad=is_undergrad)
            if dr is not None:
                break

    full_text = "\n".join(ocr_map[k] for k in sorted(ocr_map))
    return full_text, sorted(set(scanned_pages))


def load_unique_pending(jsonl_path: pathlib.Path) -> tuple[list[dict], list[dict]]:
    rows = [json.loads(ln) for ln in jsonl_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    no_dest, scanned = {}, {}
    for r in rows:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        title = r.get("title") or ""
        if any(b in title for b in BAD_TITLE_WORDS):
            continue
        if r.get("status") == "pdf_no_dest" and k not in no_dest:
            no_dest[k] = r
        elif r.get("status") == "pdf_scanned" and k not in scanned:
            scanned[k] = r
    return list(no_dest.values()), list(scanned.values())


def main() -> int:
    if "--merge-only" in sys.argv and AUDIT_LOG.exists():
        recs = [json.loads(ln) for ln in AUDIT_LOG.read_text(encoding="utf-8").splitlines() if ln.strip()]
        print(f"[Local Rescue --merge-only] Loaded {len(recs)} records from {AUDIT_LOG}", flush=True)
        return merge_rescued(recs)

    do_a = "--part-b" not in sys.argv
    do_b = "--part-a" not in sys.argv
    t0 = time.time()
    ug_nodest, ug_scanned = load_unique_pending(UG_FETCHED)
    voc_nodest, voc_scanned = load_unique_pending(VOC_FETCHED)
    print(
        f"[Local Rescue] do_a={do_a} do_b={do_b} | "
        f"UG(no_dest={len(ug_nodest)}, scanned={len(ug_scanned)}) | "
        f"VOC(no_dest={len(voc_nodest)}, scanned={len(voc_scanned)})",
        flush=True,
    )

    # Preserve existing audit records from the other part if running --part-a or --part-b
    rescued_records: list[dict[str, Any]] = []
    if AUDIT_LOG.exists() and (not do_a or not do_b):
        for ln in AUDIT_LOG.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            if not do_a and rec.get("mode") == "local_enhanced_pdftotext":
                rescued_records.append(rec)
            elif not do_b and rec.get("mode") == "local_rapidocr":
                rescued_records.append(rec)

    # ---- PART A: Enhanced pdftotext rescue on pdf_no_dest ----
    if do_a:
        for group, is_ug, items in [("UG", True, ug_nodest), ("VOC", False, voc_nodest)]:
            hit_dest = 0
            hit_struct = 0
            for r in items:
                pdf_rel = r.get("local_pdf") or ""
                pdf_path = ROOT / pdf_rel
                if not pdf_rel or not pdf_path.exists():
                    continue
                try:
                    raw_txt = subprocess.check_output(
                        ["pdftotext", str(pdf_path), "-"], stderr=subprocess.DEVNULL, timeout=20
                    ).decode("utf-8", "ignore")
                except Exception:
                    continue

                dr, snip = extract_precision_dest_rate(raw_txt, is_undergrad=is_ug)
                yr = int(r["cohort_year"])
                m_base = (
                    extract_undergrad_metrics(raw_txt, cohort_year=yr)
                    if is_ug
                    else extract_vocational_metrics_v2(raw_txt, index_year=yr)
                )
                m_struct = extract_structural_fields(raw_txt, is_undergrad=is_ug)
                merged = {**m_struct, **{k: v for k, v in m_base.items() if v is not None}}
                if dr is not None:
                    merged["dest_rate"] = dr
                    hit_dest += 1
                elif merged.get("total_graduates") is not None or merged.get("further_study_rate") is not None:
                    hit_struct += 1

                if dr is not None or merged.get("total_graduates") is not None:
                    rescued_records.append({
                        "group": group,
                        "mode": "local_enhanced_pdftotext",
                        "uni_name_cn": r["uni_name_cn"].strip(),
                        "uni_tier": r.get("uni_tier", ""),
                        "province": r.get("province", ""),
                        "cohort_year": yr,
                        "title": r.get("title", ""),
                        "pdf_url": r.get("pdf_url", ""),
                        "page_url": r.get("page_url", ""),
                        "sha256": r.get("sha256", ""),
                        "local_pdf": pdf_rel,
                        "metrics": merged,
                        "audit_snippet": snip,
                    })
            print(
                f"[Part A - {group} pdftotext] Rescued exact dest_rate={hit_dest}/{len(items)} "
                f"(+{hit_struct} structural-only)",
                flush=True,
            )

    # ---- PART B: Fast TOC-guided RapidOCR rescue on pdf_scanned ----
    if do_b:
        from rapidocr_onnxruntime import RapidOCR

        ocr = RapidOCR()
        for group, is_ug, items in [("UG", True, ug_scanned), ("VOC", False, voc_scanned)]:
            hit_dest = 0
            for idx, r in enumerate(items, 1):
                pdf_rel = r.get("local_pdf") or ""
                pdf_path = ROOT / pdf_rel
                if not pdf_rel or not pdf_path.exists():
                    continue
                t_item = time.time()
                ocr_txt, pgs = ocr_pdf_targeted(pdf_path, ocr, is_undergrad=is_ug)
                dr, snip = extract_precision_dest_rate(ocr_txt, is_undergrad=is_ug)
                yr = int(r["cohort_year"])
                m_base = (
                    extract_undergrad_metrics(ocr_txt, cohort_year=yr)
                    if is_ug
                    else extract_vocational_metrics_v2(ocr_txt, index_year=yr)
                )
                m_struct = extract_structural_fields(ocr_txt, is_undergrad=is_ug)
                merged = {**m_struct, **{k: v for k, v in m_base.items() if v is not None}}
                if dr is not None:
                    merged["dest_rate"] = dr
                    hit_dest += 1
                print(
                    f"  [Part B - {group} OCR {idx}/{len(items)}] {r['uni_name_cn']} {yr} "
                    f"| pages_ocrd={len(pgs)} | dt={time.time()-t_item:.1f}s "
                    f"| dest_rate={dr} | grads={merged.get('total_graduates')} | snip={snip[:55]}",
                    flush=True,
                )
                if dr is not None or merged.get("total_graduates") is not None:
                    rescued_records.append({
                        "group": group,
                        "mode": "local_rapidocr",
                        "uni_name_cn": r["uni_name_cn"].strip(),
                        "uni_tier": r.get("uni_tier", ""),
                        "province": r.get("province", ""),
                        "cohort_year": yr,
                        "title": r.get("title", ""),
                        "pdf_url": r.get("pdf_url", ""),
                        "page_url": r.get("page_url", ""),
                        "sha256": r.get("sha256", ""),
                        "local_pdf": pdf_rel,
                        "pages_ocrd": pgs,
                        "metrics": merged,
                        "audit_snippet": snip,
                    })
            print(f"[Part B - {group} RapidOCR] Rescued exact dest_rate={hit_dest}/{len(items)}", flush=True)

    # Save audit log
    with open(AUDIT_LOG, "w", encoding="utf-8") as fout:
        for rec in rescued_records:
            fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"\n[Audit Log Saved] {AUDIT_LOG} ({len(rescued_records)} records, dt={time.time()-t0:.1f}s)", flush=True)

    return merge_rescued(rescued_records)


def merge_rescued(rescued_records: list[dict[str, Any]]) -> int:
    # ---- PART C: Clean merge into Master Panel + Vocational 2024-2025 table ----
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}

    added = upgraded = filled_dest = enriched = 0
    by_yr_dest = Counter()
    voc_new_rows = []

    for rec in rescued_records:
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
        m = rec["metrics"]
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

        if clean_m.get("further_study_rate") is None and clean_m.get("ba_further_study_rate") is not None:
            clean_m["further_study_rate"] = clean_m["ba_further_study_rate"]
        if clean_m.get("ba_further_study_rate") is None and clean_m.get("further_study_rate") is not None:
            clean_m["ba_further_study_rate"] = clean_m["further_study_rate"]

        if clean_m.get("dest_rate") is None and clean_m.get("total_graduates") is None:
            continue

        prefix = "undergrad_quality_campaign_f" if rec["group"] == "UG" else "vocational_2024_2025_campaign_f"
        method_tag = f"{prefix}_{rec['mode']}"

        cur = by_key.get(k)
        if cur is None:
            by_key[k] = {
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec["uni_tier"]),
                "province": reg_map.get(k[0], {}).get("province", rec["province"]),
                "cohort_year": k[1],
                "source_url": rec["pdf_url"] or rec["page_url"],
                "sha256": rec["sha256"] or None,
                "local_archive": rec["local_pdf"] or None,
                "extraction_method": method_tag,
                **clean_m,
            }
            added += 1
            if clean_m.get("dest_rate") is not None:
                by_yr_dest[k[1]] += 1
        elif not is_t1(cur.get("extraction_method", "")):
            cur["source_url"] = rec["pdf_url"] or cur.get("source_url")
            if rec["sha256"]:
                cur["sha256"] = rec["sha256"]
            if rec["local_pdf"]:
                cur["local_archive"] = rec["local_pdf"]
            cur["extraction_method"] = method_tag
            for mk, mv in clean_m.items():
                if mv is not None:
                    cur[mk] = mv
            upgraded += 1
            if clean_m.get("dest_rate") is not None:
                by_yr_dest[k[1]] += 1
        else:
            # Already Tier-1: fill missing dest_rate or missing structural fields!
            ch = False
            if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
                cur["dest_rate"] = clean_m["dest_rate"]
                cur["extraction_method"] = method_tag
                filled_dest += 1
                by_yr_dest[k[1]] += 1
                ch = True
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        if rec["group"] == "VOC" and clean_m.get("dest_rate") is not None:
            voc_new_rows.append({
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec["uni_tier"]),
                "province": reg_map.get(k[0], {}).get("province", rec["province"]),
                "cohort_year": k[1],
                "pdf_url": rec["pdf_url"],
                "page_url": rec["page_url"],
                "pdf_sha256": rec["sha256"],
                "source_method": f"campaign_f_{rec['mode']}",
                **clean_m,
            })

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    for r in out_rows:
        for col in RATE_COLS:
            v = r.get(col)
            if v is not None:
                assert 0.0 <= float(v) <= 1.0, f"Rate out of [0,1]: {r['uni_name_cn']} {r['cohort_year']} {col}={v}"

    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    voc_added_cnt = 0
    if VOC_PQ.exists() and voc_new_rows:
        vdf = pd.read_parquet(VOC_PQ)
        existing = set(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))
        to_add = [vr for vr in voc_new_rows if (vr["uni_name_cn"], int(vr["cohort_year"])) not in existing]
        if to_add:
            vdf2 = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
            vdf2.to_parquet(VOC_PQ, index=False)
            vdf2.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            voc_added_cnt = len(to_add)
        else:
            # Update missing dest_rate in-place if any
            by_vr = {(vr["uni_name_cn"], int(vr["cohort_year"])): vr for vr in voc_new_rows}
            upd = 0
            for idx_v, row_v in vdf.iterrows():
                kk = (row_v["uni_name_cn"], int(row_v["cohort_year"]))
                if kk in by_vr and pd.isna(row_v.get("dest_rate")):
                    vdf.at[idx_v, "dest_rate"] = by_vr[kk]["dest_rate"]
                    upd += 1
            if upd:
                vdf.to_parquet(VOC_PQ, index=False)
                vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
                voc_added_cnt = upd

    print(
        f"\n[Local Rescue MERGE DONE]\n"
        f"  added_new_T1={added} | upgraded_T2_to_T1={upgraded} | filled_missing_T1_dest_rate={filled_dest} | enriched={enriched}\n"
        f"  new_dest_rate_by_year={dict(sorted(by_yr_dest.items()))}\n"
        f"  voc_2024_2025_updated={voc_added_cnt}\n"
        f"  total_panel_rows={len(out_rows)}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
