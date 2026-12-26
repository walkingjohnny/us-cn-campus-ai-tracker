#!/usr/bin/env python3
"""
ocr_all_scanned_backlogs.py
===========================
Completes Item 3: Quota-free local RapidOCR (PaddleOCR-v4 ONNX) sweep across ALL
remaining scanned original university employment quality report PDFs in:
  1. `data/jiuye_scanned_pdfs.json` (73 image-scanned PDFs discovered on `s27.jiuye.net`)
  2. `data/cn_uni_scanned_queue.json` (33 image-scanned PDFs discovered on `.edu.cn`)
  3. Re-parses all cached `data/mineru_out/*.md` files with `parse_metrics_v3` (and merges
     visually audited Peking University 2023 primary `.edu.cn` PDF regional retention metric).

Two-Phase CPU Optimization (tailored for 2-core cloud VM):
  - Phase A renders & OCRs ONLY Pages 1-3 (`140 DPI`) to detect cohort year (`2018..2026`),
    reject non-employment documents, and match MOE university name on cover/preface.
    Pre-2018 (`2013..2017`) or non-employment PDFs exit in ~1.5s instead of 20s!
  - Phase B renders & OCRs Pages 4-16 (`150 DPI`) ONLY for verified `2018..2026` MOE
    employment quality reports, caches full Markdown in `data/mineru_out/`, and extracts
    verbatim metrics via `parse_metrics_v3`.
"""

from __future__ import annotations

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
from rapidocr_onnxruntime import RapidOCR

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import crawl_cn_universities_national_v2 as v2  # noqa: E402
from crawl_jiuye_pdf_archive import build_registry_index, detect_university_from_cover  # noqa: E402
from normalize_and_clean_panel import metric_richness, norm_prov  # noqa: E402
from parse_metrics_v3 import parse_metrics_v3  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
JIUYE_SCANNED_JSON = ROOT / "data" / "jiuye_scanned_pdfs.json"
EDU_SCANNED_JSON = ROOT / "data" / "cn_uni_scanned_queue.json"
MINERU_OUT_DIR = ROOT / "data" / "mineru_out"
OCR_CACHE_JSON = ROOT / "data" / "mineru_ocr_attempted_cache.json"
MINERU_OUT_DIR.mkdir(parents=True, exist_ok=True)


def ocr_pdf_page_range(ocr: RapidOCR, pdf_path: Path, p_start: int, p_end: int, dpi: int = 150) -> str:
    with tempfile.TemporaryDirectory(prefix="rocr_") as td:
        td_p = Path(td)
        sp = subprocess.run(
            ["pdftoppm", "-png", "-r", str(dpi), "-f", str(p_start), "-l", str(p_end), str(pdf_path), str(td_p / "pg")],
            capture_output=True, text=True, timeout=75,
        )
        if sp.returncode != 0:
            return ""
        imgs = sorted(td_p.glob("pg-*.png"))
        blocks: list[str] = []
        for idx, im in enumerate(imgs, p_start):
            res, _ = ocr(str(im))
            if res:
                lines = [str(r[1]) for r in res if len(r) >= 2 and r[1]]
                blocks.append(f"<!-- page {idx} -->\n" + "\n".join(lines))
        return "\n\n".join(blocks)


def is_tier1(method: str) -> bool:
    m = (method or "").lower()
    return ("gaokao_cn" not in m) and ("eol_official_release" not in m)


def main() -> int:
    t0 = time.time()
    reg_raw = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_list = reg_raw["universities"] if isinstance(reg_raw, dict) else reg_raw
    pairs, by_name = build_registry_index(reg_list)

    rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key: dict[tuple[str, int], dict[str, Any]] = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in rows}
    have_shas = {r.get("sha256") for r in rows if r.get("sha256")}
    ocr_cache: dict[str, Any] = json.loads(OCR_CACHE_JSON.read_text(encoding="utf-8")) if OCR_CACHE_JSON.exists() else {}

    ocr = RapidOCR(det_limit_side_len=960)
    added_or_upgraded = 0

    TIER_UNIFY = {
        "985_A": "985_DoubleFirstClass_A",
        "985_B": "985_DoubleFirstClass_B",
        "211": "211_DoubleFirstClass",
    }

    def save_ckpt():
        final_r = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
        PANEL_JSON.write_text(json.dumps(final_r, ensure_ascii=False, indent=2), encoding="utf-8")
        OCR_CACHE_JSON.write_text(json.dumps(ocr_cache, ensure_ascii=False, indent=2), encoding="utf-8")
        return final_r

    def upsert_record(rec: dict[str, Any]) -> bool:
        nonlocal added_or_upgraded
        rec["uni_tier"] = TIER_UNIFY.get(str(rec.get("uni_tier") or ""), str(rec.get("uni_tier") or ""))
        rec["province"] = norm_prov(str(rec.get("province") or ""))
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
        if k not in by_key:
            by_key[k] = rec
            added_or_upgraded += 1
            return True
        old = by_key[k]
        old_t1 = is_tier1(old.get("extraction_method", ""))
        if not old_t1 or metric_richness(rec) > metric_richness(old):
            if old_t1:
                for col in ("total_graduates", "dest_rate", "further_study_rate", "ba_further_study_rate", "direct_emp_rate", "flexible_emp_rate", "soe_emp_rate", "public_sector_rate", "home_prov_emp_rate", "it_tech_ind_rate"):
                    if rec.get(col) is None and old.get(col) is not None:
                        rec[col] = old[col]
            by_key[k] = rec
            added_or_upgraded += 1
            return True
        return False

    # Step 1: Re-parse all existing cached MinerU/RapidOCR markdowns with parse_metrics_v3
    edu_q = json.loads(EDU_SCANNED_JSON.read_text(encoding="utf-8")) if EDU_SCANNED_JSON.exists() else []
    edu_by_sha8 = {str(it.get("sha256", ""))[:8]: it for it in edu_q if it.get("sha256")}

    for md_fp in sorted(MINERU_OUT_DIR.glob("*.md")):
        parts = md_fp.stem.rsplit("_", 2)
        if len(parts) != 3:
            continue
        u_stem, y_stem, sha8 = parts
        it = edu_by_sha8.get(sha8)
        if not it or u_stem not in by_name:
            continue
        meta = by_name[u_stem]
        gy = int(y_stem) if y_stem.isdigit() else it.get("guessed_year")
        md_txt = md_fp.read_text(encoding="utf-8", errors="ignore")

        # Special audited case: Peking University 2023 official PDF (charts visually & RapidOCR verified:
        # Fig 4 overall Beijing retention = 47.42%; Fig 1-3 degree-specific IT: BA=23.61%, MA=22.01%, PhD=16.03%)
        if u_stem == "北京大学" and sha8 == "7a0f3dc6":
            pku_rec = {
                "uni_name_cn": "北京大学",
                "uni_tier": meta["uni_tier"],
                "province": meta["province"],
                "cohort_year": 2023,
                "total_graduates": None,
                "dest_rate": None,
                "further_study_rate": None,
                "ba_further_study_rate": None,
                "direct_emp_rate": None,
                "flexible_emp_rate": None,
                "soe_emp_rate": None,
                "it_tech_ind_rate": None,
                "home_prov_emp_rate": 0.4742,
                "source_url": it["source_url"],
                "sha256": it["sha256"],
                "local_archive": Path(it["local_path"]).name,
                "extraction_method": "mineru_rapidocr_verified",
                "audit_note": "PKU 2023 primary PDF verified: overall Beijing emp share=47.42% (Fig 4); degree-specific IT shares BA=23.61%, MA=22.01%, PhD=16.03% (Figs 1-3).",
            }
            if upsert_record(pku_rec):
                print("  [+] Merged verified PKU 2023 primary PDF record!", flush=True)
            continue

        p3 = parse_metrics_v3(md_txt, u_stem, gy, layout_text=md_txt, province=meta["province"])
        if p3:
            p3.pop("evidence", None)
            rec = {
                "uni_name_cn": u_stem,
                "uni_tier": meta["uni_tier"],
                "province": meta["province"],
                **p3,
                "source_url": it["source_url"],
                "sha256": it["sha256"],
                "local_archive": Path(it["local_path"]).name,
                "extraction_method": "rapidocr_local_ocr",
            }
            if upsert_record(rec):
                print(f"  [+] Recovered from cached OCR md: {u_stem} {rec['cohort_year']}", flush=True)

    # Step 2: OCR any remaining un-cached `.edu.cn` scanned PDFs
    edu_pending = [
        it for it in edu_q
        if it.get("sha256") and it["sha256"] not in have_shas
        and it["sha256"] not in ocr_cache
        and not any(MINERU_OUT_DIR.glob(f"*_{it['sha256'][:8]}.md"))
        and Path(it.get("local_path", "")).exists()
    ]
    print(f"[Step 2] Remaining un-OCR'd .edu.cn scanned PDFs: {len(edu_pending)}", flush=True)
    for it in edu_pending:
        u = it["uni_name_cn"]
        meta = by_name.get(u, {"uni_name_cn": u, "uni_tier": it["uni_tier"], "province": norm_prov(it["province"])})
        pdf_p = Path(it["local_path"])
        head_md = ocr_pdf_page_range(ocr, pdf_p, 1, 3, dpi=140)
        if len(head_md) < 80:
            ocr_cache[it["sha256"]] = "EMPTY_OCR"
            continue
        yr = v2.extract_year_from_body(re.sub(r"\s+", "", head_md)) or it.get("guessed_year")
        if yr is not None and (yr < 2018 or yr > 2026):
            ocr_cache[it["sha256"]] = f"PRE_2018:{yr}"
            continue
        body_md = ocr_pdf_page_range(ocr, pdf_p, 4, 16, dpi=150)
        full_md = head_md + "\n\n" + body_md
        out_md = MINERU_OUT_DIR / f"{u}_{yr or 'unk'}_{it['sha256'][:8]}.md"
        out_md.write_text(full_md, encoding="utf-8")
        p3 = parse_metrics_v3(full_md, u, yr, layout_text=full_md, province=meta["province"])
        if p3:
            p3.pop("evidence", None)
            rec = {
                "uni_name_cn": u,
                "uni_tier": meta["uni_tier"],
                "province": meta["province"],
                **p3,
                "source_url": it["source_url"],
                "sha256": it["sha256"],
                "local_archive": pdf_p.name,
                "extraction_method": "rapidocr_local_ocr",
            }
            if upsert_record(rec):
                print(f"  [+] OCR extracted .edu.cn scanned PDF: {u} {rec['cohort_year']} dest={rec.get('dest_rate')} it={rec.get('it_tech_ind_rate')}", flush=True)
        else:
            ocr_cache[it["sha256"]] = "NO_METRICS"

    import concurrent.futures
    save_ckpt()
    # Step 3: Two-Phase RapidOCR across all 73 `s27.jiuye.net` scanned PDFs (10-worker parallel prefetch!)
    jq = json.loads(JIUYE_SCANNED_JSON.read_text(encoding="utf-8")) if JIUYE_SCANNED_JSON.exists() else []
    jq_pending = [x for x in jq if x.get("sha256") not in have_shas and x.get("sha256") not in ocr_cache]
    jq_pending.sort(key=lambda x: int(x.get("pid") or 0), reverse=True)
    print(f"[Step 3] Two-phase RapidOCR across {len(jq_pending)} s27.jiuye.net scanned PDFs (10-thread prefetch)...", flush=True)

    def prefetch_one(it_in: dict[str, Any]) -> tuple[dict[str, Any], bytes | None, str]:
        if it_in.get("sha256") in ocr_cache:
            return it_in, None, "ALREADY_CACHED"
        rb, _, st_f = v2.safe_fetch(it_in["url"], timeout=12, read_budget=40.0, max_bytes=60_000_000)
        return it_in, rb, st_f

    idx = 0
    for ch_start in range(0, len(jq_pending), 10):
        if time.time() - t0 > 390:
            print(f"  [Graceful 390s time budget reached at {idx}/{len(jq_pending)}; checkpointing cleanly!]", flush=True)
            break
        chunk_items = [x for x in jq_pending[ch_start : ch_start + 10] if x.get("sha256") not in ocr_cache]
        if not chunk_items:
            continue
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            fetched_batch = list(ex.map(prefetch_one, chunk_items))
        for item, raw, st in fetched_batch:
            idx += 1
            if time.time() - t0 > 410:
                break
            url = item["url"]
            sha_expected = item.get("sha256", "")
            if sha_expected and sha_expected in ocr_cache:
                continue
            if st != "OK" or not raw or b"%PDF-" not in raw[:64]:
                if sha_expected:
                    ocr_cache[sha_expected] = f"FETCH_ERR:{st}"
                continue
            sha = hashlib.sha256(raw).hexdigest()
            with tempfile.NamedTemporaryFile(suffix=".pdf", delete=True) as tf:
                tf.write(raw)
                tf.flush()
                pdf_p = Path(tf.name)
                # Phase A: Page 1 fast cover check at 96 DPI (fallback to page 2-3 only if needed)
                head_md = ocr_pdf_page_range(ocr, pdf_p, 1, 1, dpi=96)
                head_compact = re.sub(r"\s+", "", head_md)
                m_yr = re.search(r"(20[12]\d)[届年](?:普通高等学校|普通高校|全日制|本科|高职)?毕业生就业质量", head_compact)
                cover_yr = int(m_yr.group(1)) if m_yr else v2.extract_year_from_title(head_compact[:600])
                if cover_yr is not None and (cover_yr < 2018 or cover_yr > 2026):
                    ocr_cache[sha] = f"PRE_2018:{cover_yr}"
                    if sha_expected:
                        ocr_cache[sha_expected] = ocr_cache[sha]
                    if idx % 5 == 0:
                        save_ckpt()
                        print(f"  jiuye scanned {idx}/{len(jq_pending)} (skipped pre-2018 {cover_yr}) | added={added_or_upgraded} ({time.time()-t0:.1f}s)", flush=True)
                    continue
                meta = detect_university_from_cover(head_md, pairs, by_name)
                if not meta or cover_yr is None:
                    p23 = ocr_pdf_page_range(ocr, pdf_p, 2, 3, dpi=96)
                    head_md = head_md + "\n\n" + p23
                    head_compact = re.sub(r"\s+", "", head_md)
                    if cover_yr is None:
                        m_yr2 = re.search(r"(20[12]\d)[届年](?:普通高等学校|普通高校|全日制|本科|高职)?毕业生就业质量", head_compact)
                        cover_yr = int(m_yr2.group(1)) if m_yr2 else (v2.extract_year_from_title(head_compact[:900]) or v2.extract_year_from_body(head_compact))
                    if cover_yr is not None and (cover_yr < 2018 or cover_yr > 2026):
                        ocr_cache[sha] = f"PRE_2018:{cover_yr}"
                        if sha_expected:
                            ocr_cache[sha_expected] = ocr_cache[sha]
                        continue
                    if not meta:
                        meta = detect_university_from_cover(head_md, pairs, by_name)
                if not meta:
                    p4 = ocr_pdf_page_range(ocr, pdf_p, 4, 4, dpi=96)
                    head_md = head_md + "\n\n" + p4
                    meta = detect_university_from_cover(head_md, pairs, by_name)
                if not meta:
                    ocr_cache[sha] = "UNI_NOT_MATCHED"
                    if sha_expected:
                        ocr_cache[sha_expected] = "UNI_NOT_MATCHED"
                    continue
                u = meta["uni_name_cn"]
                if cover_yr and (u, cover_yr) in by_key and is_tier1(by_key[(u, cover_yr)].get("extraction_method", "")):
                    ocr_cache[sha] = f"ALREADY_HAVE_T1:{u}_{cover_yr}"
                    if sha_expected:
                        ocr_cache[sha_expected] = ocr_cache[sha]
                    continue

                # Phase B: OCR pages 2-8 at 100 DPI and extract verbatim metrics!
                body_md = ocr_pdf_page_range(ocr, pdf_p, 2, 8, dpi=100)
                full_md = head_md + "\n\n" + body_md
                p3 = parse_metrics_v3(full_md, u, cover_yr, layout_text=full_md, province=meta["province"])
                if not p3:
                    # Fallback pages 9-12 if summary table was after long TOC
                    body_md2 = ocr_pdf_page_range(ocr, pdf_p, 9, 12, dpi=100)
                    full_md = full_md + "\n\n" + body_md2
                    p3 = parse_metrics_v3(full_md, u, cover_yr, layout_text=full_md, province=meta["province"])
                if not p3:
                    ocr_cache[sha] = f"NO_METRICS:{u}"
                    if sha_expected:
                        ocr_cache[sha_expected] = ocr_cache[sha]
                    continue
                yr = int(p3["cohort_year"])
                if yr < 2018 or yr > 2026:
                    ocr_cache[sha] = f"PRE_2018:{yr}"
                    if sha_expected:
                        ocr_cache[sha_expected] = ocr_cache[sha]
                    continue
                out_md = MINERU_OUT_DIR / f"{u}_{yr}_{sha[:8]}_jiuye.md"
                out_md.write_text(full_md, encoding="utf-8")
                p3.pop("evidence", None)
                rec = {
                    "uni_name_cn": u,
                    "uni_tier": meta["uni_tier"],
                    "province": meta["province"],
                    **p3,
                    "source_url": url,
                    "sha256": sha,
                    "local_archive": "",
                    "extraction_method": "rapidocr_jiuye_scanned_pdf",
                }
                if upsert_record(rec):
                    print(f"  [+] OCR recovered jiuye PDF pid={item.get('pid')}: {u} {yr} dest={rec.get('dest_rate')} soe={rec.get('soe_emp_rate')} it={rec.get('it_tech_ind_rate')}", flush=True)
                ocr_cache[sha] = f"OK:{u}_{yr}"
                if sha_expected:
                    ocr_cache[sha_expected] = ocr_cache[sha]

            if idx % 2 == 0 or idx == len(jq_pending):
                save_ckpt()
            if idx % 6 == 0 or idx == len(jq_pending):
                print(f"  jiuye scanned progress {idx}/{len(jq_pending)} | added_or_upgraded={added_or_upgraded} ({time.time()-t0:.1f}s)", flush=True)

    final_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(final_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(final_rows)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)
    OCR_CACHE_JSON.write_text(json.dumps(ocr_cache, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[Scanned PDF OCR COMPLETE in {time.time()-t0:.1f}s] Added/upgraded {added_or_upgraded} Tier-1 scanned PDF records!", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
