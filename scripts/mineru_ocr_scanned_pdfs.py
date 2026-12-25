#!/usr/bin/env python3
"""
mineru_ocr_scanned_pdfs.py
==========================
Batch OCR pipeline using MinerU 4.5.3 (`mineru parse --remote`) for image-scanned
Chinese university `.edu.cn` 《毕业生就业质量年度报告》 PDFs.

Workflow:
  1. Loads `data/cn_uni_scanned_queue.json` (populated by Wave-2 crawler whenever a valid
     non-encrypted employment PDF has < 250 extractable Chinese chars via `pdftotext`).
  2. Runs MinerU 4.5.3 (`--remote --pages 1-20`, where Chapters 1-2 summary stats live)
     concurrently (4 workers) to produce clean Markdown with preserved tables.
  3. Flattens Markdown tables cleanly and applies the audit-hardened extractor
     (`parse_metrics_hardened`) with zero fabrication & verbatim evidence logging.
  4. Merges newly extracted school-years into `config/cn_uni_employment_panel.json`,
     `data/cn_uni_employment_panel_expanded.{csv,parquet}`, and `data/cn_uni_crawl_audit.json`.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import json
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from crawl_cn_universities_wave2 import parse_metrics_hardened  # noqa: E402

MINERU_BIN = Path("/home/antigravity/.venvs/mineru/bin/mineru")
SCANNED_QUEUE_JSON = ROOT / "data" / "cn_uni_scanned_queue.json"
MINERU_OUT_DIR = ROOT / "data" / "mineru_out"
MINERU_OUT_DIR.mkdir(parents=True, exist_ok=True)
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"


def ensure_mineru_server():
    r = subprocess.run([str(MINERU_BIN), "server", "status"], capture_output=True, text=True)
    if r.returncode != 0:
        subprocess.run([str(MINERU_BIN), "server", "start"], check=True)
        time.sleep(2)


def clean_markdown_for_regex(md: str) -> str:
    """Convert MinerU Markdown + HTML tables into clean text while preserving label->number adjacency."""
    # Strip HTML tags inside MinerU HTML tables (<td>label</td><td>12.34%</td> -> label 12.34%)
    txt = re.sub(r"</?(?:table|thead|tbody|tr|th|td|br|p|span|div|strong|b|em)[^>]*>", " ", md, flags=re.I)
    # Strip Markdown table pipes and formatting
    txt = re.sub(r"[|*#`>_]", " ", txt)
    txt = re.sub(r"\s+", " ", txt)
    return txt


def ocr_one(item: dict[str, Any]) -> dict[str, Any]:
    pdf_path = Path(item["local_path"])
    uni = item["uni_name_cn"]
    tier = item["uni_tier"]
    prov = item["province"]
    sha = item["sha256"]
    gy = item.get("guessed_year")
    out_md = MINERU_OUT_DIR / f"{uni}_{gy or 'unk'}_{sha[:8]}.md"

    result = {
        "uni_name_cn": uni,
        "source_url": item["source_url"],
        "sha256": sha,
        "status": "FAILED",
        "record": None,
        "evidence": None,
        "md_chars": 0,
    }
    if not pdf_path.exists():
        result["status"] = "FILE_MISSING"
        return result

    if not out_md.exists() or out_md.stat().st_size < 300:
        parse_target = pdf_path
        sliced_tmp = None
        try:
            sliced_candidate = MINERU_OUT_DIR / f"_slice_{sha[:8]}.pdf"
            slice_code = (
                "import sys; from pypdf import PdfReader, PdfWriter; "
                "rd = PdfReader(sys.argv[1]); "
                "n = len(rd.pages); "
                "import os; sz = os.path.getsize(sys.argv[1]); "
                "if n > 16 or sz > 5_000_000:\n"
                "  w = PdfWriter()\n"
                "  for i in range(min(16, n)): w.add_page(rd.pages[i])\n"
                "  with open(sys.argv[2], 'wb') as f: w.write(f)\n"
                "  print('SLICED', n, min(16, n))\n"
            )
            sp = subprocess.run(
                ["/home/antigravity/.venvs/mineru/bin/python", "-c", slice_code, str(pdf_path), str(sliced_candidate)],
                capture_output=True, text=True, timeout=30,
            )
            if sp.returncode == 0 and sliced_candidate.exists() and sliced_candidate.stat().st_size > 1000:
                sliced_tmp = sliced_candidate
                parse_target = sliced_tmp
        except Exception:
            parse_target = pdf_path

        try:
            proc = None
            for attempt in range(2):
                proc = subprocess.run(
                    [
                        str(MINERU_BIN), "parse", str(parse_target),
                        "--remote", "--pages", "all", "--wait", "240",
                        "-o", str(out_md),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=260,
                )
                if proc.returncode == 0 and out_md.exists() and out_md.stat().st_size >= 300:
                    break
                time.sleep(4)
            if proc is None or proc.returncode != 0 or not out_md.exists():
                err_txt = ((proc.stderr or proc.stdout).strip()[:120]) if proc else "NO_PROC"
                result["status"] = f"MINERU_ERR:{err_txt}"
                return result
        except Exception as exc:
            result["status"] = f"MINERU_EXC:{type(exc).__name__}"
            return result
        finally:
            if sliced_tmp and sliced_tmp.exists():
                sliced_tmp.unlink(missing_ok=True)

    md_text = out_md.read_text(encoding="utf-8", errors="ignore")
    result["md_chars"] = len(md_text)
    cleaned = clean_markdown_for_regex(md_text)
    parsed = parse_metrics_hardened(cleaned, uni, gy)
    if parsed is None:
        result["status"] = "OCR_OK_NO_METRICS"
        return result

    ev = parsed.pop("evidence", {})
    rec = {
        "uni_name_cn": uni,
        "uni_tier": tier,
        "province": prov,
        **parsed,
        "source_url": item["source_url"],
        "sha256": sha,
        "local_archive": pdf_path.name,
        "extraction_method": "mineru_4.5.3_ocr",
    }
    result["status"] = "EXTRACTED_VIA_MINERU"
    result["record"] = rec
    result["evidence"] = ev
    return result


def main() -> int:
    t0 = time.time()
    ensure_mineru_server()

    if not SCANNED_QUEUE_JSON.exists():
        print("No scanned queue found at", SCANNED_QUEUE_JSON)
        return 0

    queue: list[dict[str, Any]] = json.loads(SCANNED_QUEUE_JSON.read_text(encoding="utf-8"))
    existing: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in existing}
    have_unis = {r["uni_name_cn"] for r in existing}

    # Prioritize universities NOT yet in panel, then 985/211 schools
    def prio(it: dict[str, Any]) -> tuple[int, int, int]:
        is_new_uni = 1 if it["uni_name_cn"] not in have_unis else 0
        is_top = 1 if ("985" in it["uni_tier"] or "211" in it["uni_tier"]) else 0
        yr = it.get("guessed_year") or 0
        return (is_new_uni, is_top, yr)

    queue.sort(key=prio, reverse=True)
    # Process up to 35 scanned PDFs per batch
    batch = queue[:35]
    print(f"[MinerU OCR] Queue total={len(queue)}, running MinerU 4.5.3 on top {len(batch)} scanned PDFs (2 workers)...", flush=True)

    ocr_audit: list[dict[str, Any]] = []
    added = 0
    new_unis_added: set[str] = set()

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        futs = {ex.submit(ocr_one, it): it for it in batch}
        done = 0
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            r = fut.result()
            ocr_audit.append({
                "uni_name_cn": r["uni_name_cn"],
                "sha256": r["sha256"][:12],
                "status": r["status"],
                "md_chars": r["md_chars"],
                "evidence": r["evidence"],
            })
            rec = r["record"]
            if rec:
                key = (rec["uni_name_cn"], int(rec["cohort_year"]))
                if key not in have_keys:
                    have_keys.add(key)
                    existing.append(rec)
                    added += 1
                    if rec["uni_name_cn"] not in have_unis:
                        new_unis_added.add(rec["uni_name_cn"])
                print(f"  [{done}/{len(batch)}] OK {rec['uni_name_cn']} {rec['cohort_year']} | tg={rec['total_graduates']} dest={rec['dest_rate']} it={rec['it_tech_ind_rate']} fs_ba={rec['ba_further_study_rate']}", flush=True)
            else:
                print(f"  [{done}/{len(batch)}] {r['status']} {r['uni_name_cn']} (md={r['md_chars']}c)", flush=True)

    existing.sort(key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(existing, ensure_ascii=False, indent=2), encoding="utf-8")

    df = pd.DataFrame(existing)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8")) if AUDIT_JSON.exists() else {}
    audit["mineru_ocr_finished_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    audit["mineru_ocr_elapsed_sec"] = round(time.time() - t0, 1)
    audit["mineru_ocr_attempted"] = len(batch)
    audit["mineru_ocr_added_records"] = added
    audit["mineru_ocr_new_universities"] = sorted(new_unis_added)
    audit["mineru_ocr_details"] = ocr_audit
    audit["total_verified_universities"] = int(df["uni_name_cn"].nunique())
    audit["total_verified_school_years"] = int(len(df))
    audit["provinces_covered"] = int(df["province"].nunique())
    audit["tier_breakdown"] = {str(k): int(v) for k, v in df.groupby("uni_tier")["uni_name_cn"].nunique().items()}
    audit["year_breakdown"] = {str(k): int(v) for k, v in df["cohort_year"].value_counts().sort_index().items()}
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\n[MinerU OCR DONE in {time.time()-t0:.1f}s]")
    print(f"  MinerU added {added} reports ({len(new_unis_added)} brand-new unis: {sorted(new_unis_added)})")
    print(f"  Grand Total: {df['uni_name_cn'].nunique()} unis | {len(df)} reports | {df['province'].nunique()} provinces")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
