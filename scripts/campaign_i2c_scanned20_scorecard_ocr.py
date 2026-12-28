#!/usr/bin/env python3
"""
Campaign I-2C: Targeted Scorecard-Page RapidOCR on the 20 genuinely scanned (tlen<300)
historical tech_net_cn vocational PDFs (first 5 + last 6 pages at 130 DPI), applying
our exact upgraded scorecard ratio + 2-col + precision dest_rate extractor.
Complements the 6 MinerU v4 Cloud VLM batches (which remain persisted in voc345_mineru_batches.json
for full-document cloud VLM harvest once MinerU's queue drains).
"""
from __future__ import annotations

import json
import pathlib
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter

import pandas as pd
from rapidocr_onnxruntime import RapidOCR

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_i2_scorecard_2col_rescue import GRAD_1COL_RE, GRAD_PAIR_RE, RATE_1COL_RE, RATE_2COL_RE
from rescue_campaign_f_pending_local import RATE_COLS

LOCAL_JSONL = ROOT / "data" / "campaign_i" / "voc345" / "voc345_local_pass.jsonl"
OUT_JSONL = ROOT / "data" / "campaign_i" / "voc345" / "voc345_scanned20_ocr.jsonl"
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"


def get_page_count(pdf_path: pathlib.Path) -> int:
    try:
        out = subprocess.check_output(["pdfinfo", str(pdf_path)], text=True, errors="ignore", timeout=10)
        for ln in out.splitlines():
            if ln.startswith("Pages:"):
                return int(ln.split(":")[1].strip())
    except Exception:
        pass
    return 0


def ocr_pages(ocr: RapidOCR, pdf_path: pathlib.Path, page_nums: list[int]) -> str:
    texts = []
    with tempfile.TemporaryDirectory() as td:
        for pg in page_nums:
            pref = str(pathlib.Path(td) / f"p{pg}")
            try:
                subprocess.run(
                    ["pdftoppm", "-png", "-r", "130", "-f", str(pg), "-l", str(pg), str(pdf_path), pref],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=15,
                )
            except Exception:
                continue
            for img in sorted(pathlib.Path(td).glob(f"p{pg}*.png")):
                try:
                    res, _ = ocr(str(img))
                    if res:
                        texts.append("\n".join(str(x[1]) for x in res))
                except Exception:
                    pass
    return "\n".join(texts)


def main() -> int:
    rows = [json.loads(ln) for ln in LOCAL_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]
    sc = [r for r in rows if r["status"] == "scanned" and r.get("local_pdf")]
    print(f"[I-2C Scanned-20 Targeted OCR] Processing {len(sc)} genuinely scanned vocational PDFs...", flush=True)

    ocr = RapidOCR()
    t0 = time.time()
    results = []
    cnt = Counter()
    for idx, r in enumerate(sc, 1):
        p = ROOT / r["local_pdf"]
        yr = int(r["cohort_year"])
        npg = get_page_count(p)
        if npg <= 1:
            cnt["corrupt_1page"] += 1
            print(f"  [{idx}/{len(sc)}] {r['uni_name_cn']} {yr}: skip ({npg} page)", flush=True)
            continue
        # Target MOE 表1/表2 scorecard pages: first 5 + last 6 pages
        pages = sorted(set(list(range(1, min(6, npg + 1))) + list(range(max(1, npg - 5), npg + 1))))
        raw_txt = ocr_pages(ocr, p, pages)
        m, snip = parse_text_upgraded(raw_txt, yr, is_ug=False)
        flat = re.sub(r"\s+", " ", re.sub(r"(?<=[\u4e00-\u9fff])[ \t]+(?=[\u4e00-\u9fff])", "", raw_txt).replace("％", "%"))
        # Also apply 2-col scorecard rules if dest_rate still None
        if m.get("dest_rate") is None:
            mg = GRAD_PAIR_RE.search(flat)
            if mg and mg.group(2).isdigit() and mg.group(4).isdigit():
                gc, ec = int(mg.group(2)), int(mg.group(4))
                if 30 <= gc <= 40000 and 0 < ec <= gc and 0.55 <= ec / gc <= 1.0:
                    m["dest_rate"] = round(ec / gc, 4)
                    m["total_graduates"] = gc
                    snip = mg.group(0)[:100]
            if m.get("dest_rate") is None:
                m2 = RATE_2COL_RE.search(flat)
                if m2 and 55.0 <= float(m2.group(2)) <= 100.0:
                    m["dest_rate"] = round(float(m2.group(2)) / 100.0, 4)
                    snip = m2.group(0)[:100]
            if m.get("dest_rate") is None:
                m1 = RATE_1COL_RE.search(flat)
                if m1 and 55.0 <= float(m1.group(1)) <= 100.0:
                    m["dest_rate"] = round(float(m1.group(1)) / 100.0, 4)
                    snip = m1.group(0)[:100]

        st = "ocr_ok" if m.get("dest_rate") is not None else ("ocr_zero_grad" if re.search(r"无毕业生|尚无毕业生|尚未有毕业生|毕业生人数.{0,8}0", flat) else "ocr_no_dest")
        cnt[st] += 1
        rec = {
            "uni_name_cn": r["uni_name_cn"],
            "cohort_year": yr,
            "pages_scanned": len(pages),
            "ocr_len": len(raw_txt),
            "status": st,
            "metrics": m,
            "snip": snip,
        }
        results.append(rec)
        print(f"  [{idx}/{len(sc)}] dt={time.time()-t0:.1f}s | {r['uni_name_cn']} {yr}: {st} dest={m.get('dest_rate')} grads={m.get('total_graduates')} (ocr_len={len(raw_txt)})", flush=True)

    with open(OUT_JSONL, "w", encoding="utf-8") as fout:
        for rec in results:
            fout.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # Merge ocr_ok cleanly into panel
    ok_map = {(rec["uni_name_cn"].strip(), int(rec["cohort_year"])): rec for rec in results if rec["status"] == "ocr_ok"}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    filled = 0
    for r in panel:
        k = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        if k in ok_map and r.get("dest_rate") is None:
            m = ok_map[k]["metrics"]
            dr = float(m["dest_rate"])
            if dr > 1.0:
                dr /= 100.0
            if 0.55 <= dr <= 1.0:
                r["dest_rate"] = round(dr, 4)
                r["extraction_method"] = "tech_net_cn_official_ocr_i2_scorecard"
                filled += 1
            for mk, mv in m.items():
                if mv is not None and mk != "dest_rate" and r.get(mk) is None:
                    if mk in RATE_COLS:
                        fv = float(mv) / 100.0 if float(mv) > 1.0 else float(mv)
                        if 0.0 <= fv <= 1.0:
                            r[mk] = round(fv, 4)
                    elif mk == "monthly_income_rmb":
                        fv = float(mv)
                        if 1200.0 <= fv <= 35000.0:
                            r[mk] = round(fv, 2)
                    else:
                        r[mk] = mv

    if filled:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    print(f"[I-2C Scanned-20 DONE in {time.time()-t0:.1f}s] {dict(cnt)} | filled_dest_rate={filled}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
