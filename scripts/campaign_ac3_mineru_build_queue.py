#!/usr/bin/env python3
"""
campaign_ac3_mineru_build_queue.py
==================================
Collects ALL Campaign AC WeChat infographic PDFs (and any scanned `.edu.cn` PDFs in
`data/campaign_ac/ac1_curated_edu/`) into `data/campaign_ac/ac3_mineru_queue.json`,
verifying `%PDF` magic bytes & `%%EOF` tail, and deduplicating by `(uni_name_cn, cohort_year)`
preferring higher-page-count sliced versions (from Wave 2 / upgraded AC1).
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import subprocess

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_Q = ROOT / "data" / "campaign_ac" / "ac3_mineru_queue.json"


def _valid_pdf(fp: pathlib.Path) -> bool:
    if not fp.exists() or fp.stat().st_size < 1000:
        return False
    data = fp.read_bytes()
    return data[:4] == b"%PDF" and b"%%EOF" in data[-4096:]


def main() -> None:
    best_by_key: dict[tuple[str, int], dict] = {}

    # 1. Read AC1, AC2 Wave 1, AC2 Wave 2 JSONLs (prefer Wave 2 / AC1 sliced PDFs!)
    for src_name, jf in [
        ("ac2_w1", ROOT / "data/campaign_ac/ac2/ac2_wechat_fetched.jsonl"),
        ("ac1", ROOT / "data/campaign_ac/ac1/ac1_wechat_fetched.jsonl"),
        ("ac2_w2", ROOT / "data/campaign_ac/ac2_wave2/ac2_wave2_wechat_fetched.jsonl"),
    ]:
        if not jf.exists():
            continue
        for ln in jf.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            la = r.get("local_archive", "")
            if not la.endswith(".pdf"):
                continue
            fp = ROOT / la
            if not _valid_pdf(fp):
                print(f"  [SKIP INVALID PDF] {la}")
                continue
            key = (r["uni_name_cn"], int(r["cohort_year"]))
            pages = int(r.get("img_pages") or 0)
            prev = best_by_key.get(key)
            if prev is None or pages >= int(prev.get("img_pages") or 0):
                best_by_key[key] = {
                    "group": r.get("group", "UG"),
                    "uni_name_cn": r["uni_name_cn"],
                    "uni_tier": r.get("uni_tier", ""),
                    "province": r.get("province", ""),
                    "cohort_year": int(r["cohort_year"]),
                    "source_url": r.get("source_url", ""),
                    "referrer_edu_url": r.get("referrer_edu_url", ""),
                    "wechat_account": r.get("wechat_account", ""),
                    "wechat_title": r.get("wechat_title", ""),
                    "sha256": r.get("sha256") or hashlib.sha256(fp.read_bytes()).hexdigest(),
                    "local_archive": la,
                    "img_pages": pages,
                    "status": "pdf_imggallery",
                    "via": src_name,
                }

    # 2. Also check any scanned PDFs in ac1_curated_edu/ (pdftotext < 150 chars)
    cur_dir = ROOT / "data/campaign_ac/ac1_curated_edu"
    reg = {r["uni_name_cn"]: r for r in json.loads((ROOT / "data/cn_master_university_registry.json").read_text(encoding="utf-8"))}
    if cur_dir.exists():
        for fp in sorted(cur_dir.glob("*.pdf")):
            if not _valid_pdf(fp):
                continue
            txt = subprocess.run(["pdftotext", str(fp), "-"], capture_output=True, text=True).stdout
            if len(txt.strip()) >= 150:
                continue
            parts = fp.stem.split("_")
            uni, yr = parts[0], int(parts[1])
            ri = reg.get(uni, {})
            key = (uni, yr)
            if key not in best_by_key:
                best_by_key[key] = {
                    "group": "UG" if ri.get("level") == "本科" else "VOC",
                    "uni_name_cn": uni,
                    "uni_tier": ri.get("uni_tier", ""),
                    "province": ri.get("province", ""),
                    "cohort_year": yr,
                    "source_url": "",
                    "sha256": hashlib.sha256(fp.read_bytes()).hexdigest(),
                    "local_archive": str(fp.relative_to(ROOT)),
                    "img_pages": 0,
                    "status": "pdf_scanned",
                    "via": "ac1_curated_edu",
                }

    q = sorted(best_by_key.values(), key=lambda x: (x["uni_name_cn"], x["cohort_year"]))
    OUT_Q.write_text(json.dumps(q, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[AC3 QUEUE BUILT] {len(q)} verified PDFs ready for MinerU VLM -> {OUT_Q}")
    for it in q:
        print(f"  -> {it['uni_name_cn']} {it['cohort_year']} | via={it['via']} | pages={it['img_pages']} | {it['local_archive']}")


if __name__ == "__main__":
    main()
