#!/usr/bin/env python3
"""
campaign_ab5_zerot1_and_spa_followup.py
=======================================
Campaign AB5: Zero-T1 Vocational Breakthroughs + Elite-141 Central Conservatory of Music +
Xiamen Univ 2025 SPA + Tongji Univ 2025 Official Link!
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import sys
import time
import urllib.parse
from collections import Counter
from typing import Any

import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_ab34_curated_2024_2025_harvester import (
    _assemble_gallery_pdf,
    _download_intact,
    _extract_html_report,
    _process_target,
    _run_spa_targets,
)
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_ab" / "ab5"
FETCH_JSONL = OUT_DIR / "ab5_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"
VOC_HTML_DIR = OUT_DIR / "voc_html"

# Temporarily override output dirs in ab34 helper? Better: move or pass via helper wrapper!
import campaign_ab34_curated_2024_2025_harvester as ab34

TARGETS = [
    ("上海南湖职业技术学院", "VOC", "gallery", 2025, ["https://xxgk.shnhvtc.edu.cn/info/1289/4376.htm"]),
    ("上海南湖职业技术学院", "VOC", "gallery", 2024, ["https://xxgk.shnhvtc.edu.cn/info/1289/4375.htm"]),
    ("甘孜职业学院", "VOC", "column", 0, ["https://www.scgzzyxy.com/list.html?id=38"]),
    ("防城港职业技术学院", "VOC", "column", 0, ["https://www.fcgzy.edu.cn/xxgk/gknb/"]),
    ("宁夏建设职业技术学院", "VOC", "article", 2021, ["https://www.nxjy.edu.cn/info/1116/4349.htm"]),
    ("中央音乐学院", "UG", "column", 0, [
        "https://www.ccom.edu.cn/jgk/dzgljg/xsjyzdzx/jyzlbg.htm",
        "https://www.ccom.edu.cn/jgk/jxkygldw/jwc/jxzljk/jxzlbg.htm",
    ]),
    ("中央音乐学院", "UG", "article", 2024, ["https://www.ccom.edu.cn/info/17741/245541.htm"]),
]

SPA_TARGETS = [
    ("厦门大学", "UG", "spa", 2025, ["https://jy.xmu.edu.cn/news/view/aid/583858/tag/xxgk"]),
]


def main() -> None:
    t0 = time.time()
    for d in (OUT_DIR, UG_PDF_DIR, UG_DOC_DIR, UG_HTML_DIR, VOC_PDF_DIR, VOC_DOC_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    ab34.UG_PDF_DIR = UG_PDF_DIR
    ab34.UG_DOC_DIR = UG_DOC_DIR
    ab34.UG_HTML_DIR = UG_HTML_DIR
    ab34.VOC_PDF_DIR = VOC_PDF_DIR
    ab34.VOC_DOC_DIR = VOC_DOC_DIR
    ab34.VOC_HTML_DIR = VOC_HTML_DIR

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    all_hits: list[dict[str, Any]] = []
    stats: Counter[str] = Counter()
    for item in TARGETS:
        try:
            recs = _process_target(item, reg_map, t1_dest)
        except Exception as e:
            print(f"  [AB5-ERR] {item[0]}: {e}", flush=True)
            recs = []
        for r in recs:
            all_hits.append(r)
            stats[r["status"]] += 1
            print(f"  [AB5-HIT] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | {r['status']} | dest={r.get('dest_rate')} | {r['source_url'][-60:]}", flush=True)

    spa_hits = _run_spa_targets(SPA_TARGETS, reg_map, t1_dest)
    for r in spa_hits:
        all_hits.append(r)
        stats[r["status"]] += 1
        print(f"  [AB5-SPA] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | {r['status']} | dest={r.get('dest_rate')} | {r['source_url'][-60:]}", flush=True)

    with FETCH_JSONL.open("w", encoding="utf-8") as fj:
        for r in all_hits:
            fj.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(f"[AB5 COMPLETE in {time.time() - t0:.1f}s] total_hits={len(all_hits)} stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
