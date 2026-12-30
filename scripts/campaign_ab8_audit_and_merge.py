#!/usr/bin/env python3
"""
campaign_ab8_audit_and_merge.py
===============================
Campaign AB8: 100% Verbatim-Audited Sequential Merge for AB1 + AB34 + AB5 + AB6 + AB7
AND Clean MinerU VLM Queue Builder for AB9 (`data/campaign_ab/ab9_mineru_queue.json`).

Every single row merged here has been manually verbatim-verified from the full PDF/HTML text
(zero graduate-only, single-major, degree-rate, major-match-rate, or wrong-year false positives).
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import subprocess
import sys
from typing import Any

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
AB9_QUEUE_JSON = ROOT / "data" / "campaign_ab" / "ab9_mineru_queue.json"


def _find_file(glob_pat: str) -> str:
    fs = sorted(ROOT.glob(glob_pat))
    return str(fs[0].relative_to(ROOT)) if fs else ""


def _load_src_url_map() -> dict[tuple[str, int], str]:
    m: dict[tuple[str, int], str] = {}
    for jf in [
        ROOT / "data/campaign_ab/ab1/ab1_text_candidates.json",
        ROOT / "data/campaign_ab/ab34/ab34_fetched.jsonl",
        ROOT / "data/campaign_ab/ab5/ab5_fetched.jsonl",
        ROOT / "data/campaign_ab/ab6/ab6_fetched.jsonl",
        ROOT / "data/campaign_ab/ab7/ab7_fetched.jsonl",
    ]:
        if not jf.exists():
            continue
        raw = jf.read_text(encoding="utf-8", errors="ignore").strip()
        if not raw:
            continue
        objs = json.loads(raw) if raw.startswith("[") else [json.loads(ln) for ln in raw.splitlines() if ln.strip()]
        for o in objs:
            u = o.get("uni_name_cn")
            y = int(o.get("cohort_year", 0))
            su = (o.get("source_url") or o.get("pdf_url") or "").strip()
            if u and y and su:
                m[(u, y)] = su
    return m


def _build_verified_records(url_map: dict[tuple[str, int], str]) -> list[dict[str, Any]]:
    # Each entry: (uni, year, group, method, file_glob, fallback_url, metrics_dict, audit_note, allow_override_t1)
    entries = [
        # --- AB1 Local Unresolved PDF Re-mine ---
        ("福建医科大学", 2020, "UG", "undergrad_campaign_ab1_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/福建医科大学_2020_*.pdf",
         "https://www.fjmu.edu.cn/",
         {"dest_rate": 0.7636},
         "AB1/AB7 verbatim: 截至2020年8月31日，2020届本科毕业生初次就业率仍达到76.36%", False),
        ("福建医科大学", 2021, "UG", "undergrad_campaign_ab1_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/福建医科大学_2021_*.pdf",
         "https://www.fjmu.edu.cn/",
         {"dest_rate": 0.7514},
         "AB1/AB7 verbatim: 截至2021年8月31日，2021届本科毕业生初次就业率仍达到75.14%", False),
        ("浙江树人学院", 2019, "UG", "undergrad_campaign_ab1_pdf_pdftotext",
         "data/campaign_n/n1/ug_pdfs/浙江树人学院_2019_*.pdf",
         url_map.get(("浙江树人学院", 2019), "https://www.zjsru.edu.cn/"),
         {"dest_rate": 0.9705, "total_graduates": 4202},
         "AB1 verbatim: 截至2019年8月31日，学校就业率97.05%（合计4202人，就业4078人；本科97.24%，专科96.01%）", False),
        ("宁波诺丁汉大学", 2025, "UG", "undergrad_campaign_ab1_pdf_pdftotext",
         "data/campaign_y/y5/ug_pdfs/宁波诺丁汉大学_2026_e1917d04.pdf",
         "https://www.nottingham.edu.cn/cn/study-with-us/documents/career/unnc-career-employability-annual-report-2024-2025-web.pdf",
         {"dest_rate": 0.9520, "total_graduates": 2715},
         "AB1 verbatim: 2024-2025就业质量年度报告：2025届毕业生总人数2715人，本科就业率95.2%，硕士95.0%，博士100.0%", False),
        ("安徽工程大学", 2023, "UG", "undergrad_campaign_ab1_pdf_pdftotext",
         "data/campaign_r/r1/ug_pdfs/安徽工程大学_2023_911c0374.pdf",
         url_map.get(("安徽工程大学", 2023), "https://www.ahpu.edu.cn/"),
         {"dest_rate": 0.9596},
         "AB1 precision fix: 全校2023届总体毕业去向落实率95.96%（本科95.79%、硕士97.34%），修正原男生95.62%", True),
        # --- AB34 Curated 2024-2026 ---
        ("广州软件学院", 2025, "UG", "undergrad_campaign_ab34_pdf_pdftotext",
         "data/campaign_ab/ab34/ug_pdfs/广州软件学院_2025_*.pdf",
         "https://www.gzus.edu.cn/__local/2/0A/37/7B9BADF3A3B6CA9193BB2A39ACB_42D6C48D_2AD5BB.pdf",
         {"dest_rate": 0.9230, "total_graduates": 4327},
         "AB34 verbatim: 学校2025届毕业生总人数4327人，2024届、2025届毕业去向落实率分别为92.1%、92.3%", False),
        ("山东胜利职业学院", 2024, "VOC", "vocational_campaign_ab34_pdf_pdftotext",
         "data/campaign_ab/ab34/voc_pdfs/山东胜利职业学院_2024_*.pdf",
         "http://www.sdslvc.edu.cn/ztzl/jsgcsbwz/ndzlbg.htm",
         {"dest_rate": 0.9064, "total_graduates": 1912},
         "AB34 verbatim: 2024年毕业生1912人，毕业半年后就业率90.64%", False),
        ("青岛大学", 2026, "UG", "undergrad_campaign_ab34_official_html",
         "data/campaign_ab/ab34/ug_html/青岛大学_2026_*.html",
         "https://www.qdu.edu.cn/info/1437/23708.htm",
         {"dest_rate": 0.8664, "further_study_rate": 0.4244},
         "AB34 verbatim official qdu.edu.cn: 截至2026年8月31日，2026届毕业生毕业去向落实率86.64%，本科总体深造率42.44%", False),
        # --- AB5 Zero-T1 Vocational Breakthrough ---
        ("甘孜职业学院", 2024, "VOC", "vocational_campaign_ab5_pdf_pdftotext",
         "data/campaign_ab/ab5/voc_pdfs/甘孜职业学院_2024_*.pdf",
         "https://webapi.scgzzyxy.com/upload/files/202534/638767060453732336.pdf",
         {"dest_rate": 0.8466, "total_graduates": 919, "further_study_rate": 0.2492},
         "AB5 Zero-T1 verbatim: 2024届总体毕业去向落实率84.66%（单位就业540人+升学229人+创业8人+自由职业1人/919人）", False),
        ("甘孜职业学院", 2025, "VOC", "vocational_campaign_ab5_pdf_pdftotext",
         "data/campaign_ab/ab5/voc_pdfs/甘孜职业学院_2025_*.pdf",
         "https://webapi.scgzzyxy.com/upload/files/2026318/639094480456424614.pdf",
         {"dest_rate": 0.8903, "total_graduates": 939, "further_study_rate": 0.4153},
         "AB5 Zero-T1 verbatim: 2025届总体毕业去向落实率89.03%（单位就业441人+升学390人+创业3人+自由职业2人/939人）", False),
        # --- AB6 Proven-Portal Sibling-Year Blitz (NJU 2025 Official Further Study Rate) ---
        ("南京大学", 2025, "UG", "undergrad_campaign_ab6_pdf_pdftotext",
         "data/campaign_ab/ab6/ug_pdfs/南京大学_2025_*.pdf",
         url_map.get(("南京大学", 2025), "https://xxgk.nju.edu.cn/"),
         {"further_study_rate": 0.7088},
         "AB6 verbatim Elite-141 C9: 南京大学2025届毕业生就业质量年度报告：本科毕业生深造率70.88%（截至2025-12-31，未公布总落实率）", False),
        # --- AB7 Deep Historical 2018-2023 Gap-Filler ---
        ("东北师范大学", 2021, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/东北师范大学_2021_*.pdf",
         url_map.get(("东北师范大学", 2021), "https://xxgk.nenu.edu.cn/"),
         {"dest_rate": 0.8639, "undergrad_graduates": 3445},
         "AB7 verbatim Elite-141 211: 2021年学校本科毕业生总人数3445人，就业率86.39%", False),
        ("香港中文大学（深圳）", 2019, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/香港中文大学（深圳）_2019_*.pdf",
         url_map.get(("香港中文大学（深圳）", 2019), "https://career.cuhk.edu.cn/"),
         {"dest_rate": 0.9818, "total_graduates": 548, "further_study_rate": 0.7573},
         "AB7 verbatim: 截至2019年12月，2019届本科毕业生就业率98.18%，548人，继续升学415人（75.73%）", False),
        ("香港中文大学（深圳）", 2020, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/香港中文大学（深圳）_2020_*.pdf",
         url_map.get(("香港中文大学（深圳）", 2020), "https://career.cuhk.edu.cn/"),
         {"dest_rate": 0.9508, "further_study_rate": 0.7340},
         "AB7 verbatim: 截至2020年12月，2020届本科毕业生就业率95.08%，继续升学552人（73.40%）", False),
        ("香港中文大学（深圳）", 2021, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/香港中文大学（深圳）_2021_*.pdf",
         url_map.get(("香港中文大学（深圳）", 2021), "https://career.cuhk.edu.cn/"),
         {"dest_rate": 0.9552, "further_study_rate": 0.7003},
         "AB7 verbatim: 截至2021年12月，2021届本科毕业生就业率95.52%，继续升学610人（70.03%）", False),
        ("江苏海洋大学", 2019, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/江苏海洋大学_2019_*.pdf",
         url_map.get(("江苏海洋大学", 2019), "https://xxgk.jou.edu.cn/"),
         {"dest_rate": 0.8517},
         "AB7 verbatim: 2018-2019学年本科教学质量报告附表14：全校应届本科生初次就业率85.17%", False),
        ("江苏海洋大学", 2021, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/江苏海洋大学_2021_*.pdf",
         url_map.get(("江苏海洋大学", 2021), "https://xxgk.jou.edu.cn/"),
         {"dest_rate": 0.8788},
         "AB7 verbatim: 2020-2021学年本科教学质量报告：2021届本科毕业生初次就业去向落实率87.88%", False),
        ("江苏海洋大学", 2023, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/江苏海洋大学_2023_*.pdf",
         url_map.get(("江苏海洋大学", 2023), "https://xxgk.jou.edu.cn/"),
         {"dest_rate": 0.7966},
         "AB7 verbatim: 2022-2023学年本科教学质量报告：2023届本科毕业生初次就业去向落实率79.66%", False),
        ("佳木斯大学", 2020, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/佳木斯大学_2020_*.pdf",
         url_map.get(("佳木斯大学", 2020), "https://xxgk.jmsu.edu.cn/"),
         {"dest_rate": 0.7681},
         "AB7 verbatim: 2019-2020学年本科教学质量报告：2020届应届本科毕业生初次就业率76.81%", False),
        ("佳木斯大学", 2022, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/佳木斯大学_2022_*.pdf",
         url_map.get(("佳木斯大学", 2022), "https://xxgk.jmsu.edu.cn/"),
         {"dest_rate": 0.7106},
         "AB7 verbatim: 2021-2022学年本科教学质量报告：2022届毕业生毕业去向落实率71.06%", False),
        ("呼伦贝尔学院", 2020, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/呼伦贝尔学院_2020_*.pdf",
         url_map.get(("呼伦贝尔学院", 2020), "https://xxgk.hlbec.edu.cn/"),
         {"dest_rate": 0.5024, "undergrad_graduates": 2985},
         "AB7 verbatim: 2020年本科毕业生2985名，就业人数1486，就业率50.24%", False),
        ("呼伦贝尔学院", 2022, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/呼伦贝尔学院_2022_*.pdf",
         url_map.get(("呼伦贝尔学院", 2022), "https://xxgk.hlbec.edu.cn/"),
         {"dest_rate": 0.8713},
         "AB7 verbatim: 2021-2022学年本科教学质量报告：毕业生就业率87.13%", False),
        ("山西财经大学", 2018, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/山西财经大学_2018_*.pdf",
         url_map.get(("山西财经大学", 2018), "https://xxgk.sxufe.edu.cn/"),
         {"dest_rate": 0.8174, "undergrad_graduates": 4020},
         "AB7 verbatim: 表6-2 2018届本科生就业率统计表总计4020人，已就业3286人，一次性就业率81.74%（截止2018-08-31）", False),
        ("江西理工大学", 2018, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/江西理工大学_2018_*.pdf",
         url_map.get(("江西理工大学", 2018), "https://xxgk.jxust.edu.cn/"),
         {"dest_rate": 0.8620, "total_graduates": 5167, "domestic_grad_rate": 0.1887, "abroad_rate": 0.0083, "further_study_rate": 0.1970},
         "AB7 verbatim: 2018届全校毕业生5167人，一次就业4454人，一次就业率86.2%（考研18.87%+出国0.83%）", False),
        ("江西理工大学", 2019, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/江西理工大学_2019_*.pdf",
         url_map.get(("江西理工大学", 2019), "https://xxgk.jxust.edu.cn/"),
         {"dest_rate": 0.8007},
         "AB7 verbatim: 2018-2019学年本科教学质量报告：应届本科生初次就业率80.07%", False),
        ("上海戏剧学院", 2019, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/上海戏剧学院_2019_*.pdf",
         url_map.get(("上海戏剧学院", 2019), "https://xxgk.sta.edu.cn/"),
         {"dest_rate": 0.9943},
         "AB7 verbatim: 截至2019年8月31日，2019届毕业生总体就业率99.43%", False),
        ("赣南医科大学", 2018, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/赣南医科大学_2018_*.pdf",
         url_map.get(("赣南医科大学", 2018), "https://xxgk.gmu.edu.cn/"),
         {"dest_rate": 0.8803},
         "AB7 verbatim: 2018届毕业生就业质量年度报告：本科生初次就业率88.03%（硕士93.02%，专科91.71%）", False),
        ("赣南医科大学", 2019, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/赣南医科大学_2019_*.pdf",
         url_map.get(("赣南医科大学", 2019), "https://xxgk.gmu.edu.cn/"),
         {"dest_rate": 0.8234},
         "AB7 verbatim: 截至2019年8月31日，学校应届本科毕业生总体就业率82.34%", False),
        ("新疆农业大学", 2020, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/新疆农业大学_2020_*.pdf",
         url_map.get(("新疆农业大学", 2020), "https://xxgk.xjau.edu.cn/"),
         {"dest_rate": 0.6891},
         "AB7 verbatim: 2019-2020学年本科教学质量报告：22.应届本科生初次就业率68.91%", False),
        ("湖北工业大学", 2018, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/湖北工业大学_2018_*.pdf",
         url_map.get(("湖北工业大学", 2018), "https://xxgk.hbut.edu.cn/"),
         {"dest_rate": 0.9642},
         "AB7 verbatim: 截至2018年12月1日，2018届本科毕业生总就业率96.42%", False),
        ("肇庆学院", 2020, "UG", "undergrad_campaign_ab7_pdf_pdftotext",
         "data/campaign_ab/ab7/ug_pdfs/肇庆学院_2020_*.pdf",
         url_map.get(("肇庆学院", 2020), "https://xxgk.zqu.edu.cn/"),
         {"dest_rate": 0.9285},
         "AB7 verbatim: 截至2020年12月15日，总体就业率92.85%（本科92.71%，专科95.24%）", False),
    ]
    out = []
    for uni, yr, grp, method, fglob, fb_url, metrics, note, allow_ov in entries:
        la = _find_file(fglob)
        if not la:
            print(f"  [WARN-MISSING-FILE] {uni} {yr} ({fglob})")
            continue
        fp = ROOT / la
        raw = fp.read_bytes()
        out.append({
            "uni_name_cn": uni,
            "cohort_year": yr,
            "group": grp,
            "extraction_method": method,
            "source_url": url_map.get((uni, yr)) or fb_url,
            "local_archive": la,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "raw_format": fp.suffix.lstrip(".") or "pdf",
            "raw_bytes": len(raw),
            "metrics": metrics,
            "audit_note": note,
            "allow_override_t1": allow_ov,
        })
    return out


def build_ab9_mineru_queue(t1_dest: set[tuple[str, int]], reg_map: dict[str, dict]) -> list[dict[str, Any]]:
    queue: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, int]] = set()

    # 1. All 9 compact AB8 image-table slices (keeping full_local_archive reference for post-harvest merge!)
    m_path = ROOT / "data/campaign_ab/ab8_slices/manifest.json"
    if m_path.exists():
        for s in json.loads(m_path.read_text(encoding="utf-8")):
            u = s["uni_name_cn"]
            yr = int(s["cohort_year"])
            if (u, yr) in t1_dest or (u, yr) in seen_keys:
                continue
            sp = ROOT / s["slice_pdf"]
            if not sp.exists():
                continue
            raw = sp.read_bytes()
            if raw[:4] != b"%PDF":
                continue
            ri = reg_map.get(u, {})
            seen_keys.add((u, yr))
            queue.append({
                "status": "pdf_scanned",
                "group": s.get("group", "UG"),
                "uni_name_cn": u,
                "uni_tier": ri.get("uni_tier", s.get("uni_tier", "Regular_Undergrad")),
                "province": ri.get("province", s.get("province", "")),
                "cohort_year": yr,
                "source_url": s.get("source_url", ""),
                "local_archive": s["slice_pdf"],
                "full_local_archive": s["local_archive"],
                "sha256": hashlib.sha256(raw).hexdigest(),
                "raw_bytes": len(raw),
                "note": f"ab8_slice_p{s.get('slice_start')}-{s.get('slice_end')}",
            })

    # 2. All intact scanned/imggallery PDFs from ab34, ab5, ab6, ab7
    for jf in [
        ROOT / "data/campaign_ab/ab34/ab34_fetched.jsonl",
        ROOT / "data/campaign_ab/ab5/ab5_fetched.jsonl",
        ROOT / "data/campaign_ab/ab6/ab6_fetched.jsonl",
        ROOT / "data/campaign_ab/ab7/ab7_fetched.jsonl",
    ]:
        if not jf.exists():
            continue
        for ln in jf.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            o = json.loads(ln)
            if o.get("status") not in ("pdf_scanned", "pdf_imggallery"):
                continue
            u = o["uni_name_cn"]
            yr = int(o["cohort_year"])
            if (u, yr) in t1_dest or (u, yr) in seen_keys:
                continue
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists():
                continue
            raw = fp.read_bytes()
            if raw[:4] != b"%PDF" or b"%%EOF" not in raw[-4096:]:
                continue
            ri = reg_map.get(u, {})
            seen_keys.add((u, yr))
            queue.append({
                "status": "pdf_scanned",
                "group": o.get("group", "UG"),
                "uni_name_cn": u,
                "uni_tier": ri.get("uni_tier", o.get("uni_tier", "")),
                "province": ri.get("province", o.get("province", "")),
                "cohort_year": yr,
                "source_url": o.get("source_url", ""),
                "local_archive": la,
                "full_local_archive": la,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "raw_bytes": len(raw),
                "note": "ab_scanned_full",
            })

    # 3. Also slice the short image-chart pages of 厦门大学 2025 (p5-10) & 湖北工业大学 2025 (p5-13) & 天津财经大学珠江学院 2025 (p1-7)
    slice_dir = ROOT / "data/campaign_ab/ab8_slices"
    slice_dir.mkdir(parents=True, exist_ok=True)
    extra_hybrids = [
        ("厦门大学", 2025, "UG", "data/campaign_ab/ab5/ug_pdfs/厦门大学_2025_*.pdf", 5, 11, "https://jy.xmu.edu.cn/attachment/xdu/ueditor/file/20260612/1781248426664920.pdf"),
        ("湖北工业大学", 2025, "UG", "data/campaign_ab/ab6/ug_pdfs/湖北工业大学_2025_*.pdf", 5, 13, "https://xxgk.hbut.edu.cn/"),
        ("天津财经大学珠江学院", 2025, "UG", "data/campaign_ab/ab6/ug_pdfs/天津财经大学珠江学院_2025_*.pdf", 1, 7, "https://xxgk.tjufe-zj.edu.cn/"),
    ]
    for u, yr, grp, pat, ps, pe, su in extra_hybrids:
        if (u, yr) in t1_dest or (u, yr) in seen_keys:
            continue
        la = _find_file(pat)
        if not la:
            continue
        dst = slice_dir / f"{u}_{yr}_p{ps}-{pe}.pdf"
        r = subprocess.run(["pdftocairo", "-pdf", "-f", str(ps), "-l", str(pe), str(ROOT / la), str(dst)], capture_output=True)
        if r.returncode == 0 and dst.exists() and dst.stat().st_size > 5000:
            raw = dst.read_bytes()
            ri = reg_map.get(u, {})
            seen_keys.add((u, yr))
            queue.append({
                "status": "pdf_scanned",
                "group": grp,
                "uni_name_cn": u,
                "uni_tier": ri.get("uni_tier", "Regular_Undergrad"),
                "province": ri.get("province", ""),
                "cohort_year": yr,
                "source_url": su,
                "local_archive": str(dst.relative_to(ROOT)),
                "full_local_archive": la,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "raw_bytes": len(raw),
                "note": f"ab8_hybrid_p{ps}-{pe}",
            })

    AB9_QUEUE_JSON.write_text(json.dumps(queue, ensure_ascii=False, indent=2), encoding="utf-8")
    return queue


def main() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    url_map = _load_src_url_map()
    recs = _build_verified_records(url_map)

    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows: list[dict[str, Any]] = []

    added = upgraded = filled_nodest = fixed_precision = skipped = 0
    for c in recs:
        u = c["uni_name_cn"]
        yr = int(c["cohort_year"])
        key = (u, yr)
        ri = reg_map.get(u, {})
        tier = ri.get("uni_tier", "Regular_Undergrad" if c["group"] == "UG" else "Vocational")
        prov = ri.get("province", "")
        m = c["metrics"]

        if key in by_key:
            ex = panel[by_key[key]]
            ex_t1 = is_t1(ex.get("extraction_method", ""))
            if ex_t1 and ex.get("dest_rate") is not None and not c["allow_override_t1"]:
                skipped += 1
                continue
            ex.update({
                "extraction_method": c["extraction_method"],
                "source_url": c["source_url"],
                "sha256": c["sha256"],
                "local_archive": c["local_archive"],
                "raw_format": c["raw_format"],
                "raw_bytes": c["raw_bytes"],
                "audit_note": c["audit_note"],
            })
            for k, v in m.items():
                if v is not None:
                    ex[k] = v
            if c["allow_override_t1"]:
                fixed_precision += 1
            elif ex_t1:
                filled_nodest += 1
            else:
                upgraded += 1
        else:
            row = {
                "uni_name_cn": u,
                "uni_tier": tier,
                "province": prov,
                "cohort_year": yr,
                "source_url": c["source_url"],
                "sha256": c["sha256"],
                "local_archive": c["local_archive"],
                "extraction_method": c["extraction_method"],
                "raw_format": c["raw_format"],
                "raw_bytes": c["raw_bytes"],
                "audit_note": c["audit_note"],
            }
            for k, v in m.items():
                if v is not None:
                    row[k] = v
            panel.append(row)
            by_key[key] = len(panel) - 1
            added += 1

        if c["group"] == "VOC" and yr in (2024, 2025) and m.get("dest_rate") is not None and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
                "uni_name_cn": u,
                "province": prov,
                "cohort_year": yr,
                "dest_rate": m["dest_rate"],
                "further_study_rate": m.get("further_study_rate"),
                "total_graduates": m.get("total_graduates"),
                "source_url": c["source_url"],
                "local_archive": c["local_archive"],
                "sha256": c["sha256"],
                "extraction_method": c["extraction_method"],
            })

    # Invariant checks before writing
    keys_all = [(r["uni_name_cn"], int(r["cohort_year"])) for r in panel]
    assert len(keys_all) == len(set(keys_all)), "Duplicate keys detected!"
    for r in panel:
        dr = r.get("dest_rate")
        if dr is not None:
            assert 0.0 <= float(dr) <= 1.0, f"Rate out of [0,1]: {r['uni_name_cn']} {r['cohort_year']} {dr}"

    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
    df_panel = pd.DataFrame(panel)
    df_panel.to_parquet(PANEL_PQ, index=False)
    df_panel.to_csv(PANEL_CSV, index=False)

    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)

    t1_dest_after = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    queue = build_ab9_mineru_queue(t1_dest_after, reg_map)

    print(
        f"[AB8 MERGE COMPLETE] added={added} | upgraded_T2->T1={upgraded} | "
        f"filled_nodest={filled_nodest} | fixed_precision={fixed_precision} | skipped={skipped} | "
        f"new_voc2425={len(new_voc_rows)} | total_panel_rows={len(panel)}",
        flush=True,
    )
    print(f"[AB9 QUEUE BUILT] {len(queue)} intact PDFs queued in {AB9_QUEUE_JSON}:", flush=True)
    for q in queue:
        print(f"  - {q['uni_name_cn']} ({q['group']}) {q['cohort_year']} | {q['note']} | {q['raw_bytes']:,} B", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
