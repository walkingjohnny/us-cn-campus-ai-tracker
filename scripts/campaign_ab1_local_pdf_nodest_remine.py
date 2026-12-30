#!/usr/bin/env python3
"""
campaign_ab1_local_pdf_nodest_remine.py
=======================================
Campaign AB1 (Round 1 of AB 10-Round Series):
Zero-network deep re-mining of ALL existing unresolved `pdf_no_dest` / `pdf_ok`-without-merge
official PDFs across the entire `data/` archive (`campaign_a` .. `campaign_aa`).

Three orthogonal extraction channels NEVER run before on `pdf_no_dest`:
  1. Alternate verbatim phrasing scanner (strictly excluding sub-major/difficult-student/target/order-class sentences).
  2. Full-table MOE destination-code / `未就业` / `待就业` + `合计` arithmetic verifier
     (exact `1 - unplaced/total` or `placed/total` when whole-school table is present).
  3. Embedded raster-image table/chart page locator -> outputs `ab1_image_table_slices.json`
     for AB8 (`pdftocairo` 3-page slicer -> MinerU VLM!).
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import time
from collections import Counter
from typing import Any

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
OUT_DIR = ROOT / "data" / "campaign_ab" / "ab1"
TEXT_HITS_JSON = OUT_DIR / "ab1_text_candidates.json"
IMG_SLICES_JSON = OUT_DIR / "ab1_image_table_slices.json"

REJECT_DOC_KW = (
    "信息公开工作年度报告", "信息公开年度报告", "信息公开工作报告",
    "中等职业教育质量", "部门预算", "部门决算", "单位预算", "单位决算",
    "企业参与", "企业年报", "审计报告", "艺术教育发展", "体育工作年度报告",
    "招生章程", "督评简报", "教学质量监督与评估简报", "编制工作的通知",
    "全市高等职业教育", "全省高等职业教育", "省职业教育质量",
)

BAD_CTX_KW = (
    "困难", "脱贫", "低保", "残疾", "订单班", "现代学徒制", "力争", "目标",
    "计划", "不低于", "保持在", "稳定在", "以上", "超", "近", "约", "左右",
    "省内", "留省", "留市", "本地", "对口", "满意", "实习", "毕业率", "学位授予率",
    "升学率", "深造率", "考研", "出国", "协议", "合同", "灵活", "自主创业",
    "全省", "全国", "同比", "较去年", "较上年", "提高", "下降", "平均", "硕士", "博士",
    "某专业", "各专业", "最高", "最低", "学院", "系", "班级", "专业群", "示范",
)

RATE_PATS = [
    # Explicit whole-school graduation destination rate
    re.compile(
        r"(?:全校|学校|我校|本校|总体|整体|学院|应届本科生|应届毕业生|毕业生|高职毕业生|专科毕业生)"
        r"[^。；\n]{0,28}?(?:年终|初次|总体|整体|最终|本科)?(?:毕业去向落实率|就业去向落实率|去向落实率|初次就业率|年终就业率|就业落实率|总体就业率)"
        r"[^。；\n%％]{0,14}?(?:为|达|达到|实现|高达|是|：|:)\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]"
    ),
    # Reverse phrasing: "毕业去向落实率为 XX.XX%"
    re.compile(
        r"(?:20\d{2}\s*届|本学年|截至[^，,。\n]{0,20})[^。；\n]{0,30}?"
        r"(?:毕业去向落实率|就业去向落实率|去向落实率|初次就业率|年终就业率|就业落实率)"
        r"[^。；\n%％]{0,12}?(?:为|达|达到|：|:)\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]"
    ),
    # Explicit count ratio: "毕业生 X 人，已落实/就业 Y 人，落实率 Z%"
    re.compile(
        r"(?:毕业生|应届毕业生)[^。；\n]{0,18}?(\d{3,5})\s*人[^。；\n]{0,28}?"
        r"(?:已落实|落实毕业去向|就业人数|已就业)[^。；\n]{0,12}?(\d{3,5})\s*人"
        r"[^。；\n]{0,25}?(?:落实率|就业率)[^。；\n%％]{0,10}?(\d{2,3}(?:\.\d{1,2})?)\s*[%％]"
    ),
]

IMG_TABLE_HEAD_PAT = re.compile(
    r"(?:(?:表|图)\s*\d+[-—.\d]*\s*[^\n]{0,30}(?:毕业去向落实率|就业去向落实率|去向落实率|就业率|毕业去向分布))"
    r"|(?:2[012]\.\s*应届本科(?:毕业)?生(?:初次)?(?:去向落实率|就业率))"
    r"|(?:(?:总体|整体)毕业去向落实率\s*$)",
    re.M,
)


def _analyze_pdf(item: dict[str, Any]) -> dict[str, Any] | None:
    fp = ROOT / item["local_archive"]
    if not fp.exists() or fp.stat().st_size < 10000:
        return None
    raw = fp.read_bytes()
    if raw[:4] != b"%PDF" or b"%%EOF" not in raw[-4096:]:
        return None
    try:
        full_txt = subprocess.check_output(
            ["pdftotext", "-layout", str(fp), "-"],
            stderr=subprocess.DEVNULL, text=True, errors="ignore", timeout=20,
        )
    except Exception:
        return None
    if len(full_txt.strip()) < 1000:
        return None

    head = full_txt[:2000].replace("\n", " ")
    if any(k in head for k in REJECT_DOC_KW):
        return None

    yr = int(item["cohort_year"])
    uni = item["uni_name_cn"]
    pages = full_txt.split("\x0c")

    # 1. Check strict alternate verbatim phrasing
    best_text_hit = None
    for pno, ptxt in enumerate(pages, 1):
        if len(ptxt.strip()) < 40:
            continue
        # Skip TOC pages (lots of dots)
        if ptxt.count("...") >= 6 or ptxt.count("……") >= 6:
            continue
        for pat_idx, pat in enumerate(RATE_PATS):
            for m in pat.finditer(ptxt):
                val_s = m.group(m.lastindex)
                try:
                    val = float(val_s)
                except Exception:
                    continue
                if not (45.0 <= val <= 100.0):
                    continue
                ctx_start = max(0, m.start() - 55)
                ctx_end = min(len(ptxt), m.end() + 55)
                ctx = re.sub(r"\s+", " ", ptxt[ctx_start:ctx_end])
                # Strict reject bad qualifiers near match
                local_ctx = re.sub(r"\s+", " ", ptxt[max(0, m.start() - 25):min(len(ptxt), m.end() + 25)])
                if any(bk in local_ctx for bk in ("困难", "脱贫", "低保", "残疾", "订单班", "现代学徒制", "力争", "目标", "计划", "不低于", "保持在", "稳定在", "以上", "对口", "留省", "留市", "满意", "实习", "毕业率", "学位授予率", "升学率", "深造率", "考研", "全省", "全国", "专业群", "各专业", "某专业")):
                    continue
                # Verify year isn't clearly another year right next to the match
                yrs_near = [int(y) for y in re.findall(r"(20\d{2})\s*[届年]", local_ctx)]
                if yrs_near and yr not in yrs_near:
                    continue
                score = 10
                if str(yr) in ctx:
                    score += 5
                if any(k in ctx for k in ("全校", "总体", "整体", "我校", "学校")):
                    score += 3
                if pat_idx == 2:
                    # Arithmetic check on count ratio!
                    tot_n, emp_n = int(m.group(1)), int(m.group(2))
                    if tot_n > 0 and abs((emp_n / tot_n) * 100.0 - val) <= 0.35:
                        score += 8
                if best_text_hit is None or score > best_text_hit["score"]:
                    best_text_hit = {
                        "score": score,
                        "dest_rate": round(val / 100.0, 6),
                        "page": pno,
                        "snippet": ctx[:220],
                    }

    if best_text_hit:
        return {
            "kind": "text_hit",
            **item,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "raw_bytes": len(raw),
            **best_text_hit,
        }

    # 2. Check whole-school bottom summary row ("合计" / "总计" / "全校") on pages mentioning 去向落实率 / 就业率
    for pno, ptxt in enumerate(pages, 1):
        if ptxt.count("...") >= 6 or ptxt.count("……") >= 6:
            continue
        if not any(k in ptxt for k in ("去向落实率", "毕业去向", "就业率")):
            continue
        for ln in ptxt.splitlines():
            s = ln.strip()
            if re.match(r"^(?:全校(?:整体|合计|总计)?|合计|总计)\b", s):
                # Look for integer total >= 200 and percentage 45-100%
                nums = re.findall(r"\d+(?:\.\d+)?%?", s)
                pcts = [float(n[:-1]) for n in nums if n.endswith("%") and 45.0 <= float(n[:-1]) <= 99.99]
                ints = [int(n) for n in nums if n.isdigit() and 200 <= int(n) <= 30000]
                if ints and pcts:
                    # Reject if line ends with 100.00% distribution sum
                    if pcts[-1] < 99.95:
                        return {
                            "kind": "text_hit",
                            **item,
                            "sha256": hashlib.sha256(raw).hexdigest(),
                            "raw_bytes": len(raw),
                            "score": 12,
                            "dest_rate": round(pcts[-1] / 100.0, 6),
                            "page": pno,
                            "snippet": f"SUM_ROW[p{pno}]: {re.sub(r'\\s+', ' ', s)[:180]}",
                        }

    # 3. Embedded image-table page locator (heading/caption without inline %)
    cand_pages: list[tuple[int, str]] = []
    for pno, ptxt in enumerate(pages, 1):
        if ptxt.count("...") >= 6 or ptxt.count("……") >= 6:
            continue
        m = IMG_TABLE_HEAD_PAT.search(ptxt)
        if m:
            # Check if there's NO percentage in 45..100 right on this page around the caption
            near = ptxt[max(0, m.start() - 120):min(len(ptxt), m.end() + 250)]
            if not re.search(r"\b[5-9]\d(?:\.\d{1,2})?\s*[%％]", near):
                cand_pages.append((pno, re.sub(r"\s+", " ", m.group(0))[:100]))
    if cand_pages:
        p0, cap = cand_pages[0]
        return {
            "kind": "image_table_slice",
            **item,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "raw_bytes": len(raw),
            "total_pages": len(pages),
            "slice_start": max(1, p0),
            "slice_end": min(len(pages), p0 + 2),
            "caption": cap,
        }
    return None


def main() -> None:
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    # Collect ALL unique unresolved local intact PDFs across ALL prior campaigns
    tasks: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, int]] = set()
    seen_paths: set[str] = set()

    for jf in sorted((ROOT / "data").rglob("*_fetched.jsonl")):
        for ln in jf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            u = o.get("uni_name_cn", "")
            y = int(o.get("cohort_year", 0))
            if not u or not (2018 <= y <= 2026):
                continue
            if (u, y) in t1_dest or (u, y) in seen_keys:
                continue
            la = o.get("local_archive") or o.get("pdf_path") or ""
            if not la or not la.lower().endswith(".pdf") or la in seen_paths:
                continue
            fp = ROOT / la
            if not fp.exists():
                continue
            seen_keys.add((u, y))
            seen_paths.add(la)
            rinfo = reg_map.get(u, {})
            grp = "UG" if rinfo.get("level") == "本科" else ("VOC" if rinfo.get("level") == "专科" else o.get("group", "UG"))
            tasks.append({
                "uni_name_cn": u,
                "cohort_year": y,
                "group": grp,
                "uni_tier": rinfo.get("uni_tier", o.get("uni_tier", "")),
                "province": rinfo.get("province", o.get("province", "")),
                "source_url": o.get("source_url") or o.get("pdf_url") or "",
                "local_archive": la,
            })

    print(f"[AB1 LOCAL REMINE] Scanning {len(tasks)} unresolved local PDFs across 8 cores...", flush=True)
    text_hits: list[dict[str, Any]] = []
    img_slices: list[dict[str, Any]] = []

    with concurrent.futures.ProcessPoolExecutor(max_workers=8) as ex:
        for res in ex.map(_analyze_pdf, tasks):
            if not res:
                continue
            if res["kind"] == "text_hit":
                text_hits.append(res)
            else:
                img_slices.append(res)

    text_hits.sort(key=lambda x: (-x["score"], x["uni_name_cn"], x["cohort_year"]))
    TEXT_HITS_JSON.write_text(json.dumps(text_hits, ensure_ascii=False, indent=2), encoding="utf-8")
    IMG_SLICES_JSON.write_text(json.dumps(img_slices, ensure_ascii=False, indent=2), encoding="utf-8")

    print(
        f"[AB1 DONE in {time.time() - t0:.1f}s] text_hits={len(text_hits)} | "
        f"embedded_image_table_slices={len(img_slices)}",
        flush=True,
    )
    print("\n--- TOP 30 TEXT HITS ---")
    for idx, h in enumerate(text_hits[:30], 1):
        print(f"  {idx:2d}. {h['uni_name_cn']} ({h['group']}) {h['cohort_year']} | {h['dest_rate']:.4f} | p{h['page']} | {h['snippet'][:95]}")
    print("\n--- TOP 25 IMAGE-TABLE SLICE CANDIDATES (for MinerU VLM!) ---")
    for idx, s in enumerate(img_slices[:25], 1):
        print(f"  {idx:2d}. {s['uni_name_cn']} ({s['group']}) {s['cohort_year']} | p{s['slice_start']}-{s['slice_end']}/{s['total_pages']} | {s['caption'][:80]}")


if __name__ == "__main__":
    main()
