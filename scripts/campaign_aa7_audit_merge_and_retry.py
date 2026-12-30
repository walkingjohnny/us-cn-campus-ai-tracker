#!/usr/bin/env python3
"""
campaign_aa7_audit_merge_and_retry.py
=====================================
Unified Campaign AA Audit, Sanitization, Verbatim Inspection, Sequential Merge,
and `pdftocairo` PDF Normalization Retry Queue Builder for MinerU VLM (AA7).

Stages:
  --stage audit        : Dry-run sanitize + print EVERY AA1/AA2/AA3/AA4/AA5/AA6 candidate verbatim.
  --stage merge        : Apply verified AA1-AA6 + AA3 candidates cleanly to master panel & voc2425.
  --stage norm_retry   : Normalize the 6 Z9 transient-failed PDFs via `pdftocairo -pdf` into
                         `data/campaign_aa/aa7_normalized_retry.json` for MinerU VLM retry.
"""

from __future__ import annotations

import argparse
import hashlib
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

from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
BATCHES_JSON = ROOT / "data" / "campaign_l" / "l4" / "l4_mineru_batches.json"

AA_SOURCES = [
    ("aa1", ROOT / "data/campaign_aa/aa1/aa1_fetched.jsonl"),
    ("aa2", ROOT / "data/campaign_aa/aa2/aa2_fetched.jsonl"),
    ("aa4", ROOT / "data/campaign_aa/aa4/aa4_fetched.jsonl"),
    ("aa5", ROOT / "data/campaign_aa/aa5/aa5_fetched.jsonl"),
    ("aa6", ROOT / "data/campaign_aa/aa6/aa6_fetched.jsonl"),
    ("aa7", ROOT / "data/campaign_aa/aa7_verified_intact.jsonl"),
]

REJECT_TEXT_KW = (
    "企业年报", "企业参与", "参与高等职业教育", "股份有限公司", "有限公司",
    "信息公开工作年度报告", "信息公开年度报告", "信息公开工作报告",
    "部门预算", "部门决算", "单位预算", "单位决算", "招生章程",
    "审计报告", "艺术教育发展", "体育工作年度报告", "债券信息",
    "巴黎卓越", "硕士项目", "珠海校区", "全市高等职业教育", "全省高等职业教育",
    "编制工作的通知", "样表", "模板", "样式",
)

# Canonical MOE aliases
NAME_ALIASES = {
    "北京科技职业大学": "北京电子科技职业学院",
    "重庆城市管理职业大学": "重庆城市管理职业学院",
    "四川建筑职业技术大学": "四川建筑职业技术学院",
    "哈尔滨职业技术学院": "哈尔滨职业技术大学",
    "黄河水利职业技术大学": "黄河水利职业技术学院",
    "芜湖职业技术大学": "芜湖职业技术学院",
}

EXCLUDE_KEYS: set[tuple[str, int]] = {
    ("民政职业大学", 2024),
    ("民政职业大学", 2025),
    ("山东轻工职业学院", 2024),
}

# Exact verbatim overrides verified directly from full PDF text
VERBATIM_OVERRIDES: dict[tuple[str, int], dict[str, Any]] = {
    ("北京艺术传媒职业学院", 2021): {
        "dest_rate": 1.0,
        "total_graduates": 69,
        "snippet": "2021 届毕业生已就业 69 人，就业率为 100%，其中 12 个专业（方向）落实就业率 100%",
    },
    ("辽宁职业学院", 2025): {
        "dest_rate": 0.8707,
        "snippet": "2025年度质量年报：学院初次去向落实率为 87.07%（在辽就业落实率为 77.73%）",
    },
    ("哈尔滨职业技术大学", 2025): {
        "dest_rate": 0.9220,
        "total_graduates": 4807,
        "snippet": "2025 届毕业生 4807 人，截至 2025 年 9 月 1 日，4432 人落实就业，毕业去向落实率达 92.20%",
    },
    ("内蒙古科技大学", 2025): {
        "dest_rate": 0.8996,
        "snippet": "2024-2025学年本科教学质量报告：总体本科毕业去向落实率为 89.96%",
    },
}


def _norm_rate(v: Any) -> float | None:
    if v is None:
        return None
    try:
        x = float(v)
    except Exception:
        return None
    if x > 1.0:
        x = x / 100.0
    if not (0.15 <= x <= 1.0):
        return None
    return round(x, 6)


def _load_candidates() -> list[dict[str, Any]]:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    cands: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, int]] = set()

    # 1. AA1, AA2, AA4, AA5, AA6 JSONL records
    for tag, jf in AA_SOURCES:
        if not jf.exists():
            continue
        for ln in jf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                o = json.loads(ln)
            except Exception:
                continue
            st = o.get("status", "")
            if st not in ("pdf_ok", "docx_ok", "doc_ok", "html_ok"):
                continue
            uni = NAME_ALIASES.get(o.get("uni_name_cn", ""), o.get("uni_name_cn", ""))
            yr = int(o.get("cohort_year", 0))
            if not uni or not (2018 <= yr <= 2026):
                continue
            if (uni, yr) in t1_dest or (uni, yr) in seen_keys or (uni, yr) in EXCLUDE_KEYS:
                continue

            m = o.get("metrics") if isinstance(o.get("metrics"), dict) else {}
            dest = _norm_rate(m.get("dest_rate") if m.get("dest_rate") is not None else o.get("dest_rate"))
            if dest is None:
                continue

            snip = str(o.get("audit_snippet") or o.get("snippet") or "")
            src = str(o.get("source_url") or o.get("pdf_url") or "")
            la = str(o.get("local_archive") or o.get("pdf_path") or "")
            sha = str(o.get("sha256") or o.get("pdf_sha256") or "")

            # Strict sanitization check on PDF first 2 pages if available
            blob_check = f"{snip} {src} {la}"
            if any(k in blob_check for k in REJECT_TEXT_KW):
                print(f"  [REJECT-KW] {tag} {uni} {yr} | {snip[:70]}")
                continue
            if la and (ROOT / la).exists() and la.lower().endswith(".pdf"):
                try:
                    head_txt = subprocess.check_output(
                        ["pdftotext", "-f", "1", "-l", "3", str(ROOT / la), "-"],
                        stderr=subprocess.DEVNULL, text=True, errors="ignore", timeout=8,
                    )[:1500]
                    if any(k in head_txt for k in REJECT_TEXT_KW):
                        print(f"  [REJECT-PDF-HEAD] {tag} {uni} {yr} | {la}")
                        continue
                except Exception:
                    pass

            rinfo = reg_map.get(uni, {})
            grp = "UG" if rinfo.get("level") == "本科" else ("VOC" if rinfo.get("level") == "专科" else o.get("group", "VOC"))
            tier = rinfo.get("uni_tier") or o.get("uni_tier") or ("Regular_Undergrad" if grp == "UG" else "Vocational")
            prov = rinfo.get("province") or o.get("province") or ""

            # Build normalized metrics
            norm_m: dict[str, Any] = {"dest_rate": dest}
            for k in ("further_study_rate", "domestic_grad_rate", "abroad_rate", "signed_employment_rate", "freelance_rate", "startup_rate"):
                rv = _norm_rate(m.get(k) if m.get(k) is not None else o.get(k))
                if rv is not None:
                    norm_m[k] = rv
            for k in ("total_graduates", "undergrad_graduates", "monthly_salary_cny"):
                iv = m.get(k) if m.get(k) is not None else o.get(k)
                if iv is not None:
                    norm_m[k] = iv

            ov = VERBATIM_OVERRIDES.get((uni, yr))
            if ov:
                for ok, ovv in ov.items():
                    if ok == "snippet":
                        snip = ovv
                    else:
                        norm_m[ok] = ovv

            seen_keys.add((uni, yr))
            cands.append({
                "tag": tag,
                "uni_name_cn": uni,
                "group": grp,
                "uni_tier": tier,
                "province": prov,
                "cohort_year": yr,
                "status": st,
                "source_url": src,
                "local_archive": la,
                "sha256": sha,
                "raw_format": o.get("raw_format") or ("pdf" if st == "pdf_ok" else st.split("_")[0]),
                "raw_bytes": int(o.get("raw_bytes") or o.get("pdf_bytes") or ((ROOT / la).stat().st_size if la and (ROOT / la).exists() else 0)),
                "metrics": norm_m,
                "snippet": snip[:220],
            })

    # 2. AA3 Verified MinerU HTML-Table Remine Hits (if not already in t1_dest)
    aa3_verified = [
        {
            "uni_name_cn": "闽南科技学院", "cohort_year": 2021, "dest_rate": 0.7522, "total_graduates": 2046,
            "md": "data/campaign_l/l4/mineru_md/8f886602_闽南科技学院_2021_93e9592130_imggallery.pdf.md",
            "local_archive": "data/campaign_l/l2/ug_pdfs/闽南科技学院_2021_93e9592130_imggallery.pdf",
            "snippet": "AA3 MinerU HTML Table: 全校整体 | 毕业生总人数 2046 | 毕业去向落实人数 1539 | 毕业去向落实率 75.22%",
        },
        {
            "uni_name_cn": "闽南科技学院", "cohort_year": 2022, "dest_rate": 0.7911, "total_graduates": 2791,
            "md": "data/campaign_l/l4/mineru_md/8f886602_闽南科技学院_2022_3b2d0c154b_imggallery.pdf.md",
            "local_archive": "data/campaign_l/l2/ug_pdfs/闽南科技学院_2022_3b2d0c154b_imggallery.pdf",
            "snippet": "AA3 MinerU HTML Table: 全校整体 | 毕业生总人数 2791 | 毕业去向落实人数 2208 | 毕业去向落实率 79.11%",
        },
    ]
    # Look up original source_url from l4_mineru_batches.json if available
    batch_meta: dict[tuple[str, int], dict] = {}
    if BATCHES_JSON.exists():
        bdata = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
        for b in (bdata if isinstance(bdata, list) else bdata.get("batches", [])):
            for it in b.get("items", []):
                batch_meta[(it.get("uni_name_cn", ""), int(it.get("cohort_year", 0)))] = it

    for a3 in aa3_verified:
        k = (a3["uni_name_cn"], a3["cohort_year"])
        if k in t1_dest or k in seen_keys:
            continue
        meta = batch_meta.get(k, {})
        la = meta.get("local_archive") or a3["local_archive"]
        fp = ROOT / la
        if not fp.exists():
            # Search for matching filename
            found = list((ROOT / "data").rglob(pathlib.Path(la).name))
            if found:
                fp = found[0]
                la = str(fp.relative_to(ROOT))
        sha = meta.get("sha256") or (hashlib.sha256(fp.read_bytes()).hexdigest() if fp.exists() else "")
        rinfo = reg_map.get(a3["uni_name_cn"], {})
        seen_keys.add(k)
        cands.append({
            "tag": "aa3",
            "uni_name_cn": a3["uni_name_cn"],
            "group": "UG",
            "uni_tier": rinfo.get("uni_tier", "Private_Undergrad"),
            "province": rinfo.get("province", "福建省"),
            "cohort_year": a3["cohort_year"],
            "status": "mineru_table_ok",
            "source_url": meta.get("source_url", "https://www.mku.edu.cn/"),
            "local_archive": la,
            "sha256": sha,
            "raw_format": "pdf",
            "raw_bytes": fp.stat().st_size if fp.exists() else 0,
            "metrics": {"dest_rate": a3["dest_rate"], "total_graduates": a3["total_graduates"]},
            "snippet": a3["snippet"],
        })

    return cands


def stage_audit(apply: bool) -> int:
    cands = _load_candidates()
    print(f"[AA AUDIT] Found {len(cands)} clean verified candidates across AA1-AA6 + AA3:", flush=True)
    by_tag = Counter(c["tag"] for c in cands)
    print(f"  Breakdown by round: {dict(by_tag)}", flush=True)
    for idx, c in enumerate(cands, 1):
        print(
            f"  {idx:3d}. [{c['tag']}] {c['uni_name_cn']} ({c['group']}) {c['cohort_year']} | "
            f"dest={c['metrics']['dest_rate']:.4f} | {c['status']} | {c['snippet'][:95]}",
            flush=True,
        )

    if not apply:
        print("[AA AUDIT] Dry-run complete. Re-run with `--stage merge` to commit.", flush=True)
        return 0

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc = []

    added = upgraded = 0
    for c in cands:
        key = (c["uni_name_cn"], c["cohort_year"])
        prefix = "undergrad" if c["group"] == "UG" else "vocational"
        method = f"{prefix}_campaign_{c['tag']}_{c['raw_format']}"
        m = c["metrics"]
        if key in by_key:
            ex = panel[by_key[key]]
            if not is_t1(ex.get("extraction_method", "")) or ex.get("dest_rate") is None:
                ex.update({
                    "extraction_method": method,
                    "source_url": c["source_url"],
                    "sha256": c["sha256"],
                    "local_archive": c["local_archive"],
                    "raw_format": c["raw_format"],
                    "raw_bytes": c["raw_bytes"],
                    "audit_note": f"{c['tag'].upper()}: {c['snippet'][:140]}",
                })
                for col, val in m.items():
                    if val is not None:
                        ex[col] = val
                upgraded += 1
        else:
            row = {
                "uni_name_cn": c["uni_name_cn"],
                "uni_tier": c["uni_tier"],
                "province": c["province"],
                "cohort_year": c["cohort_year"],
                "source_url": c["source_url"],
                "sha256": c["sha256"],
                "local_archive": c["local_archive"],
                "extraction_method": method,
                "raw_format": c["raw_format"],
                "raw_bytes": c["raw_bytes"],
                "audit_note": f"{c['tag'].upper()}: {c['snippet'][:140]}",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            added += 1

        if c["group"] == "VOC" and c["cohort_year"] in (2024, 2025) and key not in voc_keys:
            voc_keys.add(key)
            new_voc.append({
                "uni_name_cn": c["uni_name_cn"],
                "province": c["province"],
                "cohort_year": c["cohort_year"],
                "dest_rate": m.get("dest_rate"),
                "further_study_rate": m.get("further_study_rate"),
                "monthly_salary_cny": m.get("monthly_salary_cny"),
                "source_url": c["source_url"],
                "sha256": c["sha256"],
                "local_archive": c["local_archive"],
                "extraction_method": method,
            })

    if added or upgraded:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)

    print(f"[AA MERGE DONE] added={added} upgraded={upgraded} new_voc2425={len(new_voc)} Master={len(panel)}", flush=True)
    return 0


def stage_norm_retry() -> int:
    """Normalize the 6 Z9 transient-failed PDFs via pdftocairo -pdf for fresh MinerU VLM retry."""
    out_dir = ROOT / "data" / "campaign_aa" / "aa7_norm_pdfs"
    out_dir.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    bdata = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
    batches = bdata if isinstance(bdata, list) else bdata.get("batches", [])
    md_shas = {p.name.split("_")[0] for p in (ROOT / "data/campaign_l/l4/mineru_md").glob("*.md")}

    # Collect failed items from the final Z9 batch (batch -1)
    retry_items: list[dict[str, Any]] = []
    if batches:
        for it in batches[-1].get("items", []):
            u = it["uni_name_cn"]
            y = int(it["cohort_year"])
            sha = it.get("sha256", "")
            la = it.get("local_archive", "")
            if (u, y) in t1_dest or sha[:8] in md_shas:
                continue
            src_fp = ROOT / la
            if not src_fp.exists():
                continue
            dst_fp = out_dir / f"{src_fp.stem}_norm.pdf"
            try:
                subprocess.run(["pdftocairo", "-pdf", str(src_fp), str(dst_fp)], check=True, timeout=60, stderr=subprocess.DEVNULL)
                if dst_fp.exists() and dst_fp.stat().st_size > 10000 and dst_fp.read_bytes()[:4] == b"%PDF":
                    new_sha = hashlib.sha256(dst_fp.read_bytes()).hexdigest()
                    retry_items.append({
                        "group": it.get("group", "UG"),
                        "uni_name_cn": u,
                        "uni_tier": it.get("uni_tier", ""),
                        "province": it.get("province", ""),
                        "cohort_year": y,
                        "status": "pdf_scanned",
                        "source_url": it.get("source_url", ""),
                        "sha256": new_sha,
                        "local_archive": str(dst_fp.relative_to(ROOT)),
                    })
                    print(f"  [NORM-OK] {u} {y} | {src_fp.stat().st_size//1024}KB -> {dst_fp.stat().st_size//1024}KB", flush=True)
            except Exception as e:
                print(f"  [NORM-ERR] {u} {y}: {e}", flush=True)

    q_path = ROOT / "data" / "campaign_aa" / "aa7_normalized_retry.json"
    q_path.write_text(json.dumps(retry_items, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[AA7 NORM RETRY] Wrote {len(retry_items)} normalized PDFs to {q_path}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["audit", "merge", "norm_retry"], required=True)
    args = ap.parse_args()
    if args.stage == "audit":
        return stage_audit(apply=False)
    if args.stage == "merge":
        return stage_audit(apply=True)
    return stage_norm_retry()


if __name__ == "__main__":
    raise SystemExit(main())
