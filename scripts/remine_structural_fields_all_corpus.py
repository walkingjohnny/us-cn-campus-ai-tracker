#!/usr/bin/env python3
"""
remine_structural_fields_all_corpus.py
======================================
Zero-network, 100% Tier-1 official deep structural field backfiller across ALL
verified local corpora already archived on disk:
  1. `data/cn_uni_archive/` (696 dedicated employment quality report PDFs)
  2. `data/undergrad_quality/raw_pdfs/{elite,regular}/` (927 undergrad quality report PDFs)
  3. `data/vocational_2024_2025/raw_pdfs/{2024,2025}/` (370 2024-2025 vocational PDFs)
  4. `data/tech_net_cn/shards/fulltext_2018..2023_*.parquet` (~7,300 2018-2023 vocational fulltexts)

Strictly backfills NULL fields only (never overwrites existing non-null metrics),
enforces strict [0.0, 1.0] proportion scaling and academic plausibility bounds,
and logs exact before/after variable completeness across all 10 empirical columns.
"""

from __future__ import annotations

import concurrent.futures
import glob
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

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
)


def _clean_text(raw: str) -> str:
    if not raw:
        return ""
    # Collapse spaces within lines while keeping newlines
    lines = [re.sub(r"[ \t\u3000]+", " ", ln).strip() for ln in raw.splitlines()]
    return "\n".join(ln for ln in lines if ln)


def _first_valid_pct(
    text: str,
    patterns: list[str],
    lo: float,
    hi: float,
    bad_prefix_re: str | None = None,
) -> float | None:
    for pat in patterns:
        for m in re.finditer(pat, text):
            # Reject false context right before match (e.g. "非国有企业", "比上年提高/下降")
            pre = text[max(0, m.start() - 18) : m.start()]
            span = m.group(0)
            if re.search(r"同比|较去年|较上年|增加|提高|上升|下降|减少|增长|高出|低于|差值|百分点", pre + span):
                continue
            if bad_prefix_re and re.search(bad_prefix_re, pre + span):
                continue
            try:
                val = float(m.group(1))
            except Exception:
                continue
            if lo <= val <= hi:
                return round(val / 100.0, 4)
    return None


def extract_structural_fields(raw_text: str, is_undergrad: bool) -> dict[str, Any]:
    """High-precision extractor for structural employment metrics from official Chinese reports."""
    txt = _clean_text(raw_text)
    if len(txt) < 200:
        return {}

    out: dict[str, Any] = {}

    # 1. direct_emp_rate (签就业协议/劳动合同/直接就业占比)
    de = _first_valid_pct(
        txt,
        [
            r"(?:协议和合同就业|签就业协议形式就业|签订就业协议(?:形式)?就业|签劳动合同形式就业|直接就业率?|受雇全职工作|单位就业)[^\n。；]{0,22}?(?:占比|比例|为|达|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
            r"(?:协议和合同就业|签就业协议|签劳动合同|直接就业)\s+\d{2,6}\s+(\d{1,2}\.\d{1,2})\s*[%％]?",
        ],
        lo=5.0,
        hi=98.5,
        bad_prefix_re=r"占直接就业|占签约|占落实|专业对口|满意度",
    )
    if de is not None:
        out["direct_emp_rate"] = de

    # 2. flexible_emp_rate (灵活就业 / 其他录用形式就业 / 自由职业)
    fe = _first_valid_pct(
        txt,
        [
            r"(?:灵活就业|其他录用形式就业|自由职业)[^\n。；]{0,22}?(?:占比|比例|率为|为|达|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
            r"(?:灵活就业|其他录用形式就业)\s+\d{1,6}\s+(\d{1,2}\.\d{1,2})\s*[%％]?",
        ],
        lo=0.2,
        hi=70.0,
        bad_prefix_re=r"满意度|对口",
    )
    if fe is not None:
        out["flexible_emp_rate"] = fe

    # 3. soe_emp_rate (国有企业)
    soe = _first_valid_pct(
        txt,
        [
            r"(?<!非)国有企业[^\n。；]{0,22}?(?:占比|比例|为|达|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
            r"(?<!非)国有企业\s+\d{1,6}\s+(\d{1,2}\.\d{1,2})\s*[%％]?",
            r"国企[^\n。；]{0,16}?(?:占比|比例|为|占)\s*(\d{1,2}\.\d{1,2})\s*[%％]",
        ],
        lo=0.5,
        hi=85.0,
        bad_prefix_re=r"非国有|民营|三资|外资|满意度",
    )
    if soe is not None:
        out["soe_emp_rate"] = soe

    # 4. public_sector_rate (党政机关 / 事业单位 / 高等教育与科研设计单位)
    # Prefer combined "机关/事业单位" phrasing; else sum non-overlapping 机关 + 事业单位 if both clearly tabulated
    pub = _first_valid_pct(
        txt,
        [
            r"(?:党政机关[及与和、/]?事业单位|机关[及与和、/]?事业单位|体制内单位)[^\n。；]{0,22}?(?:占比|比例|为|达|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
        ],
        lo=0.5,
        hi=80.0,
    )
    if pub is None:
        jg = _first_valid_pct(
            txt,
            [
                r"(?:党政机关|国家机关|政府机关)[^\n。；]{0,18}?(?:占比|比例|为|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
                r"(?:党政机关|机关)\s+\d{1,5}\s+(\d{1,2}\.\d{1,2})\s*[%％]?",
            ],
            lo=0.2,
            hi=45.0,
        )
        sy = _first_valid_pct(
            txt,
            [
                r"(?:其他事业单位|事业单位)[^\n。；]{0,18}?(?:占比|比例|为|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
                r"(?:其他事业单位|事业单位)\s+\d{1,5}\s+(\d{1,2}\.\d{1,2})\s*[%％]?",
            ],
            lo=0.3,
            hi=70.0,
        )
        if jg is not None and sy is not None and (jg + sy) <= 0.85:
            pub = round(jg + sy, 4)
        elif sy is not None:
            pub = sy
        elif jg is not None:
            pub = jg
    if pub is not None:
        out["public_sector_rate"] = pub

    # 5. it_tech_ind_rate (信息传输、软件和信息技术服务业)
    it_r = _first_valid_pct(
        txt,
        [
            r"信息传输[、,，]?软件和信息技术服务业?[^\n。；]{0,25}?(?:占比|比例|为|达|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
            r"软件和信息技术服务业[^\n。；]{0,20}?(?:占比|比例|为|达|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
            r"信息传输[、,，]?软件和信息技术服务业?\s+\d{1,5}\s+(\d{1,2}\.\d{1,2})\s*[%％]?",
            r"IT[及/、]?互联网行业[^\n。；]{0,18}?(?:占比|比例|为|占)\s*(\d{1,2}\.\d{1,2})\s*[%％]",
        ],
        lo=0.5,
        hi=75.0,
        bad_prefix_re=r"满意度|月薪|起薪|收入",
    )
    if it_r is not None:
        out["it_tech_ind_rate"] = it_r

    # 6. home_prov_emp_rate (留省/本地就业占比)
    hp = _first_valid_pct(
        txt,
        [
            r"(?:省内就业率?|本省就业(?:比例|占比|率)?|留[京津沪渝冀晋辽吉黑苏浙皖闽赣鲁豫鄂湘粤琼川贵云陕甘青藏桂蒙宁新](?:就业)?(?:比例|占比|率)?|本地就业(?:比例|占比|率)?)[^\n。；]{0,22}?(?:占比|比例|为|达|占)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
            r"在[\u4e00-\u9fff]{2,4}(?:省|市|自治区)就业(?:的毕业生)?[^\n。；]{0,18}?(?:占比|比例|为|达|占)\s*(\d{1,2}\.\d{1,2})\s*[%％]",
        ],
        lo=5.0,
        hi=99.0,
        bad_prefix_re=r"生源|招生|录取|满意度",
    )
    if hp is not None:
        out["home_prov_emp_rate"] = hp

    # 7. further_study_rate / ba_further_study_rate
    fs_pats = (
        [
            r"(?:本科(?:毕业生)?(?:总体|整体|国内外)?深造率|国内外深造(?:比例|率)|升学深造率|深造率)[^\n。；]{0,20}?(?:为|达|占比|比例)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
            r"(?:国内升学与出国(?:（境）|\(境\))?留学|国内外升学)[^\n。；]{0,18}?(?:占比|比例|为|达)\s*(\d{1,2}\.\d{1,2})\s*[%％]",
        ]
        if is_undergrad
        else [
            r"(?:升学率|专升本(?:比例|率)|升本率|升学深造(?:比例|率)|深造率)[^\n。；]{0,20}?(?:为|达|占比|比例)?\s*(\d{1,2}\.\d{1,2})\s*[%％]",
        ]
    )
    fs = _first_valid_pct(txt, fs_pats, lo=0.5, hi=95.0, bad_prefix_re=r"占深造|占升学|满意度|保研")
    if fs is not None:
        out["further_study_rate"] = fs
        if is_undergrad:
            out["ba_further_study_rate"] = fs

    return out


def _pdftotext(pdf_path: Path) -> str:
    try:
        return subprocess.check_output(
            ["pdftotext", str(pdf_path), "-"], stderr=subprocess.DEVNULL, timeout=18
        ).decode("utf-8", "ignore")
    except Exception:
        return ""


def main() -> int:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    panel: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key: dict[tuple[str, int], dict[str, Any]] = {
        (r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel
    }

    before_counts = {c: sum(1 for r in panel if r.get(c) is not None) for c in RATE_COLS}
    fills = Counter()

    def _apply(key: tuple[str, int], extracted: dict[str, Any]) -> None:
        row = by_key.get(key)
        if not row or not extracted:
            return
        for k, v in extracted.items():
            if v is not None and row.get(k) is None:
                # Strict [0.0, 1.0] guard
                if 0.0 <= float(v) <= 1.0:
                    row[k] = round(float(v), 4)
                    fills[k] += 1

    # --- SOURCE 1: All local PDFs (cn_uni_archive + undergrad_quality + vocational_2024_2025) ---
    pdf_jobs: list[tuple[tuple[str, int], Path, bool]] = []
    seen_pdf: set[Path] = set()

    # 1A: From panel local_archive directly
    for key, row in by_key.items():
        la = row.get("local_archive")
        if la:
            p = ROOT / la if not str(la).startswith("/") else Path(la)
            if p.exists() and p.suffix.lower() == ".pdf" and p not in seen_pdf:
                seen_pdf.add(p)
                is_ug = reg_map.get(key[0], {}).get("level") == "本科"
                pdf_jobs.append((key, p, is_ug))

    # 1B: From cn_uni_archive filenames (`{uni}_{year}_{hash}.pdf`)
    arch_dir = ROOT / "data" / "cn_uni_archive"
    if arch_dir.exists():
        for p in sorted(arch_dir.rglob("*.pdf")):
            if p in seen_pdf:
                continue
            m = re.match(r"^(.+?)_(201[89]|202[0-6])_[0-9a-f]+\.pdf$", p.name)
            if m:
                key = (m.group(1).strip(), int(m.group(2)))
                if key in by_key:
                    seen_pdf.add(p)
                    is_ug = reg_map.get(key[0], {}).get("level") == "本科"
                    pdf_jobs.append((key, p, is_ug))

    # 1C: From undergrad_quality & vocational_2024_2025 fetched JSONLs
    for jf in (
        ROOT / "data/undergrad_quality/state/fetched_reports.jsonl",
        ROOT / "data/vocational_2024_2025/state/fetched_voc_2024_2025.jsonl",
    ):
        if not jf.exists():
            continue
        for ln in jf.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            lp = rec.get("local_pdf")
            yr = rec.get("cohort_year")
            nm = (rec.get("uni_name_cn") or "").strip()
            if lp and yr and nm:
                p = ROOT / lp
                key = (nm, int(yr))
                if p.exists() and p not in seen_pdf and key in by_key:
                    seen_pdf.add(p)
                    is_ug = reg_map.get(nm, {}).get("level") == "本科"
                    pdf_jobs.append((key, p, is_ug))

    print(f"[Local PDF Deep Re-Mine] Processing {len(pdf_jobs)} verified local PDFs (16 workers)...", flush=True)

    def _work_pdf(item: tuple[tuple[str, int], Path, bool]) -> tuple[tuple[str, int], dict[str, Any]]:
        key, p, is_ug = item
        txt = _pdftotext(p)
        return key, extract_structural_fields(txt, is_undergrad=is_ug)

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        for i, (key, ext) in enumerate(ex.map(_work_pdf, pdf_jobs), 1):
            _apply(key, ext)
            if i % 300 == 0 or i == len(pdf_jobs):
                print(f"  [PDFs] {i}/{len(pdf_jobs)} processed | fills={dict(fills)}", flush=True)

    # --- SOURCE 2: 2018-2023 Vocational Fulltext Shards (7,300+ verified official reports on disk!) ---
    m_df = pd.read_parquet(ROOT / "data/tech_net_cn/tech_net_cn_all_2011_2023_metrics.parquet")
    raw_to_std: dict[str, str] = {}
    if "school_name" in m_df.columns and "matched_uni_name_cn" in m_df.columns:
        for r in m_df[["school_name", "matched_uni_name_cn"]].dropna().drop_duplicates().to_dict("records"):
            raw_to_std[str(r["school_name"]).strip()] = str(r["matched_uni_name_cn"]).strip()

    shard_files = []
    for yr in range(2018, 2024):
        shard_files.extend(sorted(glob.glob(str(ROOT / f"data/tech_net_cn/shards/fulltext_{yr}_*.parquet"))))
    print(f"\n[Vocational Fulltext Shards] Scanning {len(shard_files)} 2018-2023 parquet shards...", flush=True)
    scanned_rows = 0
    for idx_s, fp in enumerate(shard_files, 1):
        df_s = pd.read_parquet(fp, columns=["index_year", "report_type", "school_name", "full_text"])
        for rec in df_s.to_dict("records"):
            if rec.get("report_type") == "provincial":
                continue
            yr = int(rec["index_year"])
            sn = str(rec.get("school_name") or "").strip()
            nm = sn if (sn, yr) in by_key else raw_to_std.get(sn, "")
            if not nm or (nm, yr) not in by_key:
                continue
            ft = str(rec.get("full_text") or "")
            if len(ft) < 300:
                continue
            scanned_rows += 1
            is_ug = reg_map.get(nm, {}).get("level") == "本科"
            _apply((nm, yr), extract_structural_fields(ft, is_undergrad=is_ug))
        if idx_s % 32 == 0 or idx_s == len(shard_files):
            print(f"  [Shards] {idx_s}/{len(shard_files)} | scanned={scanned_rows} | cumulative_fills={dict(fills)}", flush=True)

    # Save updated panel
    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    # Strict final [0,1] invariant check
    bad = sum(1 for r in out_rows for c in RATE_COLS if r.get(c) is not None and not (0.0 <= float(r[c]) <= 1.0))
    assert bad == 0, f"INVARIANT VIOLATION: {bad} rate values out of [0,1]!"

    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    out_df = pd.DataFrame(out_rows)
    out_df.to_parquet(PANEL_PQ, index=False)
    out_df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    print("\n=== DEEP LOCAL STRUCTURAL FIELD RE-MINING SUMMARY ===")
    for c in RATE_COLS:
        after = sum(1 for r in out_rows if r.get(c) is not None)
        print(f"  {c:22s}: {before_counts[c]:5d} -> {after:5d} (+{after - before_counts[c]:4d})")
    print(f"Total new structural field values filled: +{sum(fills.values())} | Rate_Out_Of_[0,1]={bad}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
