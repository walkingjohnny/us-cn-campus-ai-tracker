#!/usr/bin/env python3
"""
Compute exact, honest date-range & cross-sectional vs longitudinal grid completeness
across EVERY dataset in the US-China College Graduate & GenAI Research Suite.
"""
from __future__ import annotations

import json
import pathlib
from collections import Counter, defaultdict

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
MAJOR_PQ = ROOT / "data" / "cn_uni_major_year_panel.parquet"
VOC24_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"

ELITE_TIERS = {
    "985_DoubleFirstClass_A",
    "985_DoubleFirstClass_B",
    "211_DoubleFirstClass",
    "211_DoubleFirstClass_Eng",
    "DoubleFirstClass",
}


def is_t1(method: str) -> bool:
    m = (method or "").lower()
    return bool(m) and not any(
        x in m for x in ("gaokao_cn", "dxsbb", "secondary", "tier2", "news", "media", "web_search", "aggregator", "inferred")
    )


def main() -> int:
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    elig_moe = set(reg_map.keys()) - inelig
    elig_ug = {u for u in elig_moe if reg_map[u].get("level") == "本科"}
    elig_voc = {u for u in elig_moe if reg_map[u].get("level") == "专科"}
    elig_elite = {u for u in elig_moe if reg_map[u].get("uni_tier") in ELITE_TIERS}

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_uni_any: dict[str, set[int]] = defaultdict(set)
    by_uni_t1: dict[str, set[int]] = defaultdict(set)
    by_uni_t1_dest: dict[str, set[int]] = defaultdict(set)

    for r in panel:
        u = r["uni_name_cn"]
        y = int(r["cohort_year"])
        by_uni_any[u].add(y)
        if is_t1(r.get("extraction_method", "")):
            by_uni_t1[u].add(y)
            if r.get("dest_rate") is not None:
                by_uni_t1_dest[u].add(y)

    def summarize(name: str, unis: set[str], y0: int, y1: int) -> None:
        yrs = list(range(y0, y1 + 1))
        denom = len(unis) * len(yrs)
        any_cells = sum(1 for u in unis for y in yrs if y in by_uni_any[u])
        t1_cells = sum(1 for u in unis for y in yrs if y in by_uni_t1[u])
        t1_dest_cells = sum(1 for u in unis for y in yrs if y in by_uni_t1_dest[u])
        any_unis = sum(1 for u in unis if any(y in by_uni_any[u] for y in yrs))
        t1_unis = sum(1 for u in unis if any(y in by_uni_t1[u] for y in yrs))
        yr_any = {y: sum(1 for u in unis if y in by_uni_any[u]) for y in yrs}
        yr_t1 = {y: sum(1 for u in unis if y in by_uni_t1[u]) for y in yrs}
        print(f"\n[{name}] N={len(unis)} | Window={y0}-{y1} ({len(yrs)} yrs, grid={denom})")
        print(f"  Cross-sectional schools: Any={any_unis}/{len(unis)} ({any_unis/len(unis)*100:.2f}%) | Tier-1={t1_unis}/{len(unis)} ({t1_unis/len(unis)*100:.2f}%)")
        print(f"  Longitudinal grid cells: Any={any_cells}/{denom} ({any_cells/denom*100:.2f}%) | Tier-1={t1_cells}/{denom} ({t1_cells/denom*100:.2f}%) | Tier-1 w/ dest_rate={t1_dest_cells}/{denom} ({t1_dest_cells/denom*100:.2f}%)")
        print(f"  By year Any: {yr_any}")
        print(f"  By year T1 : {yr_t1}")

    print(f"Master Panel Totals: unique_unis={len(by_uni_any)} | total_rows={len(panel)} | T1_rows={sum(1 for r in panel if is_t1(r.get('extraction_method','')))} | T1_dest_rows={sum(1 for r in panel if is_t1(r.get('extraction_method','')) and r.get('dest_rate') is not None)}")
    summarize("ALL MOE Eligible (2018-2025)", elig_moe, 2018, 2025)
    summarize("ALL MOE Eligible (2018-2023)", elig_moe, 2018, 2023)
    summarize("Regular Undergrad (2018-2025)", elig_ug, 2018, 2025)
    summarize("Regular Undergrad (2018-2024)", elig_ug, 2018, 2024)
    summarize("Elite 141 985/211/DFC (2018-2025)", elig_elite, 2018, 2025)
    summarize("Elite 141 985/211/DFC (2018-2024)", elig_elite, 2018, 2024)
    summarize("Vocational Colleges (2018-2025)", elig_voc, 2018, 2025)
    summarize("Vocational Colleges (2018-2023)", elig_voc, 2018, 2023)

    yr_2026_any = sum(1 for r in panel if int(r["cohort_year"]) == 2026)
    yr_2026_t1 = sum(1 for r in panel if int(r["cohort_year"]) == 2026 and is_t1(r.get("extraction_method", "")))
    print(f"\n[2026 Early Releases] Any={yr_2026_any} | Tier-1={yr_2026_t1}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
