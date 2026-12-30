#!/usr/bin/env python3
"""
campaign_ab9_merge_mineru_verified.py
=====================================
Campaign AB9 Final Verbatim Merge:
Merges all 11 100%-verbatim-audited MinerU VLM (batch `6a77b8b3`, 16/16 done) +
local XML-DOCX recovery hits cleanly into the master panel & vocational_2024_2025 table,
always pointing `local_archive` & `sha256` to the FULL INTACT ORIGINAL primary-source file
(never a temporary slice!).
"""

from __future__ import annotations

import hashlib
import json
import pathlib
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


def _find_file(pat: str) -> str:
    fs = sorted(ROOT.glob(pat))
    return str(fs[0].relative_to(ROOT)) if fs else ""


def main() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    # Load source URLs from ab9_mineru_queue.json & ab1_image_table_slices.json
    url_map: dict[tuple[str, int], str] = {}
    for jf in [
        ROOT / "data/campaign_ab/ab9_mineru_queue.json",
        ROOT / "data/campaign_ab/ab1/ab1_image_table_slices.json",
    ]:
        if jf.exists():
            for o in json.loads(jf.read_text(encoding="utf-8")):
                su = (o.get("source_url") or "").strip()
                if su:
                    url_map[(o["uni_name_cn"], int(o["cohort_year"]))] = su

    # (uni, year, grp, method, full_file_glob, fallback_url, metrics, audit_note)
    entries = [
        ("东北师范大学", 2020, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_ab/ab7/ug_pdfs/东北师范大学_2020_*.pdf",
         url_map.get(("东北师范大学", 2020), "https://xxgk.nenu.edu.cn/"),
         {"dest_rate": 0.8209, "undergrad_graduates": 3647},
         "AB9 MinerU VLM verbatim Elite-141 211: 表3 本科生初次就业率：2020年本科生3647人，初次就业率82.09%"),
        ("中国社会科学院大学", 2018, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_m/m2/ug_pdfs/中国社会科学院大学_2018_96a70667.pdf",
         url_map.get(("中国社会科学院大学", 2018), "https://xxgk.ucass.edu.cn/"),
         {"dest_rate": 0.9088, "undergrad_graduates": 1096},
         "AB9 MinerU VLM verbatim (p41-46): 18、应届本科生初次就业率 合计1096人，初次就业996人，90.88%"),
        ("广州南方学院", 2020, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_m/m2/ug_pdfs/广州南方学院_2020_10ddac35.pdf",
         url_map.get(("广州南方学院", 2020), "https://www.nfu.edu.cn/"),
         {"dest_rate": 0.7446, "undergrad_graduates": 4644},
         "AB9 MinerU VLM verbatim (p61-63): 表22 应届本科生初次就业率 全校整体4644人，就业3458人，74.46%"),
        ("广州南方学院", 2022, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_k/k23/ug_pdfs/广州南方学院_2022_d2905180.pdf",
         url_map.get(("广州南方学院", 2022), "https://www.nfu.edu.cn/"),
         {"dest_rate": 0.7627, "undergrad_graduates": 4909},
         "AB9 MinerU VLM verbatim (p72-74): 表22 应届本科毕业生去向落实率 全校整体4909人，落实3744人，76.27%"),
        ("广州应用科技学院", 2023, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_j/j2/ug_pdfs/广州应用科技学院_2023_9a012141.pdf",
         url_map.get(("广州应用科技学院", 2023), "https://www.gzasc.edu.cn/"),
         {"dest_rate": 0.8477, "undergrad_graduates": 5550},
         "AB9 MinerU VLM verbatim (p19-21): 20.应届本科生初次就业率 全校整体5550人，落实4705人，84.77%"),
        ("聊城大学东昌学院", 2023, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_q/q1/ug_pdfs/聊城大学东昌学院_2023_d2360064.pdf",
         url_map.get(("聊城大学东昌学院", 2023), "https://www.lcudcc.edu.cn/"),
         {"dest_rate": 0.6762, "undergrad_graduates": 2307},
         "AB9 MinerU VLM verbatim (p64-66): 附表9 分专业毕业生去向落实率 全校整体2307人，落实1560人，67.62%"),
        ("聊城大学东昌学院", 2024, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_q/q1/ug_pdfs/聊城大学东昌学院_2024_cf96a166.pdf",
         url_map.get(("聊城大学东昌学院", 2024), "https://www.lcudcc.edu.cn/"),
         {"dest_rate": 0.8455, "undergrad_graduates": 2473},
         "AB9 MinerU VLM verbatim (p64-66): 附表9 分专业毕业生去向落实率 全校整体2473人，落实2091人，84.55%"),
        ("天津职业技术师范大学", 2019, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_n/n1/ug_pdfs/天津职业技术师范大学_2019_5fbbfa3b.pdf",
         url_map.get(("天津职业技术师范大学", 2019), "https://www.tute.edu.cn/"),
         {"dest_rate": 0.8080, "domestic_grad_rate": 0.0490, "abroad_rate": 0.0090, "further_study_rate": 0.0580},
         "AB9 MinerU VLM verbatim (p12-14): 表1-6 2019届本科生就业率80.8%（升学4.9%+出国0.9%），研究生48.1%，专科99.2%"),
        ("攀枝花学院", 2023, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_ab/ab7/ug_pdfs/攀枝花学院_2023_*.pdf",
         url_map.get(("攀枝花学院", 2023), "https://www.pzhu.edu.cn/"),
         {"dest_rate": 0.9260},
         "AB9 MinerU VLM verbatim: 2023届本科毕业生就业总人数2954人，就业率92.60%，升学390人"),
        ("杭州师范大学", 2025, "UG", "undergrad_campaign_ab9_mineru_vlm",
         "data/campaign_ab/ab34/ug_pdfs/杭州师范大学_2026_0f407b09.pdf",
         url_map.get(("杭州师范大学", 2026), "https://career.hznu.edu.cn/news/view/aid/229536/tag/zcfg"),
         {"dest_rate": 0.9549, "total_graduates": 8586, "undergrad_graduates": 6360},
         "AB9 MinerU VLM verbatim (SPA PDF): 2025届毕业生8586人（本科6360+研2226），初次毕业去向落实率95.49%（本科95.30%，研96.03%）"),
        ("阜新高等专科学校", 2025, "VOC", "vocational_campaign_ab9_docx_xml",
         "data/cn_uni_archive/阜新高等专科学校_2025_84496587.docx",
         "https://www.fxgz.com.cn/",
         {"dest_rate": 0.8375, "total_graduates": 2499},
         "AB9 local DOCX XML recovery verbatim: 2025届毕业生总计2499名，截至2025-08-31初次毕业去向落实率83.75%"),
    ]

    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows: list[dict[str, Any]] = []

    added = upgraded = filled_nodest = skipped = 0
    for u, yr, grp, method, fglob, fb_url, m, note in entries:
        la = _find_file(fglob)
        if not la:
            print(f"  [WARN-MISSING] {u} {yr} ({fglob})")
            continue
        fp = ROOT / la
        raw = fp.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        key = (u, yr)
        ri = reg_map.get(u, {})
        tier = ri.get("uni_tier", "Regular_Undergrad" if grp == "UG" else "Vocational")
        prov = ri.get("province", "")

        if key in by_key:
            ex = panel[by_key[key]]
            ex_t1 = is_t1(ex.get("extraction_method", ""))
            if ex_t1 and ex.get("dest_rate") is not None:
                skipped += 1
                continue
            ex.update({
                "extraction_method": method,
                "source_url": ex.get("source_url") or fb_url,
                "sha256": sha,
                "local_archive": la,
                "raw_format": fp.suffix.lstrip(".") or "pdf",
                "raw_bytes": len(raw),
                "audit_note": note,
            })
            for k, v in m.items():
                if v is not None:
                    ex[k] = v
            if ex_t1:
                filled_nodest += 1
            else:
                upgraded += 1
        else:
            row = {
                "uni_name_cn": u,
                "uni_tier": tier,
                "province": prov,
                "cohort_year": yr,
                "source_url": fb_url,
                "sha256": sha,
                "local_archive": la,
                "extraction_method": method,
                "raw_format": fp.suffix.lstrip(".") or "pdf",
                "raw_bytes": len(raw),
                "audit_note": note,
            }
            for k, v in m.items():
                if v is not None:
                    row[k] = v
            panel.append(row)
            by_key[key] = len(panel) - 1
            added += 1

        if grp == "VOC" and yr in (2024, 2025) and m.get("dest_rate") is not None and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
                "uni_name_cn": u,
                "province": prov,
                "cohort_year": yr,
                "dest_rate": m["dest_rate"],
                "further_study_rate": m.get("further_study_rate"),
                "total_graduates": m.get("total_graduates"),
                "source_url": fb_url,
                "local_archive": la,
                "sha256": sha,
                "extraction_method": method,
            })

    # Invariant checks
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

    print(
        f"[AB9 MERGE COMPLETE] added={added} | upgraded_T2->T1={upgraded} | "
        f"filled_nodest={filled_nodest} | skipped={skipped} | new_voc2425={len(new_voc_rows)} | "
        f"total_panel_rows={len(panel)}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
