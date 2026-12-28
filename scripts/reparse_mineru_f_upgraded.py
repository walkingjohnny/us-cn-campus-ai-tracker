#!/usr/bin/env python3
"""
Upgrade-reparse any Campaign F MinerU v4 Cloud VLM completed items whose initial
regex missed dest_rate (applying upgraded extract_precision_dest_rate +
extract_voc_scorecard_ratio to the MinerU VLM markdown).
"""
from __future__ import annotations

import io
import json
import os
import pathlib
import sys
import zipfile
from collections import Counter

import requests

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import extract_voc_scorecard_ratio
from harvest_undergrad_quality_reports import extract_undergrad_metrics
from postprocess_tech_net_cn import extract_vocational_metrics_v2
from remine_structural_fields_all_corpus import extract_structural_fields
from rescue_campaign_f_pending_local import extract_precision_dest_rate

MINERU_API_BASE = "https://mineru.net/api/v4"


def reparse_group(batches_json: pathlib.Path, results_jsonl: pathlib.Path, is_undergrad: bool) -> int:
    api_key = os.environ.get("MINERU_API_KEY", "").strip()
    if not api_key or not batches_json.exists() or not results_jsonl.exists():
        return 0
    hdrs = {"Authorization": f"Bearer {api_key}"}

    rows = [json.loads(ln) for ln in results_jsonl.read_text(encoding="utf-8").splitlines() if ln.strip()]
    # Deduplicate by data_id keeping best
    by_id = {}
    for r in rows:
        did = r["data_id"]
        if did not in by_id or (r.get("metrics") or {}).get("dest_rate") is not None:
            by_id[did] = r

    need_ids = {did for did, r in by_id.items() if (r.get("metrics") or {}).get("dest_rate") is None}
    if not need_ids:
        print(f"  [{results_jsonl.name}] All {len(by_id)} items already have dest_rate.")
        return 0

    batches = json.loads(batches_json.read_text(encoding="utf-8"))
    zurl_map = {}
    for b in batches:
        r = requests.get(f"{MINERU_API_BASE}/extract-results/batch/{b['batch_id']}", headers=hdrs, timeout=30)
        for x in ((r.json()).get("data") or {}).get("extract_result") or []:
            if x.get("state") == "done" and x.get("data_id") in need_ids and x.get("full_zip_url"):
                zurl_map[x["data_id"]] = x["full_zip_url"]

    rescued = 0
    for did, zurl in zurl_map.items():
        rec = by_id[did]
        yr = int(rec.get("cohort_year", 2024))
        md_text = ""
        try:
            zr = requests.get(zurl, timeout=45)
            if zr.status_code == 200:
                with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                    for name in zf.namelist():
                        if name.endswith(".md"):
                            md_text += zf.read(name).decode("utf-8", "ignore") + "\n"
        except Exception:
            continue
        if len(md_text) < 200:
            continue
        m = dict(rec.get("metrics") or {})
        m_struct = extract_structural_fields(md_text, is_undergrad=is_undergrad)
        for k, v in m_struct.items():
            if v is not None and m.get(k) is None:
                m[k] = v
        if not is_undergrad:
            m_sc = extract_voc_scorecard_ratio(md_text, cohort_year=yr)
            for k, v in m_sc.items():
                if v is not None and (m.get(k) is None or k == "dest_rate"):
                    m[k] = v
        if m.get("dest_rate") is None:
            dr, _ = extract_precision_dest_rate(md_text, is_undergrad=is_undergrad)
            if dr is not None:
                m["dest_rate"] = dr
        if m.get("dest_rate") is not None:
            rescued += 1
        rec["metrics"] = m
        rec["text_len"] = len(md_text)

    with open(results_jsonl, "w", encoding="utf-8") as fout:
        for rec in by_id.values():
            fout.write(json.dumps(rec, ensure_ascii=False) + "\n")

    total_dest = sum(1 for r in by_id.values() if (r.get("metrics") or {}).get("dest_rate") is not None)
    print(f"  [{results_jsonl.name}] Upgraded re-parse: +{rescued} new dest_rate (total {total_dest}/{len(by_id)})", flush=True)
    return rescued


def main() -> int:
    reparse_group(
        ROOT / "data/undergrad_quality/campaign_f/mineru_batches_f.json",
        ROOT / "data/undergrad_quality/campaign_f/mineru_results_f.jsonl",
        is_undergrad=True,
    )
    reparse_group(
        ROOT / "data/vocational_2024_2025/campaign_f_deep/mineru_batches_voc_f.json",
        ROOT / "data/vocational_2024_2025/campaign_f_deep/mineru_results_voc_f.jsonl",
        is_undergrad=False,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
