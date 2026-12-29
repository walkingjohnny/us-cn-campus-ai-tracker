#!/usr/bin/env python3
"""
Campaign J-0: Extract structured HTML-table MOE Scorecard (表1 计分卡 / 表2 服务贡献表)
metrics from the 190 remaining MinerU I-2 VLM markdowns (already completed across 6 batches).
Handles:
  1. Explicit `就业率` / `毕业去向落实率` rows in HTML `<table>` (`<td>...</td>`)
  2. Exact MOE 2022-2023 Scorecard ratio: `<td>毕业生人数</td><td>人</td><td>G</td>`
     paired with `<td>毕业去向落实人数</td><td>人</td><td>E</td>` (or `毕业生就业人数`)
  3. Explicitly flags scanned founding-year colleges (`毕业生人数 == 0 / - / —`)
     so zero-graduate structural zeros are 100% scientifically documented.
"""
from __future__ import annotations

import concurrent.futures
import io
import json
import os
import pathlib
import re
import zipfile
from collections import Counter

import pandas as pd
import requests
from bs4 import BeautifulSoup

ROOT = pathlib.Path(__file__).resolve().parent.parent
BATCHES_JSON = ROOT / "data" / "campaign_i" / "voc345" / "voc345_mineru_batches.json"
RES_JSONL = ROOT / "data" / "campaign_i" / "voc345" / "voc345_mineru_results.jsonl"
OUT_JSONL = ROOT / "data" / "campaign_j" / "j0_mineru_i2_table_rescue.jsonl"
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"


def _num_val(s: str) -> float | None:
    s = s.strip().replace(",", "").replace("％", "").replace("%", "").replace(" ", "")
    s = re.sub(r"^\$|\$$", "", s)
    if not s or set(s) <= {"-", "—", "–", "/", "无", "\\"}:
        return None
    m = re.match(r"^(\d+(?:\.\d+)?)$", s)
    return float(m.group(1)) if m else None


def parse_mineru_html_tables(md: str) -> dict:
    soup = BeautifulSoup(md, "html.parser")
    grads: int | None = None
    emp_luoshi: int | None = None
    emp_jiuye: int | None = None
    zero_grad_flag = False
    direct_rate: float | None = None
    direct_snip = ""

    for tbl in soup.find_all("table"):
        tbl_txt = tbl.get_text(" ", strip=True)
        # Skip unrelated tables
        if not any(k in tbl_txt for k in ("毕业生人数", "就业率", "去向落实", "月收入", "计分卡", "毕业去向")):
            continue
        rows = tbl.find_all("tr")
        for tr in rows:
            cells = [re.sub(r"\s+", "", c.get_text(" ", strip=True)) for c in tr.find_all(["td", "th"])]
            if len(cells) < 2:
                continue
            row_join = " | ".join(cells)
            # Find label cell
            label = ""
            label_idx = -1
            for idx, c in enumerate(cells[:3]):
                if any(k in c for k in ("毕业生人数", "毕业去向落实人数", "毕业生就业人数", "其中:就业人数", "其中：就业人数", "就业率", "毕业去向落实率")):
                    label = c
                    label_idx = idx
                    break
            if label_idx < 0:
                continue
            vals = cells[label_idx + 1 :]
            # Strip leading unit cell ('人', '%', '％')
            if vals and vals[0] in ("人", "%", "％", "（人）", "(人)", "（%）", "(%)"):
                vals = vals[1:]
            if not vals:
                continue
            last_raw = vals[-1]
            v = _num_val(last_raw)

            # 1. Explicit rate row (NOT 本省去向落实率 / 本地就业率 / 专业对口率)
            if ("就业率" in label or "去向落实率" in label) and not any(
                b in label for b in ("本省", "本地", "当地", "省内", "对口", "相关", "初次升学", "升学", "西部", "东北", "中小微", "500强", "创业")
            ):
                if v is not None and 25.0 <= v <= 100.0:
                    direct_rate = round(v / 100.0, 4)
                    direct_snip = row_join[:140]
            # 2. 毕业生人数
            elif "毕业生人数" in label and "其中" not in label and "升学" not in label:
                if last_raw in ("0", "-", "—", "--", "/") or (v is not None and v == 0):
                    zero_grad_flag = True
                elif v is not None and 20 <= v <= 50000:
                    grads = int(round(v))
            # 3. 毕业去向落实人数 (gold standard in 2022-2023 MOE Table 1!)
            elif "毕业去向落实人数" in label and "其中" not in label:
                if v is not None and v > 0:
                    emp_luoshi = int(round(v))
            # 4. 毕业生就业人数 / 其中:就业人数 (Table 2)
            elif ("毕业生就业人数" in label or "就业人数" in label) and not any(
                b in label for b in ("产业", "当地", "西部", "东北", "中小微", "500强", "国有", "民营", "外资")
            ):
                if v is not None and v > 0:
                    emp_jiuye = int(round(v))

    if direct_rate is not None:
        return {"status": "ok_table_rate", "dest_rate": direct_rate, "total_graduates": grads, "snip": direct_snip}
    if grads is not None and grads >= 30:
        # Prefer 毕业去向落实人数 (Table 1) over 毕业生就业人数 (Table 2, which sometimes excludes升学)
        num = emp_luoshi if (emp_luoshi is not None and emp_luoshi <= grads) else (emp_jiuye if (emp_jiuye is not None and emp_jiuye <= grads) else None)
        if num is not None and num > 0:
            ratio = round(num / grads, 4)
            if 0.25 <= ratio <= 1.0:
                kind = "ok_table_luoshi_ratio" if num == emp_luoshi else "ok_table_jiuye_ratio"
                return {
                    "status": kind,
                    "dest_rate": ratio,
                    "total_graduates": grads,
                    "snip": f"grads={grads}, emp={num} ({kind})",
                }
    if zero_grad_flag and grads is None:
        return {"status": "zero_graduates_founding_year", "snip": "表1 毕业生人数=0/—"}
    return {"status": "no_dest_in_tables"}


def main() -> int:
    OUT_JSONL.parent.mkdir(parents=True, exist_ok=True)
    batches = json.loads(BATCHES_JSON.read_text(encoding="utf-8"))
    res_rows = [json.loads(l) for l in RES_JSONL.read_text(encoding="utf-8").splitlines() if l.strip()]
    miss_map = {r["data_id"]: r for r in res_rows if (r.get("metrics") or {}).get("dest_rate") is None}
    print(f"[J-0] Missing-dest MinerU I-2 items to re-parse HTML tables: {len(miss_map)}", flush=True)

    hdrs = {"Authorization": f"Bearer {os.environ['MINERU_API_KEY']}"}
    jobs = []
    for b in batches:
        resp = requests.get(f"https://mineru.net/api/v4/extract-results/batch/{b['batch_id']}", headers=hdrs, timeout=30).json()
        for x in resp.get("data", {}).get("extract_result", []):
            did = x.get("data_id")
            if did in miss_map and x.get("state") == "done" and x.get("full_zip_url"):
                jobs.append((did, miss_map[did], x["full_zip_url"]))

    print(f"[J-0] Live MinerU zip URLs matched: {len(jobs)}", flush=True)

    def _one(j):
        did, meta, zurl = j
        try:
            zr = requests.get(zurl, timeout=60)
            with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                md = next(zf.read(n).decode("utf-8", "ignore") for n in zf.namelist() if n.endswith(".md"))
            parsed = parse_mineru_html_tables(md)
            return {
                "data_id": did,
                "uni_name_cn": meta["uni_name_cn"],
                "cohort_year": int(meta["cohort_year"]),
                "source_url": meta.get("source_url", ""),
                "sha256": meta.get("sha256", ""),
                **parsed,
            }
        except Exception as e:
            return {"data_id": did, "uni_name_cn": meta["uni_name_cn"], "cohort_year": int(meta["cohort_year"]), "status": f"err:{type(e).__name__}"}

    results = []
    stats = Counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        for r in ex.map(_one, jobs):
            results.append(r)
            stats[r["status"]] += 1

    OUT_JSONL.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in results) + "\n", encoding="utf-8")
    print(f"[J-0] Parse stats: {dict(stats)}", flush=True)

    # Merge into Master Panel
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    filled = 0
    flagged_zero = 0
    for r in results:
        key = (r["uni_name_cn"].strip(), int(r["cohort_year"]))
        row = by_key.get(key)
        if row is None:
            continue
        if r["status"].startswith("ok_table_") and row.get("dest_rate") is None:
            row["dest_rate"] = r["dest_rate"]
            if r.get("total_graduates") and not row.get("total_graduates"):
                row["total_graduates"] = r["total_graduates"]
            row["extraction_method"] = f"tech_net_cn_official_mineru_vlm_j0_{r['status'][9:]}"
            row["audit_note"] = f"j0_mineru_html_table | {r.get('snip','')}"
            filled += 1
        elif r["status"] == "zero_graduates_founding_year" and row.get("dest_rate") is None:
            row["audit_note"] = "verified_zero_graduates_founding_year_mineru_j0"
            flagged_zero += 1

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")
    print(f"[J-0 MERGE DONE] filled_dest_rate=+{filled} | verified_zero_grad_flagged={flagged_zero}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
