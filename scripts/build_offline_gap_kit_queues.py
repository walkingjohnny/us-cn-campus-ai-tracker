#!/usr/bin/env python3
"""
build_offline_gap_kit_queues.py
===============================
Generates the 3 exact, priority-sorted offline China-IP + WeChat gap-filling CSV queues
from the current verified Master Panel (`config/cn_uni_employment_panel.json`) and
MOE Master Registry (`data/cn_master_university_registry.json`):

  - offline_kit/queues/batch1_waf8_and_elite141_2024_2025.csv
      * P0_WAF_ZERO_T1: 5 Elite-141 Zero-T1 China-IP WAF schools + 3 other WAF schools
      * P1_ELITE141_2024_2025: All Elite-141 schools missing 2024 and/or 2025 Tier-1
  - offline_kit/queues/batch2_undergrad_zerot1_and_2024_2025.csv
      * P2A_UG_ZERO_T1: Non-elite Regular Undergrad schools with 0 Tier-1 years
      * P2B_UG_2024_2025: Remaining Regular Undergrad missing 2024 and/or 2025 Tier-1
  - offline_kit/queues/batch3_vocational_zerot1_and_2024_2025.csv
      * P3A_VOC_ZERO_T1: Vocational colleges with 0 Tier-1 years
      * P3B_VOC_2024_2025: Remaining Vocational colleges missing 2024 and/or 2025 Tier-1
  - offline_kit/queues/summary_offline_gaps.json
"""

from __future__ import annotations

import csv
import json
import pathlib
import sys
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from finalize_campaign_f_audit import ELITE_TIERS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
OUT_DIR = ROOT / "offline_kit" / "queues"

WAF_DOMAINS = (
    "ecnu.edu.cn",
    "cqu.edu.cn",
    "scu.edu.cn",
    "hit.edu.cn",
    "xzu.edu.cn",
    "ppsuc.edu.cn",
    "njit.edu.cn",
    "lzre.edu.cn",
)

# High-value direct seed URLs for the 8 known China-IP WAF domains
WAF_KNOWN_SEEDS = {
    "哈尔滨工业大学": ["https://job.hit.edu.cn/", "https://xxgk.hit.edu.cn/"],
    "四川大学": ["https://jy.scu.edu.cn/", "https://xxgk.scu.edu.cn/"],
    "重庆大学": ["https://job.cqu.edu.cn/", "https://xxgk.cqu.edu.cn/"],
    "中国人民公安大学": ["https://xxgk.ppsuc.edu.cn/", "https://jy.ppsuc.edu.cn/"],
    "西藏大学": ["https://xxgk.utibet.edu.cn/", "https://jy.utibet.edu.cn/", "https://www.utibet.edu.cn/"],
    "华东师范大学": [
        "https://xxgk.ecnu.edu.cn/fb/41/c11889a785217/page.htm",
        "https://xxgk.ecnu.edu.cn/",
        "https://career.ecnu.edu.cn/",
    ],
    "南京工程学院": ["https://xxgk.njit.edu.cn/", "https://njit.91job.org.cn/"],
    "兰州资源环境职业技术大学": ["https://xxgk.lzre.edu.cn/", "https://www.lzre.edu.cn/"],
}

FIELDS = [
    "priority",
    "uni_name_cn",
    "uni_tier",
    "level",
    "province",
    "root_domain",
    "is_waf_china_ip",
    "existing_t1_years",
    "missing_2024_2025",
    "missing_years_2018_2025",
    "t2_upgradeable_years",
    "seed_edu_urls",
    "suggested_wechat_queries",
]


def _derive_parent_dirs(urls: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for u in urls:
        try:
            p = urllib.parse.urlparse(u)
            if not p.scheme.startswith("http") or not p.netloc:
                continue
            if any(bad in p.netloc.lower() for bad in ("tech.net.cn", "mp.weixin.qq.com", "eol.cn", "gaokao.cn", "dxsbb.com")):
                continue
            root_u = f"{p.scheme}://{p.netloc}/"
            parts = [x for x in p.path.split("/") if x]
            cands = []
            if len(parts) >= 2:
                cands.append(f"{p.scheme}://{p.netloc}/{'/'.join(parts[:-1])}/")
            cands.append(root_u)
            for c in cands:
                if c not in seen:
                    seen.add(c)
                    out.append(c)
        except Exception:
            continue
    return out[:4]


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    raw_in = json.loads(INELIG_JSON.read_text(encoding="utf-8"))
    if isinstance(raw_in, list):
        inelig = {x["uni_name_cn"] if isinstance(x, dict) else x for x in raw_in}
    else:
        vals = raw_in.get("ineligible_universities") or raw_in.get("universities") or list(raw_in.keys())
        inelig = {x["uni_name_cn"] if isinstance(x, dict) else x for x in vals}

    t1_yrs: dict[str, set[int]] = {}
    t2_yrs: dict[str, set[int]] = {}
    proven_urls: dict[str, list[str]] = {}
    for r in panel:
        u = r["uni_name_cn"]
        y = int(r["cohort_year"])
        if is_t1(r.get("extraction_method", "")):
            t1_yrs.setdefault(u, set()).add(y)
            src = (r.get("source_url") or "").strip()
            if src.startswith("http"):
                proven_urls.setdefault(u, []).append(src)
        else:
            t2_yrs.setdefault(u, set()).add(y)

    b1_rows: list[dict] = []
    b2_rows: list[dict] = []
    b3_rows: list[dict] = []

    for rinfo in reg:
        u = rinfo["uni_name_cn"]
        if u in inelig:
            continue
        dom = (rinfo.get("root_domain") or "").strip().lower()
        tier = rinfo.get("uni_tier", "")
        lvl = rinfo.get("level", "")
        prov = rinfo.get("province", "")
        is_elite = tier in ELITE_TIERS
        is_waf = (u in WAF_KNOWN_SEEDS) or any(w in dom for w in WAF_DOMAINS)

        have_t1 = sorted(y for y in t1_yrs.get(u, set()) if 2018 <= y <= 2026)
        have_t1_set = set(have_t1)
        miss_all = [y for y in range(2018, 2026) if y not in have_t1_set]
        miss_2425 = [y for y in (2024, 2025) if y not in have_t1_set]
        t2_up = sorted(y for y in t2_yrs.get(u, set()) if y not in have_t1_set)
        is_zero_t1 = len(have_t1) == 0

        # Build clean seed URLs
        seeds: list[str] = []
        if u in WAF_KNOWN_SEEDS:
            seeds.extend(WAF_KNOWN_SEEDS[u])
        for ps in _derive_parent_dirs(proven_urls.get(u, [])):
            if ps not in seeds:
                seeds.append(ps)
        if dom:
            for sub in (f"https://xxgk.{dom}/", f"https://jy.{dom}/", f"https://career.{dom}/", f"https://www.{dom}/"):
                if sub not in seeds:
                    seeds.append(sub)

        # Build crisp WeChat search queries for the target missing years
        wx_qs = []
        if 2025 in miss_2425:
            wx_qs.append(f"{u} 2025届 毕业生 去哪儿了 就业质量")
        if 2024 in miss_2425:
            wx_qs.append(f"{u} 2024届 毕业生 就业质量报告")
        if is_zero_t1 and not wx_qs:
            wx_qs.append(f"{u} 毕业生就业质量年度报告")

        base_row = {
            "uni_name_cn": u,
            "uni_tier": tier,
            "level": lvl,
            "province": prov,
            "root_domain": dom,
            "is_waf_china_ip": "1" if is_waf else "0",
            "existing_t1_years": ",".join(map(str, have_t1)),
            "missing_2024_2025": ",".join(map(str, miss_2425)),
            "missing_years_2018_2025": ",".join(map(str, miss_all)),
            "t2_upgradeable_years": ",".join(map(str, t2_up)),
            "seed_edu_urls": " | ".join(seeds[:5]),
            "suggested_wechat_queries": " ; ".join(wx_qs),
        }

        # Route to Batch 1, 2, or 3
        if is_waf and (is_zero_t1 or miss_2425 or is_elite):
            row = dict(base_row, priority="P0_WAF_ZERO_T1" if is_zero_t1 else "P0_WAF_CHINA_IP")
            b1_rows.append(row)
        elif is_elite and (is_zero_t1 or miss_2425):
            row = dict(base_row, priority="P0_ELITE_ZERO_T1" if is_zero_t1 else "P1_ELITE141_2024_2025")
            b1_rows.append(row)
        elif lvl == "本科":
            if is_zero_t1:
                b2_rows.append(dict(base_row, priority="P2A_UG_ZERO_T1"))
            elif miss_2425:
                b2_rows.append(dict(base_row, priority="P2B_UG_2024_2025"))
        else:
            if is_zero_t1:
                b3_rows.append(dict(base_row, priority="P3A_VOC_ZERO_T1"))
            elif miss_2425:
                b3_rows.append(dict(base_row, priority="P3B_VOC_2024_2025"))

    # Sort each batch deterministically (highest priority first, then province, then name)
    b1_rows.sort(key=lambda r: (r["priority"], r["province"], r["uni_name_cn"]))
    b2_rows.sort(key=lambda r: (r["priority"], r["province"], r["uni_name_cn"]))
    b3_rows.sort(key=lambda r: (r["priority"], r["province"], r["uni_name_cn"]))

    for fn, rows in [
        ("batch1_waf8_and_elite141_2024_2025.csv", b1_rows),
        ("batch2_undergrad_zerot1_and_2024_2025.csv", b2_rows),
        ("batch3_vocational_zerot1_and_2024_2025.csv", b3_rows),
    ]:
        fp = OUT_DIR / fn
        with fp.open("w", encoding="utf-8-sig", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=FIELDS)
            w.writeheader()
            w.writerows(rows)
        print(f"  [QUEUE] {fn}: {len(rows)} schools")

    summary = {
        "generated_from_commit": "afe0840",
        "batch1_waf_and_elite141": {
            "file": "queues/batch1_waf8_and_elite141_2024_2025.csv",
            "total_schools": len(b1_rows),
            "waf_schools": sum(1 for r in b1_rows if r["is_waf_china_ip"] == "1"),
            "zero_t1_schools": sum(1 for r in b1_rows if r["existing_t1_years"] == ""),
        },
        "batch2_regular_undergrad": {
            "file": "queues/batch2_undergrad_zerot1_and_2024_2025.csv",
            "total_schools": len(b2_rows),
            "zero_t1_schools": sum(1 for r in b2_rows if r["priority"] == "P2A_UG_ZERO_T1"),
        },
        "batch3_vocational": {
            "file": "queues/batch3_vocational_zerot1_and_2024_2025.csv",
            "total_schools": len(b3_rows),
            "zero_t1_schools": sum(1 for r in b3_rows if r["priority"] == "P3A_VOC_ZERO_T1"),
        },
    }
    (OUT_DIR / "summary_offline_gaps.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("[SUMMARY]", json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
