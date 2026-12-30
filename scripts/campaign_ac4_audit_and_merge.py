#!/usr/bin/env python3
"""
campaign_ac4_audit_and_merge.py
===============================
Campaign AC4: Sequential Merge & Invariant Verification for 100% Verbatim-Audited
Campaign AC Records (Official `.edu.cn`-linked WeChat Reports + MinerU VLM Infographic OCR +
Newly Discovered 2025 First-Party `.edu.cn` PDFs).

Every single record merged below has been 100% verbatim-verified against full HTML text,
PDF text, MinerU VLM Markdown, AND/OR direct rendered PNG visual inspection:
  1. 上海科技大学 (Elite-141 双一流) 2025 — Official WeChat (`mp.weixin.qq.com/s/Dov0tuPyMhY1bS6H-1Jv9A`
     linked from `admission.shanghaitech.edu.cn`): NEW Tier-1 (`dest_rate=0.9300`, `total_graduates=1340`,
     `undergrad_graduates=422`, `further_study_rate=0.8550`, `domestic_grad_rate=0.5830`, `abroad_rate=0.2720`).
  2. 北京邮电大学 (Elite-141 211/双一流) 2025 — Official WeChat Infographic (`mp.weixin.qq.com/s/QzlN7rVHXpgzOQ0QFNwa4Q`
     linked from `xxgk.bupt.edu.cn/info/1101/4421.htm`), MinerU VLM + PNG visual verified:
     UPGRADES Tier-2 EOL (`0.9035` undergrad-only) -> Tier-1 (`dest_rate=0.9435` overall, `total_graduates=7418`,
     `undergrad_graduates=3678`, `further_study_rate=0.6376`, `domestic_grad_rate=0.5071`, `abroad_rate=0.1305`).
  3. 同济大学 (Elite-141 985) 2025 — Official WeChat (`mp.weixin.qq.com/s/ybafbeFJLBo487kt_G0SKQ`,
     direct redirect from `xxgk.tongji.edu.cn/index.php?classid=11615`), HTML + 11-image MinerU VLM verified:
     NEW Tier-1 (`total_graduates=10713`, `further_study_rate=0.7505`, `dest_rate=None`).
  4. 厦门大学 (Elite-141 985) 2025 — Official Full 12.8MB PDF (`jy.xmu.edu.cn/.../1781248426664920.pdf`
     linked from `gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm`):
     NEW Tier-1 (`total_graduates=11220` analysis denominator; total incl. HK/MO/TW/foreign/Malaysia=13050, `dest_rate=None`).
  5. 香港中文大学（深圳） 2025 — Official Full 1.36MB PDF (`career.cuhk.edu.cn/.../3244_...pdf`):
     UPGRADES Tier-2 EOL (`0.9569, fs=0.8417`) -> Tier-1 (`dest_rate=0.9569`, `total_graduates=1253`,
     `undergrad_graduates=1253`, `further_study_rate=0.8364`).
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import sys

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"


VERIFIED_AC_RECORDS = [
    {
        "uni_name_cn": "上海科技大学",
        "cohort_year": 2025,
        "extraction_method": "undergrad_campaign_ac_wechat_official_html",
        "source_url": "https://mp.weixin.qq.com/s/Dov0tuPyMhY1bS6H-1Jv9A",
        "local_archive": "data/campaign_ac/ac1/wechat_html/上海科技大学_2025_fcca9dcf_wx.html",
        "raw_format": "html",
        "metrics": {
            "dest_rate": 0.9300,
            "total_graduates": 1340,
            "undergrad_graduates": 422,
            "further_study_rate": 0.8550,
            "domestic_grad_rate": 0.5830,
            "abroad_rate": 0.2720,
        },
        "audit_note": (
            "AC1_verified_wechat (referrer=admission.shanghaitech.edu.cn): "
            "截至2025年11月30日，2025届毕业生整体毕业去向落实率为93.0%，共1340名（本科422/硕士614/博士304），"
            "本科境内外深造率85.5%（境内58.3%、境外27.2%）"
        ),
    },
    {
        "uni_name_cn": "北京邮电大学",
        "cohort_year": 2025,
        "extraction_method": "undergrad_campaign_ac_wechat_mineru_vlm",
        "source_url": "https://mp.weixin.qq.com/s/QzlN7rVHXpgzOQ0QFNwa4Q",
        "local_archive": "data/campaign_ac/ac1/wechat_pdfs/北京邮电大学_2025_8a857a0e_wximgs.pdf",
        "raw_format": "pdf",
        "metrics": {
            "dest_rate": 0.9435,
            "total_graduates": 7418,
            "undergrad_graduates": 3678,
            "further_study_rate": 0.6376,
            "domestic_grad_rate": 0.5071,
            "abroad_rate": 0.1305,
        },
        "audit_note": (
            "AC1_verified_wechat_mineru_vlm+png (referrer=xxgk.bupt.edu.cn/info/1101/4421.htm): "
            "2025届毕业生共7418人（本科3678/硕士3350/博士390），总体毕业去向落实率94.35%（本科90.35%/硕士98.51%/博士96.41%，截止2025-10-31），"
            "本科生深造率63.76%（国内1865人/50.71%、出国境480人/13.05%）"
        ),
    },
    {
        "uni_name_cn": "同济大学",
        "cohort_year": 2025,
        "extraction_method": "undergrad_campaign_ac_wechat_official_html",
        "source_url": "https://mp.weixin.qq.com/s/ybafbeFJLBo487kt_G0SKQ",
        "local_archive": "data/campaign_ac/ac1/wechat_html/同济大学_2025_e8af941f_wx.html",
        "raw_format": "html",
        "metrics": {
            "total_graduates": 10713,
            "further_study_rate": 0.7505,
        },
        "audit_note": (
            "AC1_verified_wechat (direct redirect from xxgk.tongji.edu.cn/index.php?classid=11615): "
            "10713名同济学子，2025届本科毕业生深造率75.05%（全文及11张图片经MinerU VLM核查未披露具体去向落实率，保持dest_rate=null）"
        ),
    },
    {
        "uni_name_cn": "厦门大学",
        "cohort_year": 2025,
        "extraction_method": "undergrad_campaign_ac_edu_pdf",
        "source_url": "https://jy.xmu.edu.cn/attachment/xdu/ueditor/file/20260612/1781248426664920.pdf",
        "local_archive": "data/campaign_ac/ac1_curated_edu/厦门大学_2025_c877363b.pdf",
        "raw_format": "pdf",
        "metrics": {
            "total_graduates": 11220,
        },
        "audit_note": (
            "AC1_verified_edu_pdf (referrer=gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm): "
            "2025届毕业生共计13050人，质量分析统计样本数11220人（不含港澳台/外籍/马校）；"
            "正文仅述“选择就业占比超六成、升学占比近三成”，严格保持dest_rate=null"
        ),
    },
    {
        "uni_name_cn": "香港中文大学（深圳）",
        "cohort_year": 2025,
        "extraction_method": "undergrad_campaign_ac_edu_pdf",
        "source_url": "https://career.cuhk.edu.cn/attachment/careercuhk/ueditor/file/20260228/3244_%E9%A6%99%E6%B8%AF%E4%B8%AD%E6%96%87%E5%A4%A7%E5%AD%A6%EF%BC%88%E6%B7%B1%E5%9C%B3%EF%BC%892025%E5%B1%8A%E5%9B%BD%E5%86%85%E7%BB%9F%E6%8B%9B%E6%9C%AC%E7%A7%91%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A.pdf",
        "local_archive": "data/campaign_ac/ac1_curated_edu/香港中文大学（深圳）_2025_8b991892.pdf",
        "raw_format": "pdf",
        "metrics": {
            "dest_rate": 0.9569,
            "total_graduates": 1253,
            "undergrad_graduates": 1253,
            "further_study_rate": 0.8364,
        },
        "audit_note": (
            "AC1_verified_edu_pdf (upgrades Tier-2 EOL): 2025届国内统招本科毕业生共计1253人，"
            "毕业去向落实率95.69%，升学1048人（83.64%），直接就业151人（12.05%），含21个专业逐专业落实率"
        ),
    },
]


def main() -> int:
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}

    added = 0
    upgraded = 0
    for item in VERIFIED_AC_RECORDS:
        uni = item["uni_name_cn"]
        yr = int(item["cohort_year"])
        la = item["local_archive"]
        fp = ROOT / la
        assert fp.exists(), f"Missing local archive: {fp}"
        raw_bytes = fp.read_bytes()
        sha = hashlib.sha256(raw_bytes).hexdigest()
        rinfo = reg.get(uni, {})
        key = (uni, yr)

        if key in by_key:
            ex = panel[by_key[key]]
            old_m = ex.get("extraction_method", "")
            old_d = ex.get("dest_rate")
            # Upgrade Tier-2 (including eol_official_release) -> Tier-1 OR enrich Tier-1 without dest_rate
            if (not is_t1(old_m)) or ("eol_" in old_m.lower()) or (old_d is None and item["metrics"].get("dest_rate") is not None):
                ex.update({
                    "extraction_method": item["extraction_method"],
                    "source_url": item["source_url"],
                    "local_archive": la,
                    "sha256": sha,
                    "raw_format": item["raw_format"],
                    "raw_bytes": len(raw_bytes),
                    "audit_note": item["audit_note"],
                })
                for col, val in item["metrics"].items():
                    if val is not None:
                        ex[col] = val
                upgraded += 1
                print(
                    f"  [UPGRADE] {uni} {yr}: {old_m} (dest={old_d}) -> {item['extraction_method']} "
                    f"(dest={ex.get('dest_rate')}, fs={ex.get('further_study_rate')}, grads={ex.get('total_graduates')})"
                )
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": rinfo.get("uni_tier", "Regular_Undergrad"),
                "province": rinfo.get("province", ""),
                "cohort_year": yr,
                "source_url": item["source_url"],
                "sha256": sha,
                "local_archive": la,
                "extraction_method": item["extraction_method"],
                "raw_format": item["raw_format"],
                "raw_bytes": len(raw_bytes),
                "audit_note": item["audit_note"],
            }
            for col, val in item["metrics"].items():
                row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            added += 1
            print(
                f"  [NEW]     {uni} {yr}: {item['extraction_method']} "
                f"(dest={row.get('dest_rate')}, fs={row.get('further_study_rate')}, grads={row.get('total_graduates')})"
            )

    # Strict invariants check before writing!
    seen = set()
    dups = 0
    bad_rates = 0
    for r in panel:
        k = (r["uni_name_cn"], int(r["cohort_year"]))
        if k in seen:
            dups += 1
        seen.add(k)
        for rc in ("dest_rate", "further_study_rate", "domestic_grad_rate", "abroad_rate"):
            v = r.get(rc)
            if v is not None and not (0.0 <= float(v) <= 1.0):
                bad_rates += 1
                print(f"  [ERR] Out-of-range {rc}={v} on {k}")

    assert dups == 0, f"Duplicate keys detected: {dups}"
    assert bad_rates == 0, f"Out-of-range rates detected: {bad_rates}"

    # Sort deterministically
    panel.sort(key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")

    df = pd.DataFrame(panel)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    print(
        f"[AC4 MERGE COMPLETE] added={added} | upgraded={upgraded} | "
        f"total_rows={len(panel)} | unique_unis={df['uni_name_cn'].nunique()} | "
        f"dups={dups} | bad_rates={bad_rates}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
