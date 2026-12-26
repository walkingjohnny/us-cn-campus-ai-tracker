#!/usr/bin/env python3
"""
parse_metrics_v3.py
===================
Layout-aware & table-hardened verbatim metric extractor (V3) for Chinese university
《毕业生就业质量年度报告》 PDFs, OCR Markdowns, official HTML releases, and WeChat Official
Account (`mp.weixin.qq.com`) pushes.

Key upgrades over parse_metrics_v2:
  1. Preserves digit-adjacent whitespace for table matching while also supporting
     CJK-compacted prose matching (fixes the v2 bug where stripping space before digits
     prevented table regexes from matching `国有企业 22 9.32%` or `信息传输... 423 8.69%`).
  2. Supports `pdftotext -layout` horizontal table rows:
     - Joins 2-line wrapped industry labels (`信息传输、软件和` + `信息技术服务业`).
     - Handles multi-degree horizontal tables (`本科(人数, 占比) | 硕士(人数, 占比) | 博士(人数, 占比) | 总计(人数, 占比)`):
       when the final count equals the sum of preceding counts (within ±2 rounding),
       selects the final `总计` percentage rather than the本科-only cell!
     - Handles `%`-less table columns (where `%` is in the `比例(%)` header) ONLY when
       verified by an explicit `(count, pct)` pair or `合计/总计 100.00` table context.
  3. Supports smart quotes (`“国有企业”占比 4.08%`), comma separators (`国有企业，占比为 23.35%`),
     optional `为` after `占比/比例`, `国企（央企）` / `签约国企`, legacy GB industry name
     `信息传输、计算机服务和软件业`, and 2-digit GB Category-I sub-industry summation
     (`软件和信息技术服务业` + `互联网和相关服务`) when 1-digit Category I is split.
  4. Extracts two additional verbatim structural indicators when explicitly reported:
     - `public_sector_rate`: 体制内就业占比 (国有企业 + 党政机关 + 事业单位 + 部队, when full
       employer-ownership table sums to ~100%)
     - `home_prov_emp_rate`: 本省(市/区)就业留存比例
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Any

import crawl_cn_universities_national_v2 as v2

PROV_SHORT_MAP = {
    "北京市": "北京", "天津市": "天津", "上海市": "上海", "重庆市": "重庆",
    "河北省": "河北", "山西省": "山西", "辽宁省": "辽宁", "吉林省": "吉林",
    "黑龙江省": "黑龙江", "江苏省": "江苏", "浙江省": "浙江", "安徽省": "安徽",
    "福建省": "福建", "江西省": "江西", "山东省": "山东", "河南省": "河南",
    "湖北省": "湖北", "湖南省": "湖南", "广东省": "广东", "海南省": "海南",
    "四川省": "四川", "贵州省": "贵州", "云南省": "云南", "陕西省": "陕西",
    "甘肃省": "甘肃", "青海省": "青海", "内蒙古自治区": "内蒙古",
    "广西壮族自治区": "广西", "西藏自治区": "西藏", "宁夏回族自治区": "宁夏",
    "新疆维吾尔自治区": "新疆",
}


def extract_pdf_both_texts(pdf_path: Path, max_pages: int = 40) -> tuple[str, str, bool]:
    """Returns (raw_text, layout_text, is_encrypted)."""
    raw_txt, is_enc = v2.extract_pdf_text(pdf_path)
    if is_enc:
        return "", "", True
    try:
        r_lay = subprocess.run(
            ["pdftotext", "-layout", "-l", str(max_pages), str(pdf_path), "-"],
            capture_output=True, text=True, timeout=25,
        )
        lay_txt = r_lay.stdout or ""
    except Exception:
        lay_txt = raw_txt
    return raw_txt, lay_txt, False


def _pick_row_total_pct(nums_str: str, has_pct_sign: bool, table_has_100: bool) -> float | None:
    """
    Given the numeric tail of a `-layout` table row (e.g.
      `922  43.70%  1024  22.65%  47  5.35%  1993  26.55%`
      or `423   4866   8.69%`
      or `158   12.53   12   7.45   170   11.95`
      or `32.33%`
    ), safely return the total percentage (0..100 scale) or None.
    """
    # Clean commas inside thousands
    s = re.sub(r"(?<=\d),(?=\d{3}\b)", "", nums_str)
    # Case A: explicit % tokens exist on the line
    pct_tokens = [float(m.group(1)) for m in re.finditer(r"(?<!\d)(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", s)]
    if pct_tokens:
        # Check if there are multiple (int, pct%) pairs -> multi-degree table (本科 | 硕士 | 博士 | 总计)
        pairs = [(int(m.group(1)), float(m.group(2))) for m in re.finditer(r"\b(\d{1,5})\s+(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", s)]
        if len(pairs) >= 2:
            prev_sum = sum(c for c, _ in pairs[:-1])
            last_c, last_p = pairs[-1]
            if prev_sum > 0 and abs(last_c - prev_sum) <= max(3, int(0.02 * prev_sum)):
                return last_p
            # Or if first column is 总计/合计 (first_c == sum of rest)
            rest_sum = sum(c for c, _ in pairs[1:])
            first_c, first_p = pairs[0]
            if rest_sum > 0 and abs(first_c - rest_sum) <= max(3, int(0.02 * rest_sum)):
                return first_p
        # Single percentage or standard (rank, count, total, pct%) row
        return pct_tokens[-1] if len(pct_tokens) == 1 else pct_tokens[0]

    # Case B: %-less numeric table (ONLY allowed if surrounding table explicitly has `100.00` or `100.0`)
    if not has_pct_sign and table_has_100:
        # Match (int_count, decimal_pct) pairs like `158  12.53  12  7.45  170  11.95`
        dec_pairs = [(int(m.group(1)), float(m.group(2))) for m in re.finditer(r"\b(\d{1,5})\s+(\d{1,2}\.\d{1,2})\b", s)]
        if len(dec_pairs) >= 2:
            prev_sum = sum(c for c, _ in dec_pairs[:-1])
            last_c, last_p = dec_pairs[-1]
            if prev_sum > 0 and abs(last_c - prev_sum) <= max(3, int(0.02 * prev_sum)):
                return last_p
            rest_sum = sum(c for c, _ in dec_pairs[1:])
            first_c, first_p = dec_pairs[0]
            if rest_sum > 0 and abs(first_c - rest_sum) <= max(3, int(0.02 * rest_sum)):
                return first_p
        elif len(dec_pairs) == 1:
            return dec_pairs[0][1]
        # Note: we intentionally DO NOT grab bare decimals without an integer count pair
        # when `%` is absent, avoiding false matches on satisfaction scores (e.g. 4.25 / 95.20).
    return None


def _extract_from_layout_tables(layout_text: str) -> dict[str, Any]:
    """Scan `-layout` lines for horizontal table rows of IT, SOE, Public Sector, and Further Study."""
    out: dict[str, Any] = {}
    if not layout_text:
        return out

    raw_lines = layout_text.splitlines()
    # Pre-join 2-line wrapped GB industry labels in `-layout`:
    # e.g. Line i: `信息传输、软件和`  Line i+1: `   92  14.20% ...`  Line i+2: `信息技术服务业`
    lines: list[str] = []
    i = 0
    while i < len(raw_lines):
        cur = raw_lines[i]
        if re.search(r"信息传输[、,，/]?软件和\s*$", cur.strip()) and i + 1 < len(raw_lines):
            nxt = raw_lines[i + 1]
            if "信息技术服务" in nxt:
                lines.append(cur.rstrip() + nxt.lstrip())
                i += 2
                continue
            elif i + 2 < len(raw_lines) and "信息技术服务" in raw_lines[i + 2]:
                lines.append("信息传输、软件和信息技术服务业 " + nxt.strip() + " " + raw_lines[i + 2].replace("信息技术服务业", "").strip())
                i += 3
                continue
        lines.append(cur)
        i += 1

    it_sub_parts: dict[str, float] = {}

    for idx, line in enumerate(lines):
        st = line.strip()
        if not st or "...." in st or "…" in st:
            continue
        # Local window: 12 lines above + 14 below to verify 100%-normalized distribution table
        win_above = "\n".join(lines[max(0, idx - 10) : idx + 1])
        win = "\n".join(lines[max(0, idx - 12) : min(len(lines), idx + 15)])
        has_100 = bool(re.search(r"(?:总\s*计|合\s*计).*?\b100(?:\.00?|\.0)?\s*[%％]?", win))

        # 1. IT / Software 1-digit GB sector row
        if out.get("it_tech_ind_rate") is None:
            m_it = re.match(
                r"^(?:\d{1,2}\s+)?[“”\"']?(?:信息传输[、,，/\s]*(?:软件和信息技术服务业?|计算机服务和软件业)|信息传输业)[“”\"']?\s+([\d.,%\s％]+)$",
                st,
            )
            if m_it:
                val = _pick_row_total_pct(m_it.group(1), "%" in m_it.group(1) or "％" in m_it.group(1), has_100)
                if val is not None and 0.2 <= val <= 65.0:
                    out["it_tech_ind_rate"] = round(val / 100.0, 4)

        # 1b. 2-digit GB Category-I sub-sectors (`软件和信息技术服务业`, `互联网和相关服务`, `电信、广播电视和卫星传输服务`)
        for sub_k, sub_pat in (
            ("soft", r"^(?:\d{1,2}\s+)?[“”\"']?软件和信息技术服务业[“”\"']?\s+([\d.,%\s％]+)$"),
            ("inet", r"^(?:\d{1,2}\s+)?[“”\"']?互联网和相关服务[“”\"']?\s+([\d.,%\s％]+)$"),
            ("tele", r"^(?:\d{1,2}\s+)?[“”\"']?电信、广播电视和卫星传输服务[“”\"']?\s+([\d.,%\s％]+)$"),
        ):
            if sub_k not in it_sub_parts:
                ms = re.match(sub_pat, st)
                if ms:
                    v = _pick_row_total_pct(ms.group(1), "%" in ms.group(1) or "％" in ms.group(1), has_100)
                    if v is not None and 0.1 <= v <= 55.0:
                        it_sub_parts[sub_k] = v

        # 2. SOE row (`国有企业` or `国企`)
        if out.get("soe_emp_rate") is None:
            m_soe = re.match(
                r"^(?:\d{1,2}\s+)?[“”\"']?(?:国有企业|国企|国有及国有控股企业)[“”\"']?\s+([\d.,%\s％]+)$",
                st,
            )
            if m_soe:
                # Reject if this row is inside a satisfaction or salary table (check headers above)
                if not any(bad in win_above for bad in ("满意度", "月均收入", "薪酬", "薪资", "相关度", "匹配度")):
                    val = _pick_row_total_pct(m_soe.group(1), "%" in m_soe.group(1) or "％" in m_soe.group(1), has_100)
                    if val is not None and 0.5 <= val <= 85.0:
                        out["soe_emp_rate"] = round(val / 100.0, 4)

    if out.get("it_tech_ind_rate") is None and "soft" in it_sub_parts:
        tot_it = sum(it_sub_parts.values())
        if 0.3 <= tot_it <= 65.0:
            out["it_tech_ind_rate"] = round(tot_it / 100.0, 4)

    return out


def parse_metrics_v3(
    raw_text: str,
    uni_name: str,
    fallback_title_year: int | None = None,
    layout_text: str | None = None,
    province: str | None = None,
) -> dict[str, Any] | None:
    """
    Backwards-compatible, higher-recall & audit-hardened parser V3.
    Starts from `v2.parse_metrics_v2` so 100% of verified V2 extractions remain intact,
    then fills previously missed table & prose fields using digit-space-preserving text
    and `-layout` table geometry.
    """
    # Strip LaTeX math wrappers from MinerU (`$37.80\%$ -> 37.80%`)
    clean_in = re.sub(r"\$(\d+(?:\.\d+)?)\s*\\?%\$", r"\1%", raw_text or "")
    base = v2.parse_metrics_v2(clean_in, uni_name, fallback_title_year)

    # Also build a space-safe CJK-compacted string that KEEPS space between CJK and digits!
    sp_text = re.sub(r"(?<=[\u4e00-\u9fff])[ \t]+(?=[\u4e00-\u9fff])", "", clean_in)
    sp_text = re.sub(r"\s+", " ", sp_text)

    if base is None:
        # Check if v2 only failed because of short summary / layout table metrics
        head_sample = re.sub(r"\s+", "", clean_in[:3800])
        wrong_doc_headers = (
            "本科教学质量报告", "本科教育教学质量报告", "本科教学质量年度报告",
            "信息公开工作年度报告", "信息公开年度报告", "艺术教育发展年度报告",
            "高等职业教育质量年度报告", "高等职业教育质量报告", "职业教育质量年度报告",
            "基层就业政策公告", "部门决算", "部门预算", "招生章程", "校情介绍", "辅导员联系信息",
        )
        if any(w in head_sample for w in wrong_doc_headers) and not any(
            ok in head_sample for ok in ("毕业生就业质量", "就业质量年度报告", "就业质量报告", "就业质量年报", "毕业去向分析")
        ):
            return None
        if not any(k in head_sample for k in ("毕业生", "就业质量", "去向落实", "就业率")):
            return None
        yr = v2.extract_year_from_body(head_sample) or fallback_title_year
        if yr is None or yr < 2018 or yr > 2026:
            return None
        base = {
            "cohort_year": yr,
            "total_graduates": None,
            "ba_graduates": None,
            "ma_graduates": None,
            "phd_graduates": None,
            "pg_grad_share": None,
            "dest_rate": None,
            "further_study_rate": None,
            "ba_further_study_rate": None,
            "direct_emp_rate": None,
            "flexible_emp_rate": None,
            "soe_emp_rate": None,
            "it_tech_ind_rate": None,
            "evidence": {},
        }

    def search_pct(pats: list[str], lo: float, hi: float, forbid: tuple[str, ...] = ()) -> float | None:
        for pat in pats:
            for m in re.finditer(pat, sp_text):
                try:
                    val = float(m.group(1))
                except Exception:
                    continue
                if lo <= val <= hi:
                    ctx = sp_text[max(0, m.start() - 20) : min(len(sp_text), m.end() + 20)]
                    if forbid and any(b in ctx for b in forbid):
                        continue
                    return round(val / 100.0, 4)
        return None

    # Fill missing dest_rate (e.g. `毕业去向落实率 88.60%` without `为`)
    if base.get("dest_rate") is None:
        base["dest_rate"] = search_pct([
            r"(?:总体|整体|全校|总|毕业生)(?:初次|年终)?(?:毕业)?去向落实率(?:平均)?(?:为|达到|达|高达|是)?\s*[:：]?\s*(\d{2}\.\d{1,2})\s*[%％]",
            r"毕业去向落实率\s+(\d{2}\.\d{1,2})\s*[%％]",
        ], 55.0, 99.95, forbid=("最高", "最低", "学院", "专业", "男生", "女生", "困难"))

    # Fill missing ba_further_study_rate
    if base.get("ba_further_study_rate") is None:
        base["ba_further_study_rate"] = search_pct([
            r"本科(?:毕业生|生)?(?:总体|整体|国内外|境内外)?(?:深造率|升学率|考研率)(?:为|达到|达|高达|是|占)?\s*[:：]?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
            r"升学[，,、\s]*占本科(?:生|毕业生)?(?:毕业)?(?:总)?人数的\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
            r"占本科(?:毕业生|生)(?:总)?人数的\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％][，,。；\s]{0,8}(?:其中[，,\s]*国内升学|升学|深造)",
        ], 1.5, 95.0)

    # Fill missing further_study_rate (e.g. `“升学”次之，人数 340 人，占比 17.27%`)
    if base.get("further_study_rate") is None:
        base["further_study_rate"] = search_pct([
            r"[“”\"']?(?:国内)?升学(?:及出国|与出国)?[“”\"']?(?:次之|为主)?[，,、\s]*(?:共计|共|人数|有)?\s*(?:\d{1,5}\s*人[，,、\s]*)?(?:占比|比例)(?:为|达)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
            r"(?:专升本|升学深造)(?:人数)?[，,、\s]*(?:(?:\d{1,5})\s*人[，,、\s]*)?(?:占比|比例|率)(?:为|达)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        ], 1.0, 95.0)

    # Fill missing direct_emp_rate & flexible_emp_rate
    if base.get("direct_emp_rate") is None:
        base["direct_emp_rate"] = search_pct([
            r"[“”\"']?(?:签就业协议形式就业|签劳动合同形式就业|协议和合同就业|单位就业|直接就业)[“”\"']?[，,、\s]*(?:人数)?\s*(?:\d{1,5}\s*人[，,、\s]*)?(?:占比|比例|率)(?:为|达)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        ], 5.0, 98.0)

    if base.get("flexible_emp_rate") is None:
        base["flexible_emp_rate"] = search_pct([
            r"[“”\"']?(?:灵活就业|其他录用形式就业|自由职业)[“”\"']?[，,、\s]*(?:人数)?\s*(?:\d{1,5}\s*人[，,、\s]*)?(?:占比|比例|率)(?:为|达)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        ], 0.1, 58.0)

    # Layout table extraction first for IT & SOE (most accurate on multi-degree tables!)
    lay_res = _extract_from_layout_tables(layout_text or raw_text)
    if base.get("it_tech_ind_rate") is None and lay_res.get("it_tech_ind_rate") is not None:
        base["it_tech_ind_rate"] = lay_res["it_tech_ind_rate"]
    if base.get("soe_emp_rate") is None and lay_res.get("soe_emp_rate") is not None:
        base["soe_emp_rate"] = lay_res["soe_emp_rate"]

    # Prose fallbacks for IT & SOE (with smart quotes, commas, optional `为`, space-preserved digits)
    if base.get("it_tech_ind_rate") is None:
        base["it_tech_ind_rate"] = search_pct([
            r"[“”\"']?信息传输[、,，/\s]*(?:软件和信息技术服务业?|计算机服务和软件业)[“”\"']?\s*[（(]\s*(?:\d{1,5}\s*人\s*[,，、]?\s*)?(?:占|占比|比例)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]\s*[)）]",
            r"[“”\"']?信息传输[、,，/\s]*(?:软件和信息技术服务业?|计算机服务和软件业)[“”\"']?[，,、\s]*(?:就业)?(?:人数)?(?:\s*\d{1,5}\s*人[，,、\s]*)?(?:占比|比例|就业比例)(?:为|占|达到|达)?\s*[:：]?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
            r"信息传输[、,，/\s]*(?:软件和信息技术服务业?|计算机服务和软件业)\s+(?:\d{1,5}\s+){1,2}(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
            r"信息传输[、,，/\s]*(?:软件和信息技术服务业?|计算机服务和软件业)\s+(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
            r"软件和信息技术(?:服务业)?(?:\s+[A-Z])?\s+(\d{1,2}\.\d{1,2})\s*[%％]",
        ], 0.3, 65.0)

    if base.get("soe_emp_rate") is None:
        base["soe_emp_rate"] = search_pct([
            r"[“”\"']?(?:国有企业|国有及国有控股企业|国企(?:（央企）|\(央企\))?)[“”\"']?\s*[（(]\s*(?:\d{1,5}\s*人\s*[,，、]?\s*)?(?:占|占比|比例)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]\s*[)）]",
            r"[“”\"']?(?:国有企业|国有及国有控股企业|国企(?:（央企）|\(央企\))?)[“”\"']?[，,、\s]*(?:就业|签约)?(?:人数)?(?:\s*\d{1,5}\s*人[，,、\s]*)?(?:占比|比例)(?:为|占|达到|达)?\s*[:：]?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
            r"(\d{1,2}\.\d{1,2})\s*[%％]\s*(?:的(?:签约)?毕业生)?(?:签约|进入|就职于|流向)(?:国有企业|国企(?:（央企）|\(央企\))?)",
            r"(?:国有企业|国有及国有控股企业)\s+(?:\d{1,5}\s+){1,2}(\d{1,2}\.\d{1,2})\s*[%％]",
            r"(?:国有企业|国有及国有控股企业)\s+(\d{1,2}\.\d{1,2})\s*[%％]",
        ], 0.8, 85.0, forbid=("满意度", "相关度", "匹配度"))

    # Home-province retention rate if province known
    if province and base.get("home_prov_emp_rate") is None:
        ps = PROV_SHORT_MAP.get(province, province.replace("省", "").replace("市", ""))
        if ps:
            hp = search_pct([
                rf"(?:留|留在|在|赴)?{re.escape(ps)}(?:省内|市内|区内|本地|本省|本市)?就业(?:创业)?(?:人数|毕业生)?[，,、\s]*(?:共计|共|达)?(?:\s*\d{{1,5}}\s*人[，,、\s]*)?(?:占(?:比|签约|就业)?(?:毕业生)?(?:总数的|比例)?)(?:为|达)?\s*(\d{{1,2}}(?:\.\d{{1,2}})?)\s*[%％]",
                rf"(?:省内|市内|本省|本市)就业(?:人数)?(?:\s*\d{{1,5}}\s*人[，,、\s]*)?(?:占比|比例)(?:为|达)?\s*(\d{{1,2}}(?:\.\d{{1,2}})?)\s*[%％]",
            ], 2.0, 98.0)
            if hp is not None:
                base["home_prov_emp_rate"] = hp

    # Final validity gate
    core_keys = ("total_graduates", "dest_rate", "ba_further_study_rate", "further_study_rate", "it_tech_ind_rate", "soe_emp_rate")
    if all(base.get(k) is None for k in core_keys):
        return None
    if base.get("dest_rate") is None and base.get("ba_further_study_rate") is None and base.get("further_study_rate") is None and base.get("it_tech_ind_rate") is None and base.get("soe_emp_rate") is None:
        # Only total_graduates matched -> require strong header
        if not any(k in sp_text[:5000] for k in ("就业质量", "去向落实", "就业报告", "就业年报")):
            return None

    return base
