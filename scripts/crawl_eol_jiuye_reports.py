#!/usr/bin/env python3
"""
crawl_eol_jiuye_reports.py
==========================
Harvests ALL pages (`index.shtml` .. `index_9.shtml`) of China Education Online's
official university employment quality report column (`https://news.eol.cn/dongtai/jiuye/`),
which aggregates verbatim 2018-2026 official university releases (including those published
primarily via university WeChat Official Accounts / 官微).

Strict academic integrity rules:
  - Rejects single-department / single-college / multi-school roundup articles.
  - Matches exact university against `data/cn_master_university_registry.json`.
  - If an EOL article links to an official PDF attachment, downloads & parses the PDF first.
  - Never overwrites an existing richer `.edu.cn` primary PDF record.
  - Records exact `source_url`, `sha256`, and `extraction_method`.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import re
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any

import pandas as pd
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import crawl_cn_universities_national_v2 as v2  # noqa: E402
from normalize_and_clean_panel import norm_prov, metric_richness  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
ARCHIVE_DIR = ROOT / "data" / "cn_uni_archive"
ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

DEPT_REJECT_KW = (
    "学院(", "学院（", "各学院", "系202", "学部", "研究所", "研究院",
    "分院", "校区", "汇总", "盘点", "对比", "哪家强", "榜单", "排名",
    "青年失业率", "本科教学质量", "高等职业教育质量", "研究生教育质量",
)

ALIASES = {
    "北师港浸大": "北京师范大学-香港浸会大学联合国际学院",
    "北京师范大学-香港浸会大学联合国际学院": "北京师范大学-香港浸会大学联合国际学院",
    "香港中文大学(深圳)": "香港中文大学（深圳）",
    "香港中文大学（深圳）": "香港中文大学（深圳）",
    "港中大(深圳)": "香港中文大学（深圳）",
    "港中大（深圳）": "香港中文大学（深圳）",
    "昆山杜克大学": "昆山杜克大学",
    "上海纽约大学": "上海纽约大学",
    "上海科技大学": "上海科技大学",
    "宁波诺丁汉大学": "宁波诺丁汉大学",
    "西交利物浦大学": "西交利物浦大学",
    "南方科技大学": "南方科技大学",
    "广东以色列理工学院": "广东以色列理工学院",
    "温州肯恩大学": "温州肯恩大学",
    "深圳北理莫斯科大学": "深圳北理莫斯科大学",
    "华东师大": "华东师范大学",
    "北师大": "北京师范大学",
    "北航": "北京航空航天大学",
    "北理工": "北京理工大学",
    "上交大": "上海交通大学",
    "中科大": "中国科学技术大学",
    "华科大": "华中科技大学",
    "哈工大": "哈尔滨工业大学",
    "西交大": "西安交通大学",
    "西工大": "西北工业大学",
    "电子科大": "电子科技大学",
    "西电": "西安电子科技大学",
    "杭电": "杭州电子科技大学",
    "北邮": "北京邮电大学",
    "上财": "上海财经大学",
    "央财": "中央财经大学",
    "贸大": "对外经济贸易大学",
    "中传": "中国传媒大学",
    "北外": "北京外国语大学",
    "武大": "武汉大学",
    "中大": "中山大学",
    "厦大": "厦门大学",
    "南大": "南京大学",
    "浙大": "浙江大学",
    "川大": "四川大学",
    "重大": "重庆大学",
    "吉大": "吉林大学",
    "山大": "山东大学",
    "兰大": "兰州大学",
}


def build_uni_matcher(reg: list[dict[str, Any]]) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, dict[str, Any]]]:
    by_name: dict[str, dict[str, Any]] = {}
    for r in reg:
        by_name[r["uni_name_cn"]] = r
    # Ensure Sino-foreign & key unis exist even if slightly named differently
    extra_meta = {
        "北京师范大学-香港浸会大学联合国际学院": {"uni_name_cn": "北京师范大学-香港浸会大学联合国际学院", "uni_tier": "SinoForeign_Joint_Univ", "province": "广东"},
        "香港中文大学（深圳）": {"uni_name_cn": "香港中文大学（深圳）", "uni_tier": "SinoForeign_Joint_Univ", "province": "广东"},
        "昆山杜克大学": {"uni_name_cn": "昆山杜克大学", "uni_tier": "SinoForeign_Joint_Univ", "province": "江苏"},
        "上海纽约大学": {"uni_name_cn": "上海纽约大学", "uni_tier": "SinoForeign_Joint_Univ", "province": "上海"},
        "上海科技大学": {"uni_name_cn": "上海科技大学", "uni_tier": "DoubleFirstClass", "province": "上海"},
        "南方科技大学": {"uni_name_cn": "南方科技大学", "uni_tier": "DoubleFirstClass", "province": "广东"},
    }
    for k, v in extra_meta.items():
        if k not in by_name:
            by_name[k] = v
    # Longest name first so "南京大学" doesn't falsely match before "南京大学金陵学院"
    pairs = sorted(by_name.items(), key=lambda x: len(x[0]), reverse=True)
    return pairs, by_name


def match_uni_in_title(title: str, pairs: list[tuple[str, dict[str, Any]]], by_name: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    if any(b in title for b in DEPT_REJECT_KW):
        return None
    for alias, canon in ALIASES.items():
        if alias in title and canon in by_name:
            # Make sure it's not part of a longer university name in pairs
            for full_name, meta in pairs:
                if full_name in title and len(full_name) > len(canon):
                    return meta
            return by_name[canon]
    for full_name, meta in pairs:
        if full_name in title:
            return meta
    return None


def fetch_article(item: tuple[str, str, dict[str, Any]]) -> dict[str, Any] | None:
    url, title, meta = item
    uni = meta["uni_name_cn"]
    tier = meta.get("uni_tier", "Regional_Applied_Public")
    prov = norm_prov(meta.get("province", ""))
    ty = v2.extract_year_from_title(title)
    if ty is not None and (ty < 2018 or ty > 2026):
        return None

    raw, ctype, st = v2.safe_fetch(url, timeout=10, read_budget=20.0)
    if st != "OK" or not raw:
        return None

    # Direct PDF?
    if b"%PDF-" in raw[:64] or "pdf" in ctype:
        sha = hashlib.sha256(raw).hexdigest()
        fp = ARCHIVE_DIR / f"{uni}_{ty or 'unk'}_{sha[:8]}.pdf"
        fp.write_bytes(raw)
        txt, is_enc = v2.extract_pdf_text(fp)
        if is_enc or len(re.findall(r"[\u4e00-\u9fff]", txt)) < 250:
            return None
        parsed = v2.parse_metrics_v2(txt, uni, ty)
        if not parsed:
            return None
        ev = parsed.pop("evidence", {})
        return {
            "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            **parsed, "source_url": url, "sha256": sha,
            "local_archive": fp.name, "extraction_method": "pdftotext_eol_pdf",
            "evidence_note": ev,
        }

    html = v2.decode_html(raw)
    soup = BeautifulSoup(html, "lxml")

    # Check if article embeds a PDF link
    for a in soup.find_all("a", href=True):
        href = a.get("href", "").strip()
        if ".pdf" in href.lower():
            pdf_u = urllib.parse.urljoin(url, href)
            pr, pct, pst = v2.safe_fetch(pdf_u, referer=url, timeout=12, read_budget=30.0)
            if pst == "OK" and pr and b"%PDF-" in pr[:64]:
                sha = hashlib.sha256(pr).hexdigest()
                fp = ARCHIVE_DIR / f"{uni}_{ty or 'unk'}_{sha[:8]}.pdf"
                fp.write_bytes(pr)
                txt, is_enc = v2.extract_pdf_text(fp)
                if not is_enc and len(re.findall(r"[\u4e00-\u9fff]", txt)) >= 250:
                    parsed = v2.parse_metrics_v2(txt, uni, ty)
                    if parsed:
                        ev = parsed.pop("evidence", {})
                        return {
                            "uni_name_cn": uni, "uni_tier": tier, "province": prov,
                            **parsed, "source_url": pdf_u, "sha256": sha,
                            "local_archive": fp.name, "extraction_method": "pdftotext_eol_pdf",
                        }

    # Extract main article body text cleanly (strip nav/sidebar/footer!)
    for tag in soup(["script", "style", "nav", "header", "footer"]):
        tag.decompose()
    body_node = (
        soup.find("div", class_=re.compile(r"CRS_Content|TRS_Editor|article|content|news_content|main_text", re.I))
        or soup.find("article")
        or soup.body
        or soup
    )
    txt = title + "\n" + body_node.get_text(" ", strip=True)
    if len(re.findall(r"[\u4e00-\u9fff]", txt)) < 180:
        return None
    if any(b in txt[:400] for b in ("本科教学质量报告", "艺术教育发展年度报告")):
        return None
    # Verify the article body is actually about this university's employment report
    if uni[:3] not in txt and not any(al in txt for al, cn in ALIASES.items() if cn == uni):
        return None

    parsed = v2.parse_metrics_v2(txt, uni, ty)
    if not parsed:
        return None
    # Require at least 1 core rate/count metric
    if all(parsed.get(k) is None for k in ("total_graduates", "dest_rate", "ba_further_study_rate", "it_tech_ind_rate", "soe_emp_rate")):
        return None
    sha = hashlib.sha256(raw).hexdigest()
    fp = ARCHIVE_DIR / f"{uni}_{parsed['cohort_year']}_{sha[:8]}_eol.html"
    fp.write_bytes(raw)
    parsed.pop("evidence", None)
    return {
        "uni_name_cn": uni, "uni_tier": tier, "province": prov,
        **parsed, "source_url": url, "sha256": sha,
        "local_archive": fp.name, "extraction_method": "eol_official_release",
    }


def main() -> int:
    t0 = time.time()
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    pairs, by_name = build_uni_matcher(reg)

    # Crawl all 10 index pages of news.eol.cn/dongtai/jiuye/
    index_urls = ["https://news.eol.cn/dongtai/jiuye/index.shtml"] + [
        f"https://news.eol.cn/dongtai/jiuye/index_{i}.shtml" for i in range(1, 10)
    ]
    candidates: dict[str, tuple[str, str, dict[str, Any]]] = {}
    for iu in index_urls:
        raw, _, st = v2.safe_fetch(iu, timeout=10, read_budget=15.0)
        if st != "OK" or not raw:
            continue
        html = v2.decode_html(raw)
        soup = BeautifulSoup(html, "lxml")
        for a in soup.find_all("a", href=True):
            t = re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
            if len(t) < 8 or not any(k in t for k in ("就业质量", "就业报告", "就业数据", "就业年报", "去向")):
                continue
            meta = match_uni_in_title(t, pairs, by_name)
            if not meta:
                continue
            full_u = urllib.parse.urljoin(iu, a["href"].strip())
            if full_u not in candidates and full_u.startswith("http"):
                candidates[full_u] = (full_u, t, meta)

    print(f"[EOL Harvest] Found {len(candidates)} matched university-wide articles across 10 EOL pages.", flush=True)

    extracted: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        futs = {ex.submit(fetch_article, it): it for it in candidates.values()}
        for fut in concurrent.futures.as_completed(futs):
            r = fut.result()
            if r:
                extracted.append(r)
                print(f"  OK {r['uni_name_cn']} {r['cohort_year']} | tg={r['total_graduates']} dest={r['dest_rate']} fs_ba={r['ba_further_study_rate']} it={r['it_tech_ind_rate']} ({r['extraction_method']})", flush=True)

    existing: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in existing}
    have_unis = {r["uni_name_cn"] for r in existing}
    added = 0
    upgraded = 0
    new_unis: set[str] = set()

    for rec in extracted:
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
        if k not in by_key:
            by_key[k] = rec
            added += 1
            if rec["uni_name_cn"] not in have_unis:
                new_unis.add(rec["uni_name_cn"])
                have_unis.add(rec["uni_name_cn"])
        else:
            # Only fill missing fields if existing is NOT a richer primary PDF, or fill None fields verbatim
            old = by_key[k]
            if old.get("extraction_method", "").startswith("pdftotext") and rec["extraction_method"] == "eol_official_release":
                continue
            if metric_richness(rec) > metric_richness(old):
                by_key[k] = rec
                upgraded += 1

    final_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(final_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(final_rows)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    print(f"\n[EOL Harvest DONE in {time.time()-t0:.1f}s]")
    print(f"  Extracted={len(extracted)} | Added={added} new reports ({len(new_unis)} brand-new unis) | Upgraded={upgraded}")
    print(f"  Grand Total: {df['uni_name_cn'].nunique()} unis | {len(df)} reports | {df['province'].nunique()} provinces")
    print(f"  New unis: {sorted(new_unis)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
