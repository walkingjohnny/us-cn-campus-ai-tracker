#!/usr/bin/env python3
"""
campaign_ac1_archive_and_probe.py
=================================
Campaign AC1:
  1. Harvests confirmed high-value official `.edu.cn`-linked WeChat report URLs
     (ShanghaiTech 2025, Tongji 2025, BUPT 2025 + BUPT xxgk sibling years, Henan MUAS 2023, GTIIT).
  2. Scans ALL existing local archived HTML files under `data/` for outbound `mp.weixin.qq.com/s/...`
     links matching missing `(uni, year)` cells and fetches them cleanly (assembling infographic
     images into lossless PDFs for MinerU VLM whenever `dest_rate` is inside charts).
"""

from __future__ import annotations

import json
import pathlib
import sys
import urllib.parse

import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import campaign_ac2_edu_outbound_wechat_harvester as ac2

OUT_DIR = (ROOT / "data" / "campaign_ac" / "ac1").resolve()
WX_HTML_DIR = OUT_DIR / "wechat_html"
WX_PDF_DIR = OUT_DIR / "wechat_pdfs"
OUT_JSONL = OUT_DIR / "ac1_wechat_fetched.jsonl"

# Point ac2's output directories to AC1's resolved absolute paths!
ac2.WX_HTML_DIR = WX_HTML_DIR
ac2.WX_PDF_DIR = WX_PDF_DIR


def load_panel_and_reg():
    panel = json.loads((ROOT / "config" / "cn_uni_employment_panel.json").read_text(encoding="utf-8"))
    reg = json.loads((ROOT / "data" / "cn_master_university_registry.json").read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    t1_dest: set[tuple[str, int]] = set()
    uni_t1: dict[str, set[int]] = {}
    for rec in panel:
        name = rec.get("uni_name_cn", "")
        yr = int(rec.get("cohort_year") or 0)
        if ac2.is_t1(rec.get("extraction_method", "")):
            uni_t1.setdefault(name, set()).add(yr)
            if rec.get("dest_rate") is not None:
                t1_dest.add((name, yr))
    return reg_map, uni_t1, t1_dest


def discover_bupt_and_gtiit_wechat() -> list[tuple[str, str, str, str]]:
    """Probe BUPT xxgk (2025 + siblings) and GTIIT admissions page for official WeChat links."""
    found: list[tuple[str, str, str, str]] = []
    sess = requests.Session()
    headers = {"User-Agent": ac2.UA, "Accept-Language": "zh-CN,zh;q=0.9"}

    bupt_pages = [
        "https://xxgk.bupt.edu.cn/info/1101/4421.htm",
        "https://xxgk.bupt.edu.cn/info/1043/4422.htm",
        "https://xxgk.bupt.edu.cn/xxgkml/xssw/bysjyzlndbg.htm",
    ]
    seen_bp: set[str] = set()
    q = list(bupt_pages)
    while q and len(seen_bp) < 15:
        u = q.pop(0)
        if u in seen_bp:
            continue
        seen_bp.add(u)
        try:
            r = sess.get(u, headers=headers, timeout=(8, 15), verify=False)
            if r.status_code != 200:
                continue
            r.encoding = r.apparent_encoding or "utf-8"
            html = r.text
            soup = BeautifulSoup(html, "html.parser")
            ptitle = soup.title.get_text(" ", strip=True) if soup.title else ""
            for wx in dict.fromkeys(ac2.WX_URL_RE.findall(html)):
                found.append(("北京邮电大学", wx, u, ptitle or "北京邮电大学毕业生就业数据"))
            for a in soup.find_all("a", href=True):
                txt = a.get_text(" ", strip=True)
                href = urllib.parse.urljoin(u, a["href"].strip())
                if "mp.weixin.qq.com/s" in href:
                    found.append(("北京邮电大学", href, u, f"{txt} {ptitle}"))
                elif "xxgk.bupt.edu.cn/info/" in href and any(k in txt for k in ("就业", "毕业", "质量")):
                    if href not in seen_bp:
                        q.append(href)
        except Exception:
            continue

    gtiit_url = "https://sites.gtiit.edu.cn/admissions/shangguangyi/"
    try:
        r = sess.get(gtiit_url, headers=headers, timeout=(8, 15), verify=False)
        if r.status_code == 200:
            soup = BeautifulSoup(r.text, "html.parser")
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                txt = a.get_text(" ", strip=True)
                if "mp.weixin.qq.com/s" in href and any(k in txt for k in ("就业", "毕业", "去向", "升学", "深造", "质量")):
                    found.append(("广东以色列理工学院", href, gtiit_url, txt))
    except Exception:
        pass

    return found


def scan_local_archived_htmls(reg_map: dict) -> list[tuple[str, str, str, str]]:
    """Scan all archived HTMLs under data/ (excluding campaign_ac) + ncss_discovered_wechat_queue.json."""
    found: list[tuple[str, str, str, str]] = []
    nq = ROOT / "data" / "ncss_discovered_wechat_queue.json"
    if nq.exists():
        try:
            items = json.loads(nq.read_text(encoding="utf-8"))
            if isinstance(items, dict):
                items = items.get("items") or items.get("queue") or list(items.values())
            for it in items:
                if not isinstance(it, dict):
                    continue
                uni = it.get("uni_name_cn") or it.get("university") or ""
                raw_u = it.get("url") or it.get("source_url") or ""
                for wx in ac2.WX_URL_RE.findall(raw_u):
                    found.append((uni, wx, it.get("source_page", "ncss_queue"), it.get("title", "")))
        except Exception as e:
            print(f"  [WARN] ncss queue read error: {e}", flush=True)

    uni_names = sorted(reg_map.keys(), key=len, reverse=True)
    for fp in (ROOT / "data").rglob("*.html"):
        if "campaign_ac" in fp.parts:
            continue
        fname = fp.name
        # Skip previously archived WeChat HTMLs (they contain unrelated recommended-article /s?__biz=... links & JS templates!)
        if "_wechat" in fname.lower() or "_wx." in fname.lower():
            continue
        try:
            txt = fp.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        if "mp.weixin.qq.com/s" not in txt:
            continue
        uni = ""
        for cand in uni_names:
            if fname.startswith(cand + "_") or cand in fname:
                uni = cand
                break
        if not uni:
            continue
        soup = BeautifulSoup(txt, "html.parser")
        for a in soup.find_all("a", href=True):
            href = a["href"].strip().replace("&amp;", "&")
            if "mp.weixin.qq.com/s" not in href:
                continue
            if any(bad in href for bad in ("${", "\\x26", "{{", "}}", "undefined")):
                continue
            atext = a.get_text(" ", strip=True)
            if any(b in atext for b in ac2.BAD_KW):
                continue
            if any(k in atext for k in ac2.REPORT_KW) or any(k in fname for k in ("就业", "质量", "20")):
                for wx in ac2.WX_URL_RE.findall(href):
                    found.append((uni, wx, str(fp.relative_to(ROOT)), atext))
        for wx in dict.fromkeys(ac2.WX_URL_RE.findall(txt)):
            if "/s/" in wx and not any(bad in wx for bad in ("${", "\\x26", "&amp;", "{{")):
                found.append((uni, wx, str(fp.relative_to(ROOT)), fname))

    return found


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    WX_HTML_DIR.mkdir(parents=True, exist_ok=True)
    WX_PDF_DIR.mkdir(parents=True, exist_ok=True)

    reg_map, uni_t1, t1_dest = load_panel_and_reg()

    seeds: list[tuple[str, str, str, str]] = [
        (
            "上海科技大学",
            "https://mp.weixin.qq.com/s/Dov0tuPyMhY1bS6H-1Jv9A",
            "https://admission.shanghaitech.edu.cn/2026/0401/c917a1120428/page.htm",
            "科启新程 | 上科大2025届毕业生去哪儿了？",
        ),
        (
            "同济大学",
            "https://mp.weixin.qq.com/s/ybafbeFJLBo487kt_G0SKQ",
            "https://xxgk.tongji.edu.cn/index.php?classid=11615",
            "从同济出发，2025届毕业生奔向何方？",
        ),
        (
            "北京邮电大学",
            "https://mp.weixin.qq.com/s/QzlN7rVHXpgzOQ0QFNwa4Q",
            "https://xxgk.bupt.edu.cn/info/1101/4421.htm",
            "北京邮电大学2025届毕业生就业数据",
        ),
        (
            "河南牧业经济学院",
            "https://mp.weixin.qq.com/s/QljblVDjf-CQmiSLXsbhBA",
            "data/ncss_discovered_wechat_queue.json",
            "河南牧业经济学院2023届就业质量报告",
        ),
        (
            "河南牧业经济学院",
            "https://mp.weixin.qq.com/s/tgHnuev964WycmFRl1Y1TA",
            "data/ncss_discovered_wechat_queue.json",
            "河南牧业经济学院2023届就业质量报告",
        ),
    ]

    bupt_gtiit = discover_bupt_and_gtiit_wechat()
    print(f"[AC1] BUPT/GTIIT discovered links: {len(bupt_gtiit)}", flush=True)
    seeds.extend(bupt_gtiit)

    local_wx = scan_local_archived_htmls(reg_map)
    print(f"[AC1] Local archived HTML WeChat links: {len(local_wx)}", flush=True)
    seeds.extend(local_wx)

    dedup: list[tuple[str, str, str, str]] = []
    seen_pair: set[tuple[str, str]] = set()
    for uni, wx, ref, hint in seeds:
        if uni not in reg_map:
            continue
        clean_wx = wx.split("#")[0].rstrip(".,;\"')]>")
        if "/s/" in clean_wx and "?" in clean_wx:
            clean_wx = clean_wx.split("?")[0]
        if (uni, clean_wx) in seen_pair:
            continue
        seen_pair.add((uni, clean_wx))
        dedup.append((uni, clean_wx, ref, hint))

    print(f"[AC1] Deduplicated candidate (uni, wechat_url) pairs: {len(dedup)}", flush=True)

    hits = 0
    with_dest = 0
    with_pdf = 0
    rows_out = []
    for uni, wx, ref, hint in dedup:
        rinfo = reg_map[uni]
        grp = "UG" if rinfo.get("level") == "本科" else "VOC"
        tier = rinfo.get("uni_tier", "Regular_Undergrad" if grp == "UG" else "Vocational")
        prov = rinfo.get("province", "")
        missing_yrs = {y for y in range(2018, 2027) if (uni, y) not in t1_dest}
        rec = ac2._fetch_wechat_article(
            wx, uni, grp, tier, prov, ref, hint, missing_yrs, t1_dest
        )
        if rec:
            hits += 1
            m = rec.get("metrics") or {}
            if m.get("dest_rate") is not None:
                with_dest += 1
            if rec.get("img_pages", 0) > 0:
                with_pdf += 1
            rows_out.append(rec)
            print(
                f"  [AC1-HIT] {rec['uni_name_cn']} ({rec['uni_tier']}) {rec['cohort_year']} | {rec['status']} | "
                f"dest={m.get('dest_rate')} fs={m.get('further_study_rate')} grads={m.get('total_graduates')} | "
                f"imgs={rec.get('img_pages', 0)} | {rec['wechat_title'][:45]}",
                flush=True,
            )

    with OUT_JSONL.open("w", encoding="utf-8") as fh:
        for r in rows_out:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(
        f"[AC1 DONE] total_hits={hits} | with_dest_rate={with_dest} | with_infographic_pdf={with_pdf} | "
        f"wx_blocked_streak={ac2._WX_BLOCKED_STREAK}",
        flush=True,
    )


if __name__ == "__main__":
    main()
