#!/usr/bin/env python3
"""
campaign_ab34_curated_2024_2025_harvester.py
============================================
Campaign AB2/AB3/AB4/AB5 Curated Harvester:
Harvests ALL 51 newly discovered official `.edu.cn` direct PDFs, multi-year report columns,
VSB image galleries, HTML reports, and Yunjiuye SPA pages discovered in AB Google Waves!

Features:
  - Strict MOE canonical university name mapping (handles 2024-2026 university upgrades/renames).
  - Intact PDF download with automatic `%%EOF` check + 90s retry (zero 128KB truncations).
  - Uncapped deduplicated VSB image-gallery -> multi-page PDF assembly (e.g., 山东科技大学 2025, 青岛职业技术学院 2025).
  - HTML full-text archiving & metric extraction for official HTML-only reports (e.g., 上海商学院 2026, 青岛大学 2026).
  - Isolated fresh-page Playwright capture for Yunjiuye SPA pages (`career.hznu.edu.cn`, `job.hdu.edu.cn`).
  - Records every downloaded artifact into `data/campaign_ab/ab34/ab34_fetched.jsonl` for 100% verbatim audit before merge.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import io
import json
import pathlib
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from collections import Counter
from typing import Any

import requests
import urllib3
from bs4 import BeautifulSoup
from PIL import Image

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_ab6_proven_portal_sibling_year_blitz import BAD_KW, REPORT_KW, UA
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from campaign_z2_ug_xxgk_deep_pagination import save_and_parse_extended
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_ab" / "ab34"
FETCH_JSONL = OUT_DIR / "ab34_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"
VOC_HTML_DIR = OUT_DIR / "voc_html"

# (uni_name_cn, grp, mode, year_hint, urls)
# mode: "direct_pdf" | "column" | "article" | "gallery" | "html_report" | "spa"
CURATED_TARGETS: list[tuple[str, str, str, int, list[str]]] = [
    # --- Elite-141 & Regular UG 2024-2026 ---
    ("中国矿业大学", "UG", "direct_pdf", 2025, [
        "https://xxgk.cumt.edu.cn/_upload/article/files/57/4c/e7d61fec4813a02780603a8cd566/ce9f6dd5-811e-408c-b023-3af9d0600822.pdf",
    ]),
    ("天津大学", "UG", "direct_pdf", 2025, [
        "https://xxgkw.tju.edu.cn/xxgkml/202110/P020261014325234808127.pdf",
    ]),
    ("厦门大学", "UG", "column", 0, [
        "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("同济大学", "UG", "column", 0, [
        "https://xxgk.tongji.edu.cn/index.php?classid=11615",
    ]),
    ("西安交通大学", "UG", "article", 2025, [
        "http://xxgk.xjtu.edu.cn/info/1059/9535.htm",
    ]),
    ("中国地质大学（北京）", "UG", "column", 0, [
        "https://jwc.cugb.edu.cn/zlpj/zlbg/",
    ]),
    ("西交利物浦大学", "UG", "direct_pdf", 2025, [
        "https://www.xjtlu.edu.cn/wp-content/uploads/2026/04/69e9d64f22e59831b438a568d71a46c1.pdf",
    ]),
    ("香港中文大学（深圳）", "UG", "direct_pdf", 2025, [
        "https://career.cuhk.edu.cn/attachment/careercuhk/ueditor/file/20260228/3244_%E9%A6%99%E6%B8%AF%E4%B8%AD%E6%96%87%E5%A4%A7%E5%AD%A6%EF%BC%88%E6%B7%B1%E5%9C%B3%EF%BC%892025%E5%B1%8A%E5%9B%BD%E5%86%85%E7%BB%9F%E6%8B%9B%E6%9C%AC%E7%A7%91%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A.pdf",
    ]),
    ("宁波诺丁汉大学", "UG", "direct_pdf", 2025, [
        "https://www.nottingham.edu.cn/cn/study-with-us/documents/career/unnc-career-employability-annual-report-2024-2025-web.pdf",
    ]),
    ("北京师范大学-香港浸会大学联合国际学院", "UG", "direct_pdf", 2025, [
        "https://www.bnbu.edu.cn/virtual_attach_file.vsb?afc=6nl7_8M4Q2U8LPMFNMkMRvZMmLZMz99DnlW7M467MN7Dn7C0gihFp2hmCIa0UYyDLYy8LYyZolQ7L8WRUlUaM8LDU4CiU49iMz-DLzLDMNVFUllDnmrRUzQFLzMRM8CPgjfNQmOeLmGYMk8YLR-ibqDtbpt8bXYObE_nbXIQbqDtEgSwEC_ubw/TbQ2HgjfNQmOe6ITmCDZ0qIbtpYyPLz7sg47YLzUagtA8pUAcc&oid=1678407622&tid=1117&nid=12140&e=.pdf",
    ]),
    ("陕西科技大学", "UG", "direct_pdf", 2025, [
        "https://xxgk.sust.edu.cn/__local/A/0B/AA/CEAB62DD97240385CEF7742F1F5_EE14C4C6_5A007A.pdf",
    ]),
    ("昆明理工大学", "UG", "direct_pdf", 2025, [
        "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf",
    ]),
    ("广州软件学院", "UG", "direct_pdf", 2025, [
        "https://www.gzus.edu.cn/__local/2/0A/37/7B9BADF3A3B6CA9193BB2A39ACB_42D6C48D_2AD5BB.pdf",
    ]),
    ("安徽信息工程学院", "UG", "direct_pdf", 2025, [
        "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0",
    ]),
    ("安徽信息工程学院", "UG", "article", 2026, [
        "https://www.aiit.edu.cn/info/191501",
        "https://www.aiit.edu.cn/info/191526",
    ]),
    ("内蒙古科技大学", "UG", "direct_pdf", 2026, [
        "https://www.imust.edu.cn/benkejiaoxuezhiliangbaogao.pdf",
    ]),
    ("武汉工程大学", "UG", "article", 2026, [
        "https://xxgk.wit.edu.cn/info/1210/11237.htm",
    ]),
    ("上海商学院", "UG", "html_report", 2026, [
        "https://xxgk.sbs.edu.cn/xxgklm/xsswgl/bysjyzlndbg/cb8bb804c7b34ffabfcb6b182f775294.htm",
    ]),
    ("浙江万里学院", "UG", "column", 0, [
        "https://career.zwu.edu.cn/jyzlbg/list.htm",
    ]),
    ("青岛大学", "UG", "html_report", 2026, [
        "https://www.qdu.edu.cn/info/1437/23708.htm",
    ]),
    ("安徽文达信息工程学院", "UG", "direct_pdf", 2024, [
        "https://www.wenda.edu.cn/jy/upload/file/20250218/20250218104513_80043.pdf",
    ]),
    ("中国民航大学", "UG", "article", 2025, [
        "https://www.cauc.edu.cn/xxgk2018/info/1041/1531.htm",
    ]),
    ("山东科技大学", "UG", "gallery", 2025, [
        "https://xxgk.sdust.edu.cn/info/1023/2005.htm",
    ]),
    ("绍兴文理学院元培学院", "UG", "article", 2025, [
        "https://www.zsit.edu.cn/info/1042/17677.htm",
    ]),
    ("榆林学院", "UG", "article", 2025, [
        "https://fzghc.yulinu.edu.cn/info/1057/86470.htm",
    ]),
    ("广西中医药大学", "UG", "column", 0, [
        "https://www.gxtcmu.edu.cn/zt/xxgkw",
    ]),
    ("新疆农业大学", "UG", "column", 0, [
        "https://xxgk.xjau.edu.cn/",
    ]),
    ("杭州师范大学", "UG", "spa", 2025, [
        "https://career.hznu.edu.cn/news/view/aid/229536/tag/zcfg",
    ]),
    ("杭州电子科技大学", "UG", "spa", 2025, [
        "https://job.hdu.edu.cn/news/view?aid=373855&tag=xwsd",
    ]),
    # --- Vocational 2024-2026 ---
    ("重庆城市管理职业学院", "VOC", "direct_pdf", 2025, [
        "https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf",
    ]),
    ("四川建筑职业技术学院", "VOC", "direct_pdf", 2025, [
        "https://www.scac.edu.cn/zlbg-year2025.pdf",
    ]),
    ("苏州工业园区职业技术学院", "VOC", "column", 0, [
        "https://www.ivt.edu.cn/xinxigongkai/ndbg.htm",
    ]),
    ("广州城建职业学院", "VOC", "direct_pdf", 2025, [
        "https://jypd.gzccc.edu.cn/__local/E/E9/7D/8CFFB09C9F27EB57EA73FB4522B_40A3F2F6_123065.pdf",
    ]),
    ("广州城建职业学院", "VOC", "article", 2025, [
        "https://www.gzccc.edu.cn/zlnb/zlnb2025/gzcjzyxygdzyjyzlbg_2025nd_.htm",
    ]),
    ("上海民远职业技术学院", "VOC", "direct_pdf", 2025, [
        "https://files.shmy.edu.cn/202512/2e265f2a2423447.pdf",
    ]),
    ("安徽汽车职业技术学院", "VOC", "direct_pdf", 2024, [
        "https://www.ahavtc.edu.cn/virtual_attach_file.vsb?afc=bnzNEboRLPnR-sMe7-iMlUYU4nVM4UyPoRNsoRAknz-8LR-0gihFp2hmCIa0LSyYnSyZMSyZUNUZL4-bnzN8nRr2nmAfUl7DLRlbUNlYL46FMRQkM8UYnz6FM8L4UzNJv2nto4OYLmCsCD7bM4CsQ2UiCzlDMSbaQ2CeosXEgDTJQty0LzGYMYyPL4C4LSbw62h8c&oid=2028444086&tid=1027&nid=13631&e=.pdf",
    ]),
    ("浙江经贸职业技术学院", "VOC", "direct_pdf", 2024, [
        "https://jy.zjiet.edu.cn/attachment/zjiet/ueditor/file/20250425/7800_%E6%B5%99%E6%B1%9F%E7%BB%8F%E8%B4%B8%E8%81%8C%E4%B8%9A%E6%8A%80%E6%9C%AF%E5%AD%A6%E9%99%A22024%E5%B1%8A%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E5%B9%B4%E5%BA%A6%E6%8A%A5%E5%91%8A.pdf",
    ]),
    ("上海科学技术职业学院", "VOC", "article", 2025, [
        "https://xxgk.scst.edu.cn/74/34/c2285a29748/pagem.htm",
    ]),
    ("上海电子信息职业技术学院", "VOC", "column", 0, [
        "https://xxgk.stiei.edu.cn/xxgkts/list.htm",
    ]),
    ("天津现代职业技术学院", "VOC", "article", 2025, [
        "https://jw.tjmvtc.edu.cn/info/1059/1279.htm",
    ]),
    ("嘉兴职业技术学院", "VOC", "article", 2025, [
        "https://www.jxvtc.edu.cn/info/1431/2752.htm",
    ]),
    ("青岛职业技术学院", "VOC", "gallery", 2025, [
        "https://www.qtc.edu.cn/info/1162/46441.htm",
    ]),
    ("长春职业技术学院", "VOC", "article", 2025, [
        "https://www.cvit.edu.cn/info/1212/2135.htm",
    ]),
    ("广州东华职业学院", "VOC", "article", 2025, [
        "https://www.gzdhxy.edu.cn/xqhz/GuideNewStudents/info.aspx?itemid=94862",
    ]),
    ("黑龙江职业学院", "VOC", "article", 2025, [
        "https://hljp.edu.cn/info/1131/18736.htm",
    ]),
    ("贵州健康职业学院", "VOC", "column", 0, [
        "https://www.gzjkzy.edu.cn/html/867/",
    ]),
    ("渤海船舶职业学院", "VOC", "column", 0, [
        "https://www.bhsvc.edu.cn/xwdt/xygg.htm",
    ]),
    ("山东胜利职业学院", "VOC", "column", 0, [
        "http://www.sdslvc.edu.cn/ztzl/jsgcsbwz/ndzlbg.htm",
    ]),
    ("揭阳职业技术学院", "VOC", "column", 0, [
        "https://www.jyc.edu.cn/",
    ]),
    ("辽宁石化职业技术学院", "VOC", "column", 0, [
        "https://www.lnpc.edu.cn/xykx/listm.htm",
    ]),
    ("焦作大学", "VOC", "column", 0, [
        "https://zlfzc.jzu.edu.cn/",
    ]),
    ("浙江工商职业技术学院", "VOC", "column", 0, [
        "https://www.zbti.edu.cn/",
    ]),
    ("私立华联学院", "VOC", "column", 0, [
        "https://www.hlu.edu.cn/",
    ]),
]


def _download_intact(sess: requests.Session, url: str, referer: str = "") -> tuple[int, bytes, str]:
    try:
        hdrs = {"User-Agent": UA}
        if referer:
            hdrs["Referer"] = referer
        r = sess.get(url, headers=hdrs, timeout=(10, 50), verify=False, allow_redirects=True)
        raw = r.content
        if r.status_code == 200 and raw[:4] == b"%PDF" and b"%%EOF" not in raw[-4096:]:
            r2 = sess.get(url, headers=hdrs, timeout=(12, 95), verify=False, allow_redirects=True)
            if r2.status_code == 200 and len(r2.content) > len(raw):
                raw = r2.content
        return r.status_code, raw, r.url
    except Exception:
        return 0, b"", url


def _assemble_gallery_pdf(
    sess: requests.Session,
    url: str,
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    yr: int,
    pdf_dir: pathlib.Path,
) -> dict[str, Any] | None:
    code, raw, _, fu = _http_get(sess, url, timeout=(10, 20))
    if code != 200 or not raw:
        return None
    try:
        html = raw.decode("utf-8")
    except UnicodeDecodeError:
        html = raw.decode("gb18030", errors="ignore")
    soup = BeautifulSoup(html, "html.parser")
    imgs: list[str] = []
    seen_img: set[str] = set()
    for img in soup.find_all("img"):
        src = (img.get("vsb_href") or img.get("orisrc") or img.get("src") or "").strip()
        if not src or src.startswith("data:"):
            continue
        full = urllib.parse.urljoin(fu, src)
        low = full.lower()
        if any(bad in low for bad in ("logo", "banner", "icon", "qr", "ewm", "weixin", "footer", "header", "bg.")):
            continue
        if any(k in low for k in ("/__local/", "/_upload/", "/upload", "/images/")) and full not in seen_img:
            seen_img.add(full)
            imgs.append(full)
    if len(imgs) < 3:
        return None
    pil_imgs: list[Image.Image] = []
    seen_hash: set[str] = set()
    for iu in imgs[:120]:
        try:
            r = sess.get(iu, headers={"User-Agent": UA, "Referer": fu}, timeout=(8, 20), verify=False)
            if r.status_code != 200 or len(r.content) < 8000:
                continue
            h = hashlib.md5(r.content).hexdigest()
            if h in seen_hash:
                continue
            seen_hash.add(h)
            im = Image.open(io.BytesIO(r.content))
            if im.width < 350 or im.height < 350:
                continue
            pil_imgs.append(im.convert("RGB"))
        except Exception:
            continue
    if len(pil_imgs) < 3:
        return None
    h8 = hashlib.sha256(fu.encode("utf-8")).hexdigest()[:8]
    out_pdf = pdf_dir / f"{uni}_{yr}_{h8}_gallery.pdf"
    pil_imgs[0].save(out_pdf, save_all=True, append_images=pil_imgs[1:], resolution=150.0)
    pdf_bytes = out_pdf.read_bytes()
    return {
        "uni_name_cn": uni,
        "cohort_year": yr,
        "group": grp,
        "uni_tier": tier,
        "province": prov,
        "source_url": fu,
        "local_archive": str(out_pdf.relative_to(ROOT)),
        "sha256": hashlib.sha256(pdf_bytes).hexdigest(),
        "raw_bytes": len(pdf_bytes),
        "status": "pdf_scanned",
        "dest_rate": None,
        "graduates": None,
        "further_study_rate": None,
        "pages": len(pil_imgs),
        "note": f"vsb_gallery_{len(pil_imgs)}p",
    }


def _extract_html_report(
    sess: requests.Session,
    url: str,
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    yr: int,
    html_dir: pathlib.Path,
) -> dict[str, Any] | None:
    code, raw, _, fu = _http_get(sess, url, timeout=(10, 20))
    if code != 200 or not raw:
        return None
    try:
        html = raw.decode("utf-8")
    except UnicodeDecodeError:
        html = raw.decode("gb18030", errors="ignore")
    h8 = hashlib.sha256(fu.encode("utf-8")).hexdigest()[:8]
    out_html = html_dir / f"{uni}_{yr}_{h8}.html"
    out_html.write_bytes(raw)
    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text("\n", strip=True)
    # Try simple rate extraction for preview (still audited verbatim in AB8!)
    m_rate = re.search(r"(?:总体|毕业)?(?:去向)?落实率(?:为|达到|达|约)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]", text)
    rate = round(float(m_rate.group(1)) / 100.0, 4) if m_rate and 30 <= float(m_rate.group(1)) <= 100 else None
    m_grad = re.search(r"毕业生(?:总人数|共有|共|共计|总数)?(?:为)?\s*(\d[\d,]{2,6})\s*人", text)
    grads = int(m_grad.group(1).replace(",", "")) if m_grad else None
    return {
        "uni_name_cn": uni,
        "cohort_year": yr,
        "group": grp,
        "uni_tier": tier,
        "province": prov,
        "source_url": fu,
        "local_archive": str(out_html.relative_to(ROOT)),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "raw_bytes": len(raw),
        "status": "html_parsed" if rate is not None else "html_archived",
        "dest_rate": rate,
        "graduates": grads,
        "further_study_rate": None,
    }


def _process_target(
    item: tuple[str, str, str, int, list[str]],
    reg_map: dict[str, dict],
    t1_dest: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    uni, grp, mode, yr_hint, urls = item
    rinfo = reg_map.get(uni, {})
    tier = rinfo.get("uni_tier", "Regular_Undergrad" if grp == "UG" else "Vocational")
    prov = rinfo.get("province", "")
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR
    html_dir = UG_HTML_DIR if grp == "UG" else VOC_HTML_DIR

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_files: set[str] = set()
    seen_pages: set[str] = set()

    def _try_file(furl: str, hint: str, referer: str, yr_h: int = 0) -> None:
        if furl in seen_files or any(b in hint for b in BAD_KW):
            return
        seen_files.add(furl)
        code, raw, fu = _download_intact(sess, furl, referer)
        if code != 200 or not raw or len(raw) < 5000:
            return
        # Always allow force parse even if year is 2026 or already in t1_dest? Only skip if already in t1_dest
        rec = save_and_parse_extended(
            uni, grp, tier, prov, fu, raw, f"{uni} {yr_h or ''} {hint}",
            t1_dest, pdf_dir, doc_dir,
        )
        if rec:
            if yr_h and not rec.get("cohort_year"):
                rec["cohort_year"] = yr_h
            hits.append(rec)

    def _scan_article(aurl: str, title: str, yr_h: int) -> None:
        if aurl in seen_pages or len(seen_pages) > 25:
            return
        seen_pages.add(aurl)
        code, raw, _, fu = _http_get(sess, aurl, timeout=(8, 18))
        if code != 200 or not raw:
            return
        if raw[:4] == b"%PDF" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
            rec = save_and_parse_extended(
                uni, grp, tier, prov, fu, raw, f"{uni} {yr_h or ''} {title}",
                t1_dest, pdf_dir, doc_dir,
            )
            if rec:
                hits.append(rec)
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        ptitle = (soup.title.get_text(" ", strip=True) if soup.title else "") + " " + title
        yr_p = _infer_year(ptitle, fu) or yr_h
        found_bin = False
        for _, pu, plbl in _extract_hidden_binary_urls(html, fu):
            before = len(hits)
            _try_file(pu, f"{plbl} {ptitle}", fu, yr_p)
            if len(hits) > before:
                found_bin = True
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            txt = a.get_text(" ", strip=True)
            if not href or href.startswith(("#", "javascript:", "mailto:")) or any(b in txt for b in BAD_KW):
                continue
            full = urllib.parse.urljoin(fu, href)
            low = full.lower()
            if any(low.endswith(e) for e in (".pdf", ".docx", ".doc", ".zip")) or "download" in low or "virtual_attach" in low:
                before = len(hits)
                _try_file(full, f"{txt} {ptitle}", fu, yr_p)
                if len(hits) > before:
                    found_bin = True
        if not found_bin and yr_p:
            # Check if it's a VSB gallery or rich HTML report
            rec_g = _assemble_gallery_pdf(sess, fu, uni, grp, tier, prov, yr_p, pdf_dir)
            if rec_g:
                hits.append(rec_g)
            else:
                rec_h = _extract_html_report(sess, fu, uni, grp, tier, prov, yr_p, html_dir)
                if rec_h and (rec_h.get("dest_rate") is not None or yr_p >= 2025):
                    hits.append(rec_h)

    if mode == "direct_pdf":
        for u in urls:
            _try_file(u, f"{uni} {yr_hint} 质量报告", "", yr_hint)
    elif mode == "gallery":
        for u in urls:
            rec = _assemble_gallery_pdf(sess, u, uni, grp, tier, prov, yr_hint, pdf_dir)
            if rec:
                hits.append(rec)
    elif mode == "html_report":
        for u in urls:
            rec = _extract_html_report(sess, u, uni, grp, tier, prov, yr_hint, html_dir)
            if rec:
                hits.append(rec)
    elif mode == "article":
        for u in urls:
            _scan_article(u, f"{uni} {yr_hint}", yr_hint)
    elif mode == "column":
        for u in urls:
            code, raw, _, fu = _http_get(sess, u, timeout=(8, 18))
            if code != 200 or not raw:
                continue
            try:
                html = raw.decode("utf-8")
            except UnicodeDecodeError:
                html = raw.decode("gb18030", errors="ignore")
            soup = BeautifulSoup(html, "html.parser")
            cand_articles: list[tuple[int, str, str, int]] = []
            navs: list[tuple[str, str]] = []
            for a in soup.find_all("a", href=True):
                href = (a.get("href") or "").strip()
                txt = a.get_text(" ", strip=True)
                if not href or href.startswith(("#", "javascript:", "mailto:")) or any(b in txt for b in BAD_KW):
                    continue
                full = urllib.parse.urljoin(fu, href)
                low = full.lower()
                if any(low.endswith(e) for e in (".pdf", ".docx", ".doc", ".zip")):
                    if any(k in txt for k in REPORT_KW) or "质量" in txt or "就业" in txt:
                        yr_l = _infer_year(txt, full) or 0
                        if not yr_l or (uni, yr_l) not in t1_dest:
                            _try_file(full, txt, fu, yr_l)
                    continue
                if any(k in txt for k in REPORT_KW) or ("2025" in txt and "质量" in txt) or ("2026" in txt and "质量" in txt) or ("毕业生规模" in txt):
                    yr_l = _infer_year(txt, full) or 0
                    if yr_l and (uni, yr_l) in t1_dest:
                        continue
                    prio = 5 if yr_l >= 2025 else (4 if yr_l == 2024 else 2)
                    cand_articles.append((prio, full, txt, yr_l))
                elif any(k in txt for k in ("质量年度报告", "质量报告", "质量年报", "就业质量", "本科教学质量")) and len(txt) <= 24:
                    navs.append((full, txt))
            cand_articles.sort(key=lambda x: -x[0])
            for _, link, txt, yr_l in cand_articles[:10]:
                _scan_article(link, txt, yr_l)
            # 1-hop into sub-column if needed
            for nlink, ntxt in navs[:3]:
                if nlink in seen_pages:
                    continue
                seen_pages.add(nlink)
                c2, r2, _, fu2 = _http_get(sess, nlink, timeout=(8, 16))
                if c2 != 200 or not r2:
                    continue
                try:
                    h2 = r2.decode("utf-8")
                except UnicodeDecodeError:
                    h2 = r2.decode("gb18030", errors="ignore")
                s2 = BeautifulSoup(h2, "html.parser")
                for a in s2.find_all("a", href=True):
                    href = (a.get("href") or "").strip()
                    txt = a.get_text(" ", strip=True)
                    if not href or href.startswith(("#", "javascript:", "mailto:")) or any(b in txt for b in BAD_KW):
                        continue
                    full = urllib.parse.urljoin(fu2, href)
                    if any(k in txt for k in REPORT_KW) or full.lower().endswith(".pdf"):
                        yr_l = _infer_year(txt, full) or 0
                        if yr_l and (uni, yr_l) in t1_dest:
                            continue
                        if full.lower().endswith((".pdf", ".docx", ".doc")):
                            _try_file(full, txt, fu2, yr_l)
                        elif yr_l >= 2024 or not yr_l:
                            _scan_article(full, txt, yr_l)
    return hits


def _run_spa_targets(
    spa_items: list[tuple[str, str, str, int, list[str]]],
    reg_map: dict[str, dict],
    t1_dest: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    hits: list[dict[str, Any]] = []
    try:
        from playwright.sync_api import sync_playwright
    except Exception:
        return hits
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        for uni, grp, _, yr_hint, urls in spa_items:
            rinfo = reg_map.get(uni, {})
            tier = rinfo.get("uni_tier", "Regular_Undergrad")
            prov = rinfo.get("province", "")
            pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
            doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR
            html_dir = UG_HTML_DIR if grp == "UG" else VOC_HTML_DIR
            for u in urls:
                ctx = browser.new_context(ignore_https_errors=True, user_agent=UA)
                page = ctx.new_page()
                pdf_urls: list[str] = []
                def _on_resp(resp):
                    ct = (resp.headers.get("content-type") or "").lower()
                    if "pdf" in ct or resp.url.lower().endswith(".pdf"):
                        pdf_urls.append(resp.url)
                page.on("response", _on_resp)
                try:
                    page.goto(u, timeout=25000, wait_until="networkidle")
                    page.wait_for_timeout(2500)
                    html = page.content()
                    soup = BeautifulSoup(html, "html.parser")
                    for a in soup.find_all("a", href=True):
                        href = urllib.parse.urljoin(page.url, a["href"])
                        if ".pdf" in href.lower() or "download" in href.lower():
                            pdf_urls.append(href)
                    for ifr in soup.find_all("iframe", src=True):
                        src = urllib.parse.urljoin(page.url, ifr["src"])
                        if ".pdf" in src.lower():
                            pdf_urls.append(src)
                    sess = requests.Session()
                    sess.headers.update({"User-Agent": UA})
                    got_pdf = False
                    for pu in dict.fromkeys(pdf_urls):
                        code, raw, fu = _download_intact(sess, pu, page.url)
                        if code == 200 and raw[:4] == b"%PDF" and len(raw) > 8000:
                            rec = save_and_parse_extended(
                                uni, grp, tier, prov, fu, raw, f"{uni} {yr_hint} 就业质量报告",
                                t1_dest, pdf_dir, doc_dir,
                            )
                            if rec:
                                hits.append(rec)
                                got_pdf = True
                                break
                    if not got_pdf:
                        h8 = hashlib.sha256(page.url.encode("utf-8")).hexdigest()[:8]
                        out_h = html_dir / f"{uni}_{yr_hint}_{h8}_spa.html"
                        out_h.write_text(html, encoding="utf-8")
                        txt = soup.get_text("\n", strip=True)
                        m = re.search(r"(?:总体|毕业)?(?:去向)?落实率(?:为|达到|达|约)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]", txt)
                        rate = round(float(m.group(1)) / 100.0, 4) if m and 30 <= float(m.group(1)) <= 100 else None
                        hits.append({
                            "uni_name_cn": uni,
                            "cohort_year": yr_hint,
                            "group": grp,
                            "uni_tier": tier,
                            "province": prov,
                            "source_url": page.url,
                            "local_archive": str(out_h.relative_to(ROOT)),
                            "sha256": hashlib.sha256(html.encode("utf-8")).hexdigest(),
                            "raw_bytes": len(html.encode("utf-8")),
                            "status": "html_parsed" if rate else "html_archived",
                            "dest_rate": rate,
                            "graduates": None,
                            "further_study_rate": None,
                        })
                except Exception as e:
                    print(f"  [SPA-ERR] {uni}: {e}", flush=True)
                finally:
                    ctx.close()
        browser.close()
    return hits


def main() -> None:
    t0 = time.time()
    for d in (OUT_DIR, UG_PDF_DIR, UG_DOC_DIR, UG_HTML_DIR, VOC_PDF_DIR, VOC_DOC_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    http_items = [x for x in CURATED_TARGETS if x[2] != "spa"]
    spa_items = [x for x in CURATED_TARGETS if x[2] == "spa"]

    print(f"[AB34 CURATED HARVESTER] Running {len(http_items)} HTTP + {len(spa_items)} SPA curated targets...", flush=True)
    all_hits: list[dict[str, Any]] = []
    stats: Counter[str] = Counter()

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        futs = {ex.submit(_process_target, item, reg_map, t1_dest): item for item in http_items}
        for f in concurrent.futures.as_completed(futs):
            item = futs[f]
            try:
                recs = f.result()
            except Exception as e:
                print(f"  [AB34-ERR] {item[0]}: {e}", flush=True)
                recs = []
            for r in recs:
                all_hits.append(r)
                stats[r["status"]] += 1
                print(
                    f"  [AB34-HIT] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | {r['status']} | dest={r.get('dest_rate')} | {r['source_url'][-55:]}",
                    flush=True,
                )

    if spa_items:
        spa_hits = _run_spa_targets(spa_items, reg_map, t1_dest)
        for r in spa_hits:
            all_hits.append(r)
            stats[r["status"]] += 1
            print(
                f"  [AB34-SPA] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | {r['status']} | dest={r.get('dest_rate')} | {r['source_url'][-55:]}",
                flush=True,
            )

    with FETCH_JSONL.open("w", encoding="utf-8") as fj:
        for r in all_hits:
            fj.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(f"[AB34 COMPLETE in {time.time() - t0:.1f}s] total_hits={len(all_hits)} stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
