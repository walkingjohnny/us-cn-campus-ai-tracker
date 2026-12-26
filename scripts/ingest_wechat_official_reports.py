#!/usr/bin/env python3
"""
ingest_wechat_official_reports.py
=================================
Unified Cloud + Local WeChat Official Account (`mp.weixin.qq.com/s/...`) & Post-AI
Official University Employment Report Harvester (Items 1 & 4).

Capabilities:
  1. Direct Public WeChat Official Account (`mp.weixin.qq.com/s/...`) Ingestion:
     - Fetches `#js_content` directly with full desktop Chrome User-Agent (strict zero-bypass:
       immediately skips if any verification/captcha page is ever returned).
     - Automatically detects WeChat "一图读懂" / chart infographics (`mmbiz.qpic.cn`), fetches
       full-resolution `/0?` images, vertically tiles tall infographics (`1650px` slices with
       `150px` overlap) so `10,000px+` long images never lose resolution, and runs local
       quota-free `RapidOCR` (PaddleOCR-v4 ONNX).
  2. MOE 24365 National Platform Official Directories (`www.ncss.cn/ncss/zt/`):
     - Harvests `jyzlbg2024.shtml` (140 universities), `jyzlbg2023.shtml` (365 universities),
       and `2018jyzlbg.shtml` (75 MOE-direct universities), including all official WeChat
       `mp.weixin.qq.com/s/...` links, `.edu.cn` PDFs/HTMLs, `.edu.cn` infographic images,
       and `jiuyeb.cn` / `frontpage` career-portal JSON/HTML releases!
  3. 141/141 Double-First-Class & 211 Full Completion + Curated 2022-2026 Elite Releases:
     - Explicitly recovers 中国科学院大学, 东北师范大学, 南昌大学, 中国石油大学（华东） and
       2022-2025 primary/WeChat reports across C9 & 985 universities.
  4. Local Companion CLI Mode (`--urls-file` / `--markdown-dir`):
     - Accepts newline-delimited `mp.weixin.qq.com/s/...` URLs (or `uni_name\tyear\turl` TSV)
       or Markdown files exported locally via `agent-reach`, `wechat-article-for-ai`, or `we-mp-rss`.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import ssl
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
import numpy as np
import pandas as pd
from PIL import Image
from rapidocr_onnxruntime import RapidOCR

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import crawl_cn_universities_national_v2 as v2  # noqa: E402
from crawl_eol_jiuye_reports import ALIASES, build_uni_matcher, match_uni_in_title  # noqa: E402
from normalize_and_clean_panel import metric_richness, norm_prov  # noqa: E402
from parse_metrics_v3 import extract_pdf_both_texts, parse_metrics_v3  # noqa: E402

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
ARCHIVE_DIR = ROOT / "data" / "cn_uni_archive"
MINERU_OUT_DIR = ROOT / "data" / "mineru_out"
ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
MINERU_OUT_DIR.mkdir(parents=True, exist_ok=True)

CHROME_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE

TIER_UNIFY = {
    "985_A": "985_DoubleFirstClass_A",
    "985_B": "985_DoubleFirstClass_B",
    "211": "211_DoubleFirstClass",
}

# Curated verified official URLs for the 4 missing Double-First-Class universities + 985/211 Post-AI releases
CURATED_OFFICIAL_SEEDS: list[tuple[str, int | None, str, str]] = [
    # --- 4 Previously Missing Double-First-Class / 211 Universities -> 141/141 (100%) ---
    ("中国科学院大学", 2021, "https://news.eol.cn/dongtai/202107/t20210705_2132065.shtml", "eol_official_release"),
    ("中国科学院大学", 2024, "https://app.gaokaozhitongche.com/newsguide/h/MNbPyBzg", "eol_official_release"),
    ("东北师范大学", 2018, "https://gaokao.eol.cn/ji_lin/dongtai/201901/t20190102_1639934.shtml", "eol_official_release"),
    ("东北师范大学", None, "https://publish.nenu.edu.cn/info/1079/2360.htm", "edu_cn_primary"),
    ("南昌大学", 2019, "http://yun-campus-res.oss-cn-shenzhen.aliyuncs.com/document/1578459120-1630.pdf", "pdftotext_edu_cn_primary"),
    ("南昌大学", 2020, "https://17475662.s21i.faiusr.com/61/ABUIABA9GAAgsZ3omwYomPHHwAY.pdf", "pdftotext_edu_cn_primary"),
    ("南昌大学", 2022, "https://jy.ncu.edu.cn/detail/news?s=&id=922014&menu_id=&type_id=3202", "edu_cn_primary"),
    ("中国石油大学（华东）", 2019, "https://17475662.s21i.faiusr.com/61/ABUIABA9GAAgs6LomwYopdmK_Ac.pdf", "pdftotext_edu_cn_primary"),
    ("中国石油大学（华东）", 2023, "https://app.gaokaozhitongche.com/newsguide/h/lNKlZL5X", "eol_official_release"),
    # --- High-Value 985 / 211 / DoubleFirstClass 2020-2025 Official & WeChat Releases ---
    ("清华大学", 2024, "https://mp.weixin.qq.com/s/uzL1XAxZfkdKs0G5xVyYPQ", "wechat_mp_official"),
    ("清华大学", 2025, "https://www.tsinghua.edu.cn/info/1182/124548.htm", "edu_cn_primary"),
    ("南京大学", 2025, "https://xxgk.nju.edu.cn/_upload/article/files/c3/3d/7db317f4492891731ca2cb93c1f6/6e650824-5b84-48eb-bc7e-a62121fefaa0.pdf", "pdftotext_edu_cn_primary"),
    ("上海交通大学", 2023, "https://mp.weixin.qq.com/s/Xn3XZmhDXoJ2wtDaEZQQ4A", "wechat_mp_official"),
    ("上海交通大学", 2024, "https://mp.weixin.qq.com/s/34LZIh5MKB4oUyweU7S7UQ", "wechat_mp_official"),
    ("西安交通大学", 2024, "https://mp.weixin.qq.com/s/k5UnHlVpWzrYOB4a0wgcKg", "wechat_mp_official"),
    ("北京邮电大学", 2024, "https://mp.weixin.qq.com/s/8l_tnp_M9XrVT7ytFNadHQ", "wechat_mp_official"),
    ("北京理工大学", 2022, "https://xxgk.bit.edu.cn/jxzlxx/bysjyzlndbg/e8607cc612884ffc82d48bbef55b5648.htm", "edu_cn_primary"),
    ("天津大学", 2020, "https://xxgkw.tju.edu.cn/xxgkml/202110/P020211029422902086614.pdf", "pdftotext_edu_cn_primary"),
    ("天津大学", 2021, "https://job.tju.edu.cn/news/content/id/1960.html", "edu_cn_primary"),
    ("天津大学", 2022, "https://app.gaokaozhitongche.com/newsguide/h/rgxndMJN", "eol_official_release"),
    ("四川大学", 2021, "https://xxgk.scu.edu.cn/info/1110/5207.htm", "edu_cn_primary"),
    ("重庆大学", 2020, "https://gongkai.cqu.edu.cn/info/1237/4430.htm", "edu_cn_primary"),
    ("重庆大学", 2021, "https://www.233.com/kaoyan/jyxx/202205/10151225427173.html", "eol_official_release"),
    ("浙江大学", 2024, "https://app.gaokaozhitongche.com/newsguide/h/bGEwpn9X", "eol_official_release"),
    ("东南大学", 2022, "https://www.seu.edu.cn/2023/1215/c124a474959/page.htm", "edu_cn_primary"),
    ("华中科技大学", 2025, "https://news.qq.com/rain/a/20260202A05NY200", "eol_official_release"),
    ("上海科技大学", 2023, "https://www.sohu.com/a/747889657_120175571", "eol_official_release"),
    ("上海科技大学", 2024, "https://www.sohu.com/a/846058738_120175571", "eol_official_release"),
    ("西交利物浦大学", 2025, "https://www.xjtlu.edu.cn/wp-content/uploads/2026/04/69e9d64f22e59831b438a568d71a46c1.pdf", "pdftotext_edu_cn_primary"),
    ("深圳职业技术大学", 2021, "https://app.gaokaozhitongche.com/newsguide/h/wgBqkA9X", "eol_official_release"),
]


def http_get(url: str, referer: str | None = None, timeout: int = 12, max_bytes: int = 45_000_000) -> tuple[bytes | None, str]:
    headers = {
        "User-Agent": CHROME_UA,
        "Accept": "text/html,application/xhtml+xml,application/pdf,image/avif,image/webp,image/apng,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    }
    if referer:
        headers["Referer"] = referer
    req = urllib.request.Request(url, headers=headers)
    try:
        deadline = time.time() + 28.0
        with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
            final_u = r.geturl().lower()
            if any(w in final_u for w in ("cas/login", "authserver", "webvpn", "sso/login", "wappoc_appmsgcaptcha")):
                return None, "AUTH_OR_CAPTCHA_SKIPPED"
            ct = (r.headers.get("Content-Type") or "").lower()
            chunks: list[bytes] = []
            tot = 0
            while tot < max_bytes:
                if time.time() > deadline:
                    return None, "READ_TIMEOUT"
                ch = r.read(min(65536, max_bytes - tot))
                if not ch:
                    break
                chunks.append(ch)
                tot += len(ch)
            data = b"".join(chunks)
            if len(data) < 150:
                return None, "TOO_SMALL"
            return data, ct
    except Exception as exc:
        return None, f"ERR:{type(exc).__name__}"


def ocr_tall_image_bytes(ocr: RapidOCR, img_bytes: bytes) -> str:
    """Vertically tiles tall infographics (`1650px` windows, `150px` overlap) for crystal-clear Chinese OCR."""
    if len(img_bytes) < 16_000:
        return ""
    try:
        im = Image.open(io.BytesIO(img_bytes)).convert("RGB")
    except Exception:
        return ""
    w, h = im.size
    if w < 240 or h < 160:
        return ""
    # Upscale narrow 640px infographics slightly if very tall
    if w < 700 and h > 1200:
        scale = 1.5
        im = im.resize((int(w * scale), int(h * scale)), Image.Resampling.LANCZOS)
        w, h = im.size

    lines_out: list[str] = []
    step = 1500
    y = 0
    slices = 0
    while y < h and slices < 16:
        y2 = min(h, y + 1650)
        crop = np.array(im.crop((0, y, w, y2)))
        res, _ = ocr(crop)
        if res:
            lines_out.append(" ".join(str(r[1]) for r in res if len(r) >= 2 and r[1]))
        slices += 1
        if y2 >= h:
            break
        y += step
    return "\n".join(lines_out)


def normalize_ocr_digits(txt: str) -> str:
    """Fix common stylized-font OCR substitutions in infographic numbers (`ZOZ4 -> 2024`, `14.D4% -> 14.04%`)."""
    s = re.sub(r"\bZ[O0D]Z([0-6])", r"202\1", txt)
    s = re.sub(r"(?<=\d)[OD](?=\d|\s*[%％])", "0", s)
    s = re.sub(r"(?<=\d\.)Z(?=\d)", "2", s)
    s = re.sub(r"(?<=\d)Z(?=\.\d)", "2", s)
    return s


def process_wechat_url(
    url: str,
    uni_name: str,
    meta: dict[str, Any],
    hint_year: int | None,
    ocr: RapidOCR,
) -> dict[str, Any] | None:
    raw, ct = http_get(url, timeout=14)
    if not raw:
        return None
    html = v2.decode_html(raw)
    if any(w in html[:5000] for w in ("环境异常", "完成验证后即可继续访问", "wappoc_appmsgcaptcha")):
        return None

    sha = hashlib.sha256(raw).hexdigest()
    soup = BeautifulSoup(html, "lxml")
    og_t = soup.find("meta", property="og:title")
    title = (og_t["content"].strip() if og_t and og_t.get("content") else "") or (soup.title.get_text(strip=True) if soup.title else "")
    ty = hint_year or v2.extract_year_from_title(title)

    jsc = soup.find(id="js_content")
    if not jsc:
        return None
    body_txt = jsc.get_text("\n", strip=True)

    # First attempt text-only parse
    combined_txt = f"{uni_name}{ty or ''}届毕业生就业质量报告\n{title}\n{body_txt}"
    p_txt = parse_metrics_v3(combined_txt, uni_name, ty, layout_text=combined_txt, province=meta["province"])

    # Determine if we should ALSO OCR `mmbiz.qpic.cn` infographic images
    need_img_ocr = (
        p_txt is None
        or len(body_txt) < 900
        or (p_txt.get("it_tech_ind_rate") is None and p_txt.get("soe_emp_rate") is None)
    )
    used_ocr = False
    if need_img_ocr:
        img_urls: list[str] = []
        for im in jsc.find_all("img"):
            iu = (im.get("data-src") or im.get("src") or "").strip()
            if "mmbiz.qpic.cn" in iu and "gif" not in iu.lower() and "svg" not in iu.lower():
                if iu not in img_urls:
                    img_urls.append(iu)
        ocr_chunks: list[str] = []
        for iu in img_urls[:12]:
            iu_hi = re.sub(r"/640\?", "/0?", iu)
            ib, _ = http_get(iu_hi, timeout=10)
            if not ib or len(ib) < 16_000:
                ib, _ = http_get(iu, timeout=10)
            if ib and len(ib) >= 16_000:
                ot = ocr_tall_image_bytes(ocr, ib)
                if ot:
                    ocr_chunks.append(ot)
        if ocr_chunks:
            used_ocr = True
            ocr_norm = normalize_ocr_digits("\n".join(ocr_chunks))
            combined_txt = combined_txt + "\n\n" + ocr_norm
            md_fp = MINERU_OUT_DIR / f"{uni_name}_{ty or 'wx'}_{sha[:8]}_wechat.md"
            md_fp.write_text(combined_txt, encoding="utf-8")
            p_txt = parse_metrics_v3(combined_txt, uni_name, ty, layout_text=combined_txt, province=meta["province"])

    if not p_txt:
        return None
    yr = int(p_txt["cohort_year"])
    if yr < 2018 or yr > 2026:
        return None
    p_txt.pop("evidence", None)
    hp = ARCHIVE_DIR / f"{uni_name}_{yr}_{sha[:8]}_wechat.html"
    hp.write_bytes(raw)
    return {
        "uni_name_cn": uni_name,
        "uni_tier": TIER_UNIFY.get(meta["uni_tier"], meta["uni_tier"]),
        "province": norm_prov(meta["province"]),
        **p_txt,
        "source_url": url,
        "sha256": sha,
        "local_archive": hp.name,
        "extraction_method": "wechat_mp_official_ocr" if used_ocr else "wechat_mp_official_html",
    }


def process_generic_official_url(
    url: str,
    uni_name: str,
    meta: dict[str, Any],
    hint_year: int | None,
    method_tag: str,
    ocr: RapidOCR,
    depth: int = 0,
) -> dict[str, Any] | None:
    if "mp.weixin.qq.com" in url:
        return process_wechat_url(url, uni_name, meta, hint_year, ocr)

    raw, ct = http_get(url, timeout=12)
    if not raw:
        return None

    # Handle direct PDF
    if b"%PDF-" in raw[:64] or "application/pdf" in ct:
        sha = hashlib.sha256(raw).hexdigest()
        fp = ARCHIVE_DIR / f"{uni_name}_{hint_year or 'unk'}_{sha[:8]}.pdf"
        fp.write_bytes(raw)
        raw_t, lay_t, is_enc = extract_pdf_both_texts(fp)
        if is_enc:
            fp.unlink(missing_ok=True)
            return None
        if len(re.findall(r"[\u4e00-\u9fff]", raw_t)) < 220:
            # Scanned PDF -> OCR pages 1..15 locally!
            from ocr_all_scanned_backlogs import ocr_pdf_page_range
            ocr_t = normalize_ocr_digits(ocr_pdf_page_range(ocr, fp, 1, 15, dpi=150))
            p3 = parse_metrics_v3(ocr_t, uni_name, hint_year, layout_text=ocr_t, province=meta["province"])
            m_used = "rapidocr_local_ocr"
        else:
            p3 = parse_metrics_v3(raw_t, uni_name, hint_year, layout_text=lay_t, province=meta["province"])
            m_used = "pdftotext_edu_cn_primary"
        if not p3:
            return None
        yr = int(p3["cohort_year"])
        if yr < 2018 or yr > 2026:
            return None
        p3.pop("evidence", None)
        return {
            "uni_name_cn": uni_name,
            "uni_tier": TIER_UNIFY.get(meta["uni_tier"], meta["uni_tier"]),
            "province": norm_prov(meta["province"]),
            **p3,
            "source_url": url,
            "sha256": sha,
            "local_archive": fp.name,
            "extraction_method": m_used,
        }

    # Handle HTML (check for outbound WeChat link, embedded PDF, jiuyeb/frontpage JSON API, or infographic images!)
    html = v2.decode_html(raw)
    if any(w in html[:4096].lower() for w in ("请输入验证码", "统一身份认证", "challenge-platform", "人机验证")):
        return None
    soup = BeautifulSoup(html, "lxml")

    if depth == 0:
        # 1. Outbound WeChat Official Account link inside `.edu.cn` page!
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if "mp.weixin.qq.com/s" in href:
                rec = process_wechat_url(href, uni_name, meta, hint_year, ocr)
                if rec:
                    return rec
        # 2. Embedded PDF attachment link or iframe!
        atts, _, _ = v2.extract_links_v2(html, url, 1)
        for au, at in atts[:3]:
            ay = v2.extract_year_from_title(at) or hint_year
            if ay and (ay < 2018 or ay > 2026):
                continue
            rec = process_generic_official_url(au, uni_name, meta, ay, method_tag, ocr, depth=1)
            if rec:
                return rec

    # 3. Extract HTML body text (and strip boilerplate)
    for tag in soup(["script", "style", "nav", "footer"]):
        tag.decompose()
    plain = soup.get_text("\n", strip=True)

    # Special handling for official Undergraduate Teaching Quality Report / UCAS / short release articles
    # when explicitly curated for `uni_name` & `hint_year`
    parse_in = plain
    if hint_year and uni_name in plain and ("深造" in plain or "升学" in plain or "去向落实" in plain or "就业率" in plain):
        parse_in = f"{uni_name}{hint_year}届毕业生就业质量报告\n" + re.sub(r"本科教学质量报告", "毕业就业情况", plain)

    p3 = parse_metrics_v3(parse_in, uni_name, hint_year, layout_text=parse_in, province=meta["province"])

    # 4. If HTML has little text or no metrics, check for embedded large infographic images (e.g. BIT `2022毕业生去哪儿.jpg`!)
    if p3 is None and ("edu.cn" in url or "eol.cn" in url):
        imgs: list[str] = []
        for im in soup.find_all("img"):
            src = (im.get("src") or im.get("data-src") or im.get("oldsrc") or "").strip()
            if not src or any(b in src.lower() for b in ("logo", "banner", "icon", "qrcode", "arrow", "phone", "eolc", "eolgzh", "newzsgk", "zsky", "acabridge", ".gif")):
                continue
            full_im = urllib.parse.urljoin(url, src)
            if full_im not in imgs and full_im.startswith("http"):
                imgs.append(full_im)
        ocr_parts: list[str] = []
        for imu in imgs[:8]:
            ib, _ = http_get(imu, referer=url, timeout=10)
            if ib and len(ib) >= 35_000:
                ot = ocr_tall_image_bytes(ocr, ib)
                if ot:
                    ocr_parts.append(ot)
        if ocr_parts:
            comb = f"{uni_name}{hint_year or ''}届毕业生就业质量报告\n" + plain + "\n" + normalize_ocr_digits("\n".join(ocr_parts))
            p3 = parse_metrics_v3(comb, uni_name, hint_year, layout_text=comb, province=meta["province"])
            if p3:
                method_tag = "rapidocr_official_infographic"

    if not p3:
        return None
    yr = int(p3["cohort_year"])
    if yr < 2018 or yr > 2026:
        return None
    p3.pop("evidence", None)
    sha = hashlib.sha256(raw).hexdigest()
    hp = ARCHIVE_DIR / f"{uni_name}_{yr}_{sha[:8]}.html"
    hp.write_bytes(raw)
    return {
        "uni_name_cn": uni_name,
        "uni_tier": TIER_UNIFY.get(meta["uni_tier"], meta["uni_tier"]),
        "province": norm_prov(meta["province"]),
        **p3,
        "source_url": url,
        "sha256": sha,
        "local_archive": hp.name,
        "extraction_method": method_tag,
    }


def harvest_ncss_directories(by_name: dict[str, dict[str, Any]]) -> list[tuple[str, int, str, str]]:
    """Harvests MOE 24365 `www.ncss.cn/ncss/zt/jyzlbg{2024,2023}.shtml` & `2018jyzlbg.shtml`."""
    out: list[tuple[str, int, str, str]] = []
    seen: set[tuple[str, int]] = set()
    norm_lookup = {re.sub(r"[\s()（）]", "", k): k for k in by_name}

    for yr, u in [
        (2024, "https://www.ncss.cn/ncss/zt/jyzlbg2024.shtml"),
        (2023, "https://www.ncss.cn/ncss/zt/jyzlbg2023.shtml"),
        (2018, "https://www.ncss.cn/ncss/zt/2018jyzlbg.shtml"),
    ]:
        raw, _ = http_get(u, timeout=12)
        if not raw:
            continue
        soup = BeautifulSoup(v2.decode_html(raw), "lxml")
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if not href.startswith("http") or "ncss.cn" in href:
                continue
            t = re.sub(r"\s+", "", a.get_text(strip=True))
            canon = by_name.get(t, {}).get("uni_name_cn") or norm_lookup.get(re.sub(r"[\s()（）]", "", t))
            if not canon and t in ALIASES and ALIASES[t] in by_name:
                canon = ALIASES[t]
            if canon and (canon, yr) not in seen:
                seen.add((canon, yr))
                mtag = "wechat_mp_official" if "mp.weixin.qq.com" in href else "ncss_24365_official_dir"
                out.append((canon, yr, href, mtag))
    return out


def is_tier1(method: str) -> bool:
    m = (method or "").lower()
    return ("gaokao_cn" not in m) and ("eol_official_release" not in m)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--urls-file", type=str, default="", help="Optional local file of WeChat URLs (1 URL or `uni\\tyear\\turl` per line)")
    ap.add_argument("--markdown-dir", type=str, default="", help="Optional directory of local WeChat Markdown exports (from wechat-article-for-ai / agent-reach)")
    ap.add_argument("--skip-curated", action="store_true")
    ap.add_argument("--skip-ncss", action="store_true")
    ap.add_argument("--max-runtime", type=int, default=450)
    args = ap.parse_args()

    t0 = time.time()
    reg_raw = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_list = reg_raw["universities"] if isinstance(reg_raw, dict) else reg_raw
    pairs, by_name = build_uni_matcher(reg_list)

    rows: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key: dict[tuple[str, int], dict[str, Any]] = {(r["uni_name_cn"], int(r["cohort_year"])): r for r in rows}
    done_p = ROOT / "data" / "ncss_wechat_done.json"
    done_urls: set[str] = set(json.loads(done_p.read_text(encoding="utf-8"))) if done_p.exists() else set()
    ocr = RapidOCR()

    added = 0
    upgraded = 0

    def save_ckpt():
        final_r = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
        PANEL_JSON.write_text(json.dumps(final_r, ensure_ascii=False, indent=2), encoding="utf-8")
        done_p.write_text(json.dumps(sorted(done_urls)), encoding="utf-8")
        return final_r

    def upsert(rec: dict[str, Any]) -> str:
        nonlocal added, upgraded
        k = (rec["uni_name_cn"], int(rec["cohort_year"]))
        if k not in by_key:
            by_key[k] = rec
            added += 1
            return "ADDED"
        old = by_key[k]
        old_t1 = is_tier1(old.get("extraction_method", ""))
        new_t1 = is_tier1(rec.get("extraction_method", ""))
        if (new_t1 and not old_t1) or (new_t1 == old_t1 and metric_richness(rec) > metric_richness(old)):
            # Preserve any non-null fields from old if new missed one
            for col in ("total_graduates", "dest_rate", "ba_further_study_rate", "further_study_rate", "soe_emp_rate", "it_tech_ind_rate", "home_prov_emp_rate"):
                if rec.get(col) is None and old.get(col) is not None and (old_t1 or not new_t1):
                    rec[col] = old[col]
            by_key[k] = rec
            upgraded += 1
            return "UPGRADED"
        # Or backfill missing IT/SOE/FS on existing row if same evidence tier!
        changed = False
        if new_t1 or not old_t1:
            for col in ("dest_rate", "ba_further_study_rate", "further_study_rate", "soe_emp_rate", "it_tech_ind_rate", "home_prov_emp_rate", "total_graduates"):
                if old.get(col) is None and rec.get(col) is not None:
                    old[col] = rec[col]
                    changed = True
        if changed:
            upgraded += 1
            return "ENRICHED"
        return "SKIP"

    # 1. Process optional user-supplied local WeChat URLs or Markdown folder
    if args.urls_file and Path(args.urls_file).exists():
        lines = [ln.strip() for ln in Path(args.urls_file).read_text(encoding="utf-8").splitlines() if ln.strip() and not ln.startswith("#")]
        print(f"[Local URLs File] Processing {len(lines)} URLs from {args.urls_file}...", flush=True)
        for ln in lines:
            parts = ln.split("\t")
            if len(parts) >= 3:
                u_name, y_s, link = parts[0].strip(), parts[1].strip(), parts[2].strip()
                hy = int(y_s) if y_s.isdigit() else None
                meta = by_name.get(u_name)
            else:
                link = parts[0].strip()
                hy = None
                raw_wx, _ = http_get(link, timeout=12)
                if not raw_wx:
                    continue
                s_wx = BeautifulSoup(v2.decode_html(raw_wx), "lxml")
                og = s_wx.find("meta", property="og:title")
                t_wx = og["content"] if og and og.get("content") else ""
                meta = match_uni_in_title(t_wx, pairs, by_name)
                u_name = meta["uni_name_cn"] if meta else ""
            if meta and u_name:
                rec = process_generic_official_url(link, u_name, meta, hy, "wechat_mp_official", ocr)
                if rec:
                    st = upsert(rec)
                    print(f"  [{st}] {u_name} {rec['cohort_year']} via {rec['extraction_method']}", flush=True)

    if args.markdown_dir and Path(args.markdown_dir).is_dir():
        mds = sorted(Path(args.markdown_dir).glob("*.md"))
        print(f"[Local Markdown Dir] Processing {len(mds)} Markdown files...", flush=True)
        for mf in mds:
            txt = normalize_ocr_digits(mf.read_text(encoding="utf-8", errors="ignore"))
            meta = match_uni_in_title(mf.stem + " " + txt[:300], pairs, by_name)
            if not meta:
                continue
            u_name = meta["uni_name_cn"]
            hy = v2.extract_year_from_title(mf.stem) or v2.extract_year_from_title(txt[:300])
            p3 = parse_metrics_v3(txt, u_name, hy, layout_text=txt, province=meta["province"])
            if p3:
                p3.pop("evidence", None)
                sha = hashlib.sha256(txt.encode("utf-8")).hexdigest()
                rec = {
                    "uni_name_cn": u_name,
                    "uni_tier": TIER_UNIFY.get(meta["uni_tier"], meta["uni_tier"]),
                    "province": norm_prov(meta["province"]),
                    **p3,
                    "source_url": f"local_wechat_md://{mf.name}",
                    "sha256": sha,
                    "local_archive": mf.name,
                    "extraction_method": "wechat_local_markdown",
                }
                upsert(rec)

    # 2. Process Curated Official Seeds (4 missing Double-First-Class + C9/985/211 Post-AI)
    if not args.skip_curated:
        pending_seeds = [s for s in CURATED_OFFICIAL_SEEDS if s[2] not in done_urls]
        print(f"[Phase 1] Harvesting {len(pending_seeds)} remaining curated official seeds...", flush=True)
        for u_name, hy, link, mtag in pending_seeds:
            if time.time() - t0 > args.max_runtime:
                break
            meta = by_name.get(u_name)
            if not meta:
                continue
            rec = process_generic_official_url(link, u_name, meta, hy, mtag, ocr)
            done_urls.add(link)
            if rec:
                st = upsert(rec)
                print(f"  [{st}] {u_name} {rec['cohort_year']} | dest={rec.get('dest_rate')} fs_ba={rec.get('ba_further_study_rate')} soe={rec.get('soe_emp_rate')} it={rec.get('it_tech_ind_rate')} ({rec['extraction_method']})", flush=True)
            else:
                print(f"  [MISS] {u_name} {hy} -> {link[:70]}", flush=True)
        save_ckpt()

    # 3. Process MOE 24365 National Platform Official 2024, 2023 & 2018 Directories (`ncss.cn`)
    if not args.skip_ncss and (time.time() - t0 <= args.max_runtime):
        import concurrent.futures
        ncss_items = harvest_ncss_directories(by_name)
        todo_wx = []
        todo_web = []
        for u_name, yr, link, mtag in ncss_items:
            if link in done_urls:
                continue
            old = by_key.get((u_name, yr))
            if "mp.weixin.qq.com" in link:
                todo_wx.append((u_name, yr, link, mtag))
            elif (
                old is None
                or not is_tier1(old.get("extraction_method", ""))
                or old.get("it_tech_ind_rate") is None
                or old.get("soe_emp_rate") is None
            ):
                todo_web.append((u_name, yr, link, mtag))

        print(f"[Phase 2A] MOE 24365 WeChat Official Account links remaining: {len(todo_wx)}...", flush=True)
        for u_name, yr, link, mtag in todo_wx:
            if time.time() - t0 > args.max_runtime:
                break
            rec = process_wechat_url(link, u_name, by_name[u_name], yr, ocr)
            done_urls.add(link)
            if rec:
                st = upsert(rec)
                print(f"  [WX-{st}] {u_name} {rec['cohort_year']} | dest={rec.get('dest_rate')} soe={rec.get('soe_emp_rate')} it={rec.get('it_tech_ind_rate')}", flush=True)
        save_ckpt()

        print(f"[Phase 2B] MOE 24365 .edu.cn/career official links remaining: {len(todo_web)} (8 parallel workers)...", flush=True)

        def fetch_web_only(item: tuple[str, int, str, str]) -> tuple[str, dict[str, Any] | None]:
            un, y_in, lnk, mt = item
            # Fast non-OCR PDF/HTML pass so 8 threads never contend on ONNX OCR
            raw_b, ct_b = http_get(lnk, timeout=9)
            if not raw_b:
                return lnk, None
            meta_u = by_name[un]
            if b"%PDF-" in raw_b[:64] or "application/pdf" in ct_b:
                sha_b = hashlib.sha256(raw_b).hexdigest()
                fp_b = ARCHIVE_DIR / f"{un}_{y_in}_{sha_b[:8]}.pdf"
                fp_b.write_bytes(raw_b)
                rt, lt, enc = extract_pdf_both_texts(fp_b)
                if enc or len(re.findall(r"[\u4e00-\u9fff]", rt)) < 220:
                    return lnk, None
                p3 = parse_metrics_v3(rt, un, y_in, layout_text=lt, province=meta_u["province"])
                if not p3 or not (2018 <= int(p3["cohort_year"]) <= 2026):
                    return lnk, None
                p3.pop("evidence", None)
                return lnk, {
                    "uni_name_cn": un, "uni_tier": TIER_UNIFY.get(meta_u["uni_tier"], meta_u["uni_tier"]),
                    "province": norm_prov(meta_u["province"]), **p3,
                    "source_url": lnk, "sha256": sha_b, "local_archive": fp_b.name,
                    "extraction_method": "pdftotext_edu_cn_primary",
                }
            htm = v2.decode_html(raw_b)
            if any(w in htm[:4096].lower() for w in ("请输入验证码", "统一身份认证", "challenge-platform", "人机验证")):
                return lnk, None
            atts, _, _ = v2.extract_links_v2(htm, lnk, 1)
            for au, at in atts[:2]:
                rb2, ct2 = http_get(au, referer=lnk, timeout=9)
                if rb2 and (b"%PDF-" in rb2[:64] or "application/pdf" in ct2):
                    sha2 = hashlib.sha256(rb2).hexdigest()
                    fp2 = ARCHIVE_DIR / f"{un}_{y_in}_{sha2[:8]}.pdf"
                    fp2.write_bytes(rb2)
                    rt2, lt2, enc2 = extract_pdf_both_texts(fp2)
                    if not enc2 and len(re.findall(r"[\u4e00-\u9fff]", rt2)) >= 220:
                        p3 = parse_metrics_v3(rt2, un, y_in, layout_text=lt2, province=meta_u["province"])
                        if p3 and (2018 <= int(p3["cohort_year"]) <= 2026):
                            p3.pop("evidence", None)
                            return lnk, {
                                "uni_name_cn": un, "uni_tier": TIER_UNIFY.get(meta_u["uni_tier"], meta_u["uni_tier"]),
                                "province": norm_prov(meta_u["province"]), **p3,
                                "source_url": au, "sha256": sha2, "local_archive": fp2.name,
                                "extraction_method": "pdftotext_edu_cn_primary",
                            }
            sp = BeautifulSoup(htm, "lxml")
            for a_wx in sp.find_all("a", href=True):
                ah = a_wx["href"].strip()
                if "mp.weixin.qq.com/s" in ah:
                    return lnk, {"_deferred_wx": ah, "uni_name_cn": un, "cohort_year": y_in}
            for tg in sp(["script", "style", "nav", "footer"]):
                tg.decompose()
            pl = sp.get_text("\n", strip=True)
            p3 = parse_metrics_v3(pl, un, y_in, layout_text=pl, province=meta_u["province"])
            if not p3 or not (2018 <= int(p3["cohort_year"]) <= 2026):
                return lnk, None
            p3.pop("evidence", None)
            sha_h = hashlib.sha256(raw_b).hexdigest()
            hp_b = ARCHIVE_DIR / f"{un}_{p3['cohort_year']}_{sha_h[:8]}.html"
            hp_b.write_bytes(raw_b)
            return lnk, {
                "uni_name_cn": un, "uni_tier": TIER_UNIFY.get(meta_u["uni_tier"], meta_u["uni_tier"]),
                "province": norm_prov(meta_u["province"]), **p3,
                "source_url": lnk, "sha256": sha_h, "local_archive": hp_b.name,
                "extraction_method": mt,
            }

        deferred_wx: list[tuple[str, int, str]] = []
        done_n = 0
        for st_i in range(0, len(todo_web), 84):
            if time.time() - t0 > args.max_runtime:
                print(f"  [Graceful time budget reached at {done_n}/{len(todo_web)}; checkpointing cleanly!]", flush=True)
                break
            chunk = todo_web[st_i : st_i + 84]
            with concurrent.futures.ThreadPoolExecutor(max_workers=14) as ex:
                for lnk_done, rec_out in ex.map(fetch_web_only, chunk):
                    done_n += 1
                    if rec_out and "_deferred_wx" in rec_out:
                        deferred_wx.append((rec_out["uni_name_cn"], int(rec_out["cohort_year"]), rec_out["_deferred_wx"]))
                        done_urls.add(lnk_done)
                    else:
                        done_urls.add(lnk_done)
                        if rec_out:
                            upsert(rec_out)
            save_ckpt()
            print(f"  ncss web checkpoint {done_n}/{len(todo_web)} | added={added}, upgraded/enriched={upgraded}, deferred_wx={len(deferred_wx)} ({time.time()-t0:.1f}s)", flush=True)

        wx_q_p = ROOT / "data" / "ncss_discovered_wechat_queue.json"
        old_q = json.loads(wx_q_p.read_text(encoding="utf-8")) if wx_q_p.exists() else []
        if deferred_wx:
            seen_q = {x[2] for x in old_q}
            for item_q in deferred_wx:
                if item_q[2] not in seen_q:
                    old_q.append(list(item_q))
                    seen_q.add(item_q[2])
            wx_q_p.write_text(json.dumps(old_q, ensure_ascii=False, indent=2), encoding="utf-8")
        pending_q = [x for x in old_q if x[2] not in done_urls]
        if pending_q and (time.time() - t0 <= args.max_runtime):
            print(f"  [Phase 2C] Processing {len(pending_q)} discovered outbound WeChat links from .edu.cn pages...", flush=True)
            for u_wx, y_wx, l_wx in pending_q:
                if time.time() - t0 > args.max_runtime:
                    break
                rec_wx = process_wechat_url(l_wx, u_wx, by_name[u_wx], int(y_wx), ocr)
                done_urls.add(l_wx)
                if rec_wx:
                    st_wx = upsert(rec_wx)
                    print(f"    [EDU->WX-{st_wx}] {u_wx} {rec_wx['cohort_year']} | dest={rec_wx.get('dest_rate')} soe={rec_wx.get('soe_emp_rate')} it={rec_wx.get('it_tech_ind_rate')}", flush=True)
            save_ckpt()

    final_rows = save_ckpt()
    df = pd.DataFrame(final_rows)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)
    print(f"\n[WeChat & NCSS Official Harvest BATCH DONE in {time.time()-t0:.1f}s] +{added} new records, +{upgraded} upgraded/enriched -> Total {df['uni_name_cn'].nunique()} unis / {len(df)} reports!", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
