#!/usr/bin/env python3
"""
campaign_ac2_edu_outbound_wechat_harvester.py
=============================================
Campaign AC2: Official University `.edu.cn` -> Outbound `mp.weixin.qq.com` WeChat Report Harvester!

Why this is a massive untapped cloud goldmine:
  - Previous `.edu.cn` crawlers restricted links to `root_dom` (same-domain only), systematically
    skipping official `mp.weixin.qq.com/s/...` employment quality report links embedded on
    university `xxgk` / `jy` / `career` / `job` / `admission` portals (e.g., Tongji 2025,
    ShanghaiTech 2025).
  - Live cloud probes confirmed `mp.weixin.qq.com/s/...` returns `HTTP 200` with full body text
    and all embedded `mmbiz.qpic.cn` infographic images cleanly with ZERO CAPTCHA/login bypass.
  - Strict compliance: ZERO CAPTCHA/WAF/login bypass; polite rate-limited WeChat fetching;
    strict university-name + report-keyword verification; assembles large infographic images
    into lossless PDFs for MinerU VLM when headline numbers are inside charts.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import io
import json
import pathlib
import re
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

from campaign_ab6_proven_portal_sibling_year_blitz import SKIP_HOSTS, UA, _derive_parent_seeds
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_ac" / "ac2"
FETCH_JSONL = OUT_DIR / "ac2_wechat_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "ac2_done_unis.txt"
WX_HTML_DIR = OUT_DIR / "wechat_html"
WX_PDF_DIR = OUT_DIR / "wechat_pdfs"

WX_URL_RE = re.compile(r"https?://mp\.weixin\.qq\.com/s(?:/[A-Za-z0-9_-]{8,}|\?[^\s\"'<>]{10,})")

REPORT_KW = (
    "就业质量", "毕业去向", "质量年度报告", "质量报告", "质量年报", "就业报告",
    "就业年度报告", "去哪儿了", "奔向何方", "就业情况", "毕业生去向", "毕业生规模",
    "深造率", "就业工作总结", "就业白皮书", "本科教学质量",
)
NAV_KW = (
    "就业质量", "质量报告", "质量年报", "信息公开", "毕业去向", "就业工作",
    "新闻动态", "通知公告", "就业资讯", "生源信息",
)
BAD_KW = (
    "招聘", "双选会", "宣讲会", "专场", "实习", "简历", "面试", "直播课", "公益课",
    "公务员", "选调生", "三支一扶", "征兵", "入伍", "问卷", "调研通知", "调查通知",
    "编制工作", "招标", "采购", "中标", "成交公告", "比选", "企业年报", "企业参与",
    "部门预算", "部门决算", "招生章程", "考研辅导", "违约", "心理", "奖学金",
)

# Global rate-limiter for mp.weixin.qq.com (keep polite human-like pace!)
_WX_LOCK = threading.Lock()
_WX_LAST_TS = 0.0
_WX_SEEN_URLS: set[str] = set()
_WX_BLOCKED_STREAK = 0


def _short_uni_tokens(uni: str) -> list[str]:
    toks = [uni]
    clean = re.sub(r"（.*?）|\(.*?\)", "", uni)
    if clean and clean != uni:
        toks.append(clean)
    # Also common short names for well-known universities
    if len(clean) >= 4:
        toks.append(clean[:4])
    return list(dict.fromkeys(toks))


def _extract_wx_metrics(text: str, yr_hint: int) -> tuple[dict[str, Any], str]:
    m: dict[str, Any] = {}
    snips: list[str] = []

    # 1. dest_rate
    for pat in (
        r"(?:总体|整体|全校|应届|本科)?(?:初次|年终)?(?:毕业)?(?:去向)?落实率(?:为|达|达到|约|保持在|稳定在)?\s*[:：]?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:总体|整体|全校|应届|本科)?(?:初次|年终)?就业率(?:为|达|达到|约)?\s*[:：]?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
    ):
        mm = re.search(pat, text)
        if mm:
            v = float(mm.group(1))
            if 35.0 <= v <= 100.0:
                ctx = text[max(0, mm.start() - 35): min(len(text), mm.end() + 35)]
                # Skip obvious non-headline snippets like 专业就业率100% or 超过95%
                if not any(bad in ctx for bad in ("专业", "学院", "超过", "以上", "不低于", "硕士", "博士", "研究生", "困难")):
                    m["dest_rate"] = round(v / 100.0, 6)
                    snips.append(" ".join(ctx.split()))
                    break

    # 2. further_study_rate
    mf = re.search(r"(?:本科(?:生|毕业生)?)?(?:总体|境内外)?深造率(?:再创新高[，,]?)?(?:为|达|达到|约)?\s*[:：]?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", text)
    if mf:
        v = float(mf.group(1))
        if 1.0 <= v <= 99.0:
            m["further_study_rate"] = round(v / 100.0, 6)
            ctx = text[max(0, mf.start() - 25): min(len(text), mf.end() + 25)]
            snips.append(" ".join(ctx.split()))

    # 3. total_graduates
    mg = re.search(r"毕业生(?:总人数|总数|规模)?(?:共计|共有|共|为)?\s*(\d[\d,]{2,5})\s*(?:名|人)", text)
    if not mg:
        mg = re.search(r"(?:共|共计)\s*(\d[\d,]{2,5})\s*(?:名|人)毕业生", text)
    if mg:
        g = int(mg.group(1).replace(",", ""))
        if 100 <= g <= 50000:
            m["total_graduates"] = g

    return m, " | ".join(snips[:2])


def _fetch_wechat_article(
    wx_url: str,
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    referrer_edu_url: str,
    hint: str,
    missing_yrs: set[int],
    t1_dest: set[tuple[str, int]],
) -> dict[str, Any] | None:
    global _WX_LAST_TS, _WX_BLOCKED_STREAK

    # Normalize URL (strip trailing punctuation / fragments / reject JS template garbage)
    wx_url = wx_url.replace("&amp;", "&").split("#")[0].rstrip(".,;\"')]>")
    if any(bad in wx_url for bad in ("${", "\\x26", "{{", "}}", "undefined")):
        return None
    if "/s/" in wx_url and "?" in wx_url:
        wx_url = wx_url.split("?")[0]
    with _WX_LOCK:
        if wx_url in _WX_SEEN_URLS or _WX_BLOCKED_STREAK >= 5:
            return None
        _WX_SEEN_URLS.add(wx_url)
        wait = 0.55 - (time.time() - _WX_LAST_TS)
        if wait > 0:
            time.sleep(wait)
        _WX_LAST_TS = time.time()

    sess = requests.Session()
    try:
        r = sess.get(
            wx_url,
            headers={"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"},
            timeout=(10, 20),
            allow_redirects=True,
        )
    except Exception:
        return None
    if r.status_code != 200 or not r.text:
        return None

    html = r.text
    if any(k in html for k in ("环境异常", "去验证", "wappoc_appmsgcaptcha", "antispider")):
        with _WX_LOCK:
            _WX_BLOCKED_STREAK += 1
        return None
    with _WX_LOCK:
        _WX_BLOCKED_STREAK = 0

    soup = BeautifulSoup(html, "html.parser")
    title = (soup.find(id="activity-name").get_text(" ", strip=True) if soup.find(id="activity-name") else "")
    account = (soup.find(id="js_name").get_text(" ", strip=True) if soup.find(id="js_name") else "")
    body_el = soup.find(id="js_content")
    body_txt = body_el.get_text(" ", strip=True) if body_el else ""
    full_blob = f"{title} {account} {body_txt}"

    # Strict authenticity filter: must NOT be recruitment/survey notice, MUST be a quality/employment report!
    if any(b in title for b in BAD_KW):
        return None
    if not any(
        k in full_blob
        for k in (
            "就业质量", "毕业去向", "去哪儿", "奔向何方", "初次就业率", "年终就业率",
            "落实率", "深造率", "就业数据", "就业情况", "就业报告", "就业白皮书",
            "本科教学质量报告", "质量年度报告", "质量年报",
        )
    ):
        return None
    # Verify target university appears in title, account, or body
    uni_toks = _short_uni_tokens(uni)
    if not any(tk in full_blob for tk in uni_toks):
        return None

    # Infer cohort year from title first, then body
    yr = _infer_year(title, "") or _infer_year(body_txt[:1000], "") or _infer_year(hint, "") or 0
    if not (2018 <= yr <= 2026):
        return None
    if (uni, yr) in t1_dest:
        return None

    # Archive full HTML snapshot
    h8 = hashlib.sha256(wx_url.encode("utf-8")).hexdigest()[:8]
    raw_bytes = html.encode("utf-8")
    out_html = WX_HTML_DIR / f"{uni}_{yr}_{h8}_wx.html"
    out_html.write_bytes(raw_bytes)

    metrics, snip = _extract_wx_metrics(body_txt, yr)

    # Check if there are infographic images (mmbiz.qpic.cn) when dest_rate is not found in plain text!
    img_pdf_rel = ""
    img_pages = 0
    img_sha = ""
    img_bytes = 0
    if metrics.get("dest_rate") is None and body_el is not None:
        img_urls: list[str] = []
        seen_im: set[str] = set()
        for im in body_el.find_all("img"):
            src = (im.get("data-src") or im.get("src") or "").strip()
            if src.startswith("//"):
                src = "https:" + src
            if not src.startswith("http") or src in seen_im:
                continue
            if "mmbiz.qpic.cn" not in src and "mmbiz.qlogo.cn" not in src:
                continue
            seen_im.add(src)
            img_urls.append(src)
        pil_imgs: list[Image.Image] = []
        seen_md5: set[str] = set()
        for iu in img_urls[:35]:
            try:
                ir = sess.get(iu, headers={"User-Agent": UA, "Referer": "https://mp.weixin.qq.com/"}, timeout=(8, 15))
                if ir.status_code != 200 or len(ir.content) < 12000:
                    continue
                md5 = hashlib.md5(ir.content).hexdigest()
                if md5 in seen_md5:
                    continue
                seen_md5.add(md5)
                img_obj = Image.open(io.BytesIO(ir.content)).convert("RGB")
                if img_obj.width < 400 or img_obj.height < 200:
                    continue
                # Skip tiny square QR codes (~250-430px square)
                if img_obj.width <= 450 and abs(img_obj.width - img_obj.height) < 30:
                    continue
                # Slice ultra-tall WeChat infographics (>2800px) into overlapping 2200px pages for sharp MinerU VLM OCR!
                if img_obj.height > 2800:
                    step = 2050
                    win = 2200
                    y0 = 0
                    while y0 < img_obj.height and len(pil_imgs) < 30:
                        y1 = min(img_obj.height, y0 + win)
                        pil_imgs.append(img_obj.crop((0, y0, img_obj.width, y1)))
                        if y1 >= img_obj.height:
                            break
                        y0 += step
                else:
                    pil_imgs.append(img_obj)
            except Exception:
                continue
        if len(pil_imgs) >= 1:
            out_pdf = WX_PDF_DIR / f"{uni}_{yr}_{h8}_wximgs.pdf"
            pil_imgs[0].save(out_pdf, save_all=True, append_images=pil_imgs[1:], resolution=150.0)
            pbytes = out_pdf.read_bytes()
            img_pdf_rel = str(out_pdf.relative_to(ROOT))
            img_pages = len(pil_imgs)
            img_sha = hashlib.sha256(pbytes).hexdigest()
            img_bytes = len(pbytes)

    status = "wx_text_ok" if metrics.get("dest_rate") is not None else (
        "wx_imgs_pdf" if img_pdf_rel else ("wx_partial_ok" if metrics else "wx_html_only")
    )
    return {
        "uni_name_cn": uni,
        "cohort_year": yr,
        "group": grp,
        "uni_tier": tier,
        "province": prov,
        "source_url": wx_url,
        "referrer_edu_url": referrer_edu_url,
        "wechat_account": account,
        "wechat_title": title,
        "local_archive": img_pdf_rel or str(out_html.relative_to(ROOT)),
        "html_archive": str(out_html.relative_to(ROOT)),
        "sha256": img_sha or hashlib.sha256(raw_bytes).hexdigest(),
        "raw_bytes": img_bytes or len(raw_bytes),
        "img_pages": img_pages,
        "text_chars": len(body_txt),
        "status": status,
        "metrics": metrics,
        "audit_snippet": snip or body_txt[:180],
    }


def _crawl_uni_outbound_wx(
    uni: str,
    grp: str,
    rinfo: dict[str, Any],
    seed_urls: list[str],
    missing_yrs: set[int],
    t1_dest: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    tier = rinfo.get("uni_tier", "Regular_Undergrad" if grp == "UG" else "Vocational")
    prov = rinfo.get("province", "")
    root_dom = (rinfo.get("root_domain") or "").lower().strip()

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    found_wx: set[str] = set()

    def _scan_edu_page(url: str, depth: int, hint_title: str = "") -> None:
        if url in seen_pages or depth > 2 or len(seen_pages) > 14:
            return
        seen_pages.add(url)
        code, raw, _, fu = _http_get(sess, url, timeout=(6, 12))
        if code != 200 or not raw:
            return
        # Direct redirect to mp.weixin.qq.com! (like Tongji 2025!)
        if "mp.weixin.qq.com" in fu.lower():
            if fu not in found_wx:
                found_wx.add(fu)
                rec = _fetch_wechat_article(fu, uni, grp, tier, prov, url, hint_title, missing_yrs, t1_dest)
                if rec:
                    hits.append(rec)
            return
        if raw[:4] == b"%PDF" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")

        soup = BeautifulSoup(html, "html.parser")
        ptitle = (soup.title.get_text(" ", strip=True) if soup.title else "") + " " + hint_title
        page_has_report_ctx = any(k in ptitle for k in REPORT_KW)

        # 1. Check all <a> links for outbound mp.weixin.qq.com OR report articles / navs
        articles: list[tuple[int, str, str]] = []
        navs: list[tuple[str, str]] = []
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            txt = a.get_text(" ", strip=True)
            if not href or href.startswith(("#", "javascript:", "mailto:")):
                continue
            if any(b in txt for b in BAD_KW):
                continue
            full = urllib.parse.urljoin(fu, href)
            low = full.lower()
            if "mp.weixin.qq.com/s" in low:
                if (any(k in txt for k in REPORT_KW) or page_has_report_ctx) and full not in found_wx:
                    found_wx.add(full)
                    rec = _fetch_wechat_article(full, uni, grp, tier, prov, fu, f"{txt} {ptitle}", missing_yrs, t1_dest)
                    if rec:
                        hits.append(rec)
                continue
            if root_dom and root_dom not in urllib.parse.urlparse(full).netloc.lower():
                continue
            if any(low.endswith(e) for e in (".pdf", ".docx", ".doc", ".zip", ".jpg", ".png", ".xls", ".xlsx")):
                continue
            if any(k in txt for k in REPORT_KW):
                yr_l = _infer_year(txt, full) or 0
                if yr_l and (uni, yr_l) in t1_dest:
                    continue
                prio = 5 if yr_l >= 2024 else 2
                articles.append((prio, full, txt))
            elif depth == 0 and any(k in txt for k in NAV_KW) and len(txt) <= 22:
                navs.append((full, txt))

        # 2. Check plain-text / JS-embedded mp.weixin.qq.com/s/... URLs if page is a report article!
        if page_has_report_ctx or depth >= 1:
            for wu in dict.fromkeys(WX_URL_RE.findall(html)):
                if wu not in found_wx:
                    found_wx.add(wu)
                    rec = _fetch_wechat_article(wu, uni, grp, tier, prov, fu, ptitle, missing_yrs, t1_dest)
                    if rec:
                        hits.append(rec)

        articles.sort(key=lambda x: -x[0])
        for _, link, txt in articles[:6]:
            _scan_edu_page(link, depth + 1, txt)
        if depth == 0:
            for link, txt in navs[:3]:
                _scan_edu_page(link, depth + 1, txt)

    for s in seed_urls[:5]:
        _scan_edu_page(s, 0)
    return hits


def main() -> None:
    t0 = time.time()
    for d in (OUT_DIR, WX_HTML_DIR, WX_PDF_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}

    done_unis: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_unis = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    # Build proven portal seeds + career/xxgk subdomains
    proven_urls: dict[str, list[str]] = {}
    for r in panel:
        u = r["uni_name_cn"]
        if u not in reg_map:
            continue
        if is_t1(r.get("extraction_method", "")):
            src = (r.get("source_url") or "").strip()
            if src.startswith("http") and "tech.net.cn" not in src.lower() and "mp.weixin.qq.com" not in src.lower():
                proven_urls.setdefault(u, []).append(src)

    tasks: list[tuple[int, str, str, dict, list[str], set[int]]] = []
    for u, rinfo in reg_map.items():
        if u in done_unis:
            continue
        dom = (rinfo.get("root_domain") or "").lower().strip()
        if any(sh in dom for sh in SKIP_HOSTS):
            continue
        grp = "UG" if rinfo.get("level") == "本科" else "VOC"
        miss = {y for y in range(2018, 2027) if (u, y) not in t1_dest}
        miss_recent = {y for y in (2024, 2025, 2026) if y in miss}
        if not miss_recent and len(miss) < 2:
            continue

        seeds = _derive_parent_seeds(proven_urls.get(u, []))
        # Also add career/xxgk roots for Elite-141 and Regular UG missing 2024-2026
        tags = str(rinfo.get("double_first_class_tags", ""))
        is_elite = any(k in tags for k in ("985", "211", "双一流"))
        if dom and (is_elite or (grp == "UG" and miss_recent)):
            for sub in (f"https://xxgk.{dom}/", f"https://jy.{dom}/", f"https://career.{dom}/", f"https://job.{dom}/"):
                if sub not in seeds:
                    seeds.append(sub)
        if not seeds:
            continue

        prio = (0 if is_elite else (1 if grp == "UG" else 2)) * 100 - len(miss_recent) * 10
        tasks.append((prio, u, grp, rinfo, seeds[:5], miss))

    tasks.sort(key=lambda x: x[0])
    # Focus on top 600 highest-yield universities (all ~136 reachable Elite-141 + top ~400 UG + top ~64 VOC)
    tasks = tasks[:600]
    print(f"[AC2 .EDU.CN -> WECHAT HARVESTER] Scanning {len(tasks)} university portals...", flush=True)

    lock = threading.Lock()
    stats: Counter[str] = Counter()
    done_cnt = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        futs = {ex.submit(_crawl_uni_outbound_wx, u, grp, rinfo, seeds, miss, t1_dest): u for _, u, grp, rinfo, seeds, miss in tasks}
        for f in concurrent.futures.as_completed(futs):
            u = futs[f]
            try:
                recs = f.result()
            except Exception:
                recs = []
            with lock:
                done_cnt += 1
                with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
                    fd.write(u + "\n")
                if recs:
                    with FETCH_JSONL.open("a", encoding="utf-8") as fj:
                        for r in recs:
                            fj.write(json.dumps(r, ensure_ascii=False) + "\n")
                            stats[r["status"]] += 1
                            print(
                                f"  [AC2-WX] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | {r['status']} | "
                                f"dest={r['metrics'].get('dest_rate')} fs={r['metrics'].get('further_study_rate')} imgs={r['img_pages']} | "
                                f"{r['wechat_title'][:35]}",
                                flush=True,
                            )
                if done_cnt % 60 == 0 or done_cnt == len(tasks):
                    print(f"  [AC2 PROG] {done_cnt}/{len(tasks)} | elapsed={time.time() - t0:.0f}s | stats={dict(stats)}", flush=True)

    print(f"[AC2 COMPLETE in {time.time() - t0:.1f}s] stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
