#!/usr/bin/env python3
"""
01_local_edu_cn_harvester.py (v1.1)
===================================
在本地（国内网络）直接扫描缺口清单中的高校 `.edu.cn` 官方门户（信息公开/就业网/招生网），
自动下载一手官方 PDF / DOCX / HTML 原件及官网外链的官方微信公众号报告，
生成标准化文件名 `<高校名>_<年份>_<8位hash>.<ext>` 与可追溯清单 `manifest.jsonl`。

v1.1 升级亮点（针对 Mac / Python 3.13 + OpenSSL 3 + 国内高校门户实测优化）：
  1. 默认绕开系统海外代理（trust_env=False），让 `.edu.cn` 走国内直连（可用 --use-proxy 切换）
  2. 内置兼容国内老旧高校 HTTPS 服务器的 TLS Adapter + 自动 HTTP 回退，解决 Python 3.13 SSLError
  3. 导航深度升级至 depth<=4、单校最多 35 页，补齐「公开清单/公开目录/学生事务/教学质量/下载专区」导航词，
     打通哈工大/川大/重大/公安大学等需要点 3 级菜单才能到达的就业质量报告页面
  4. 支持 --reset-done 重新扫描，并打印清晰的逐校访问摘要

用法示例：
  python3 scripts/01_local_edu_cn_harvester.py --batch 1 --only-waf --reset-done
  python3 scripts/01_local_edu_cn_harvester.py --batch 1
  python3 scripts/01_local_edu_cn_harvester.py --batch 2 --province 江苏省 --limit 30
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import hashlib
import io
import json
import pathlib
import re
import ssl
import threading
import time
import urllib.parse
from collections import Counter

import requests
import urllib3
from bs4 import BeautifulSoup
from PIL import Image
from requests.adapters import HTTPAdapter

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

KIT_ROOT = pathlib.Path(__file__).resolve().parent.parent
QUEUES_DIR = KIT_ROOT / "queues"
OUT_ROOT = KIT_ROOT / "offline_output"

BATCH_FILES = {
    "1": QUEUES_DIR / "batch1_waf8_and_elite141_2024_2025.csv",
    "2": QUEUES_DIR / "batch2_undergrad_zerot1_and_2024_2025.csv",
    "3": QUEUES_DIR / "batch3_vocational_zerot1_and_2024_2025.csv",
}

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

REPORT_KW = (
    "就业质量", "毕业去向", "质量年度报告", "质量报告", "质量年报", "就业报告",
    "就业年度报告", "去哪儿了", "奔向何方", "就业数据", "毕业生去向", "就业率",
    "本科教学质量", "高等职业教育质量", "就业流向", "毕业生规模",
)
NAV_KW = (
    "就业质量", "质量报告", "质量年报", "年度报告", "信息公开", "公开清单", "公开目录", "公开事项",
    "毕业去向", "就业工作", "教学质量", "本科教学", "学生事务", "学生工作", "就业信息", "就业数据",
    "下载专区", "资料下载", "常用下载", "新闻动态", "通知公告", "就业概况", "就业流向",
    "招生就业", "毕业生", "就业指导", "质量监控",
)
BAD_KW = (
    "招聘", "双选会", "宣讲会", "专场", "实习", "简历", "面试", "直播课", "公益课",
    "公务员", "选调生", "三支一扶", "征兵", "入伍", "问卷", "调研通知", "调查通知",
    "编制工作", "招标", "采购", "中标", "成交公告", "比选", "部门预算", "部门决算",
    "招生章程", "招生简章", "报考指南", "录取分数", "信息公开工作年度报告", "信息公开年度报告",
    "研究生教育", "考研辅导", "违约", "心理", "奖学金", "学籍", "处罚", "申诉",
)

WX_URL_RE = re.compile(r"https?://mp\.weixin\.qq\.com/s(?:/[A-Za-z0-9_-]{8,}|\?[^\s\"'<>]{10,})")
YEAR_RE = re.compile(r"(201[89]|202[0-6])\s*(?:届|年(?:度)?)")

_WX_LOCK = threading.Lock()
_WX_LAST_TS = 0.0
_WX_BLOCKED_STREAK = 0


class LegacyTLSAdapter(HTTPAdapter):
    """Allow connecting to legacy TLS ciphers on older Chinese .edu.cn servers under OpenSSL 3."""

    def init_poolmanager(self, *args, **kwargs):
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
        except Exception:
            pass
        try:
            ctx.options |= getattr(ssl, "OP_LEGACY_SERVER_CONNECT", 0x4)
        except Exception:
            pass
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)


def _make_session(use_proxy: bool = False) -> requests.Session:
    sess = requests.Session()
    sess.trust_env = use_proxy
    sess.headers.update({"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"})
    adapter = LegacyTLSAdapter(pool_connections=16, pool_maxsize=16)
    sess.mount("https://", adapter)
    sess.mount("http://", adapter)
    return sess


def _infer_year(text: str, url: str = "") -> int:
    for blob in (text or "", urllib.parse.unquote(url or "")):
        m2 = re.search(r"20(1[7-9]|2[0-5])\s*[-—–~至]\s*20(1[89]|2[0-6])", blob)
        if m2:
            return int("20" + m2.group(2))
        m1 = YEAR_RE.search(blob)
        if m1:
            return int(m1.group(1))
    return 0


def _safe_name(s: str) -> str:
    return re.sub(r'[\\/:*?"<>|\s]+', "", s).strip()


def _http_get(
    sess: requests.Session,
    url: str,
    timeout=(6, 15),
    max_bytes: int = 55_000_000,
    max_sec: float = 28.0,
    deadline: float | None = None,
):
    cands = (url, url.replace("https://", "http://", 1)) if url.startswith("https://") else (url,)
    for cand in cands:
        now = time.time()
        if deadline is not None and now >= deadline:
            return 0, b"", "", url
        req_dl = min(now + max_sec, deadline) if deadline is not None else (now + max_sec)
        try:
            with sess.get(cand, timeout=timeout, verify=False, allow_redirects=True, stream=True) as r:
                ct = (r.headers.get("content-type") or "").lower()
                if r.status_code in (403, 412):
                    return r.status_code, b"", ct, r.url
                if r.status_code != 200:
                    continue
                cl = r.headers.get("content-length")
                if cl and cl.isdigit() and int(cl) > max_bytes:
                    return 0, b"", ct, r.url
                chunks: list[bytes] = []
                total = 0
                aborted = False
                for chunk in r.iter_content(chunk_size=65536):
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > max_bytes or time.time() > req_dl:
                        aborted = True
                        break
                    chunks.append(chunk)
                if not aborted and total > 0:
                    return r.status_code, b"".join(chunks), ct, r.url
        except Exception:
            continue
    return 0, b"", "", url


def _save_wechat_article(
    wx_url: str,
    uni: str,
    referrer_url: str,
    hint: str,
    target_years: set[int],
    files_dir: pathlib.Path,
    use_proxy: bool = False,
) -> dict | None:
    global _WX_LAST_TS, _WX_BLOCKED_STREAK
    wx_url = wx_url.replace("&amp;", "&").split("#")[0].rstrip(".,;\"')]>")
    if any(b in wx_url for b in ("${", "\\x26", "{{", "undefined")):
        return None
    if "/s/" in wx_url and "?" in wx_url:
        wx_url = wx_url.split("?")[0]

    with _WX_LOCK:
        if _WX_BLOCKED_STREAK >= 5:
            return None
        wait = 0.60 - (time.time() - _WX_LAST_TS)
        if wait > 0:
            time.sleep(wait)
        _WX_LAST_TS = time.time()

    sess = _make_session(use_proxy=use_proxy)
    code, raw, _, fu = _http_get(sess, wx_url, timeout=(10, 20))
    if code != 200 or not raw:
        return None
    html = raw.decode("utf-8", errors="ignore")
    if any(k in html for k in ("环境异常", "去验证", "wappoc_appmsgcaptcha", "antispider")):
        with _WX_LOCK:
            _WX_BLOCKED_STREAK += 1
        return None
    with _WX_LOCK:
        _WX_BLOCKED_STREAK = 0

    soup = BeautifulSoup(html, "html.parser")
    title = soup.find(id="activity-name").get_text(" ", strip=True) if soup.find(id="activity-name") else ""
    account = soup.find(id="js_name").get_text(" ", strip=True) if soup.find(id="js_name") else ""
    body_el = soup.find(id="js_content")
    body_txt = body_el.get_text(" ", strip=True) if body_el else ""
    blob = f"{title} {account} {body_txt}"

    if any(b in title for b in BAD_KW):
        return None
    if not any(k in blob for k in REPORT_KW) and not any(k in blob for k in ("落实率", "就业率", "深造率", "去哪儿")):
        return None
    clean_u = re.sub(r"（.*?）|\(.*?\)", "", uni)
    if uni not in blob and clean_u not in blob and (len(clean_u) < 4 or clean_u[:4] not in blob):
        return None

    yr = _infer_year(title) or _infer_year(body_txt[:1000]) or _infer_year(hint)
    if yr not in target_years:
        return None

    h8 = hashlib.sha256(wx_url.encode("utf-8")).hexdigest()[:8]
    u_safe = _safe_name(uni)
    html_name = f"{u_safe}_{yr}_{h8}_wx.html"
    (files_dir / html_name).write_bytes(raw)

    pdf_name = ""
    pdf_sha = ""
    pdf_bytes = 0
    if body_el is not None:
        pil_imgs: list[Image.Image] = []
        seen_md5: set[str] = set()
        for im in body_el.find_all("img")[:35]:
            src = (im.get("data-src") or im.get("src") or "").strip()
            if src.startswith("//"):
                src = "https:" + src
            if not src.startswith("http") or ("mmbiz.qpic.cn" not in src and "mmbiz.qlogo.cn" not in src):
                continue
            try:
                ir = sess.get(src, headers={"Referer": "https://mp.weixin.qq.com/"}, timeout=(8, 15))
                if ir.status_code != 200 or len(ir.content) < 12000:
                    continue
                md5 = hashlib.md5(ir.content).hexdigest()
                if md5 in seen_md5:
                    continue
                seen_md5.add(md5)
                im_obj = Image.open(io.BytesIO(ir.content)).convert("RGB")
                if im_obj.width < 400 or im_obj.height < 200:
                    continue
                if im_obj.width <= 450 and abs(im_obj.width - im_obj.height) < 30:
                    continue
                if im_obj.height > 2800:
                    y0 = 0
                    while y0 < im_obj.height and len(pil_imgs) < 30:
                        y1 = min(im_obj.height, y0 + 2200)
                        pil_imgs.append(im_obj.crop((0, y0, im_obj.width, y1)))
                        if y1 >= im_obj.height:
                            break
                        y0 += 2050
                else:
                    pil_imgs.append(im_obj)
            except Exception:
                continue
        if pil_imgs:
            pdf_name = f"{u_safe}_{yr}_{h8}_wximgs.pdf"
            pdf_path = files_dir / pdf_name
            pil_imgs[0].save(pdf_path, save_all=True, append_images=pil_imgs[1:], resolution=150.0)
            pb = pdf_path.read_bytes()
            pdf_sha = hashlib.sha256(pb).hexdigest()
            pdf_bytes = len(pb)

    return {
        "uni_name_cn": uni,
        "cohort_year": yr,
        "source_type": "wechat_official",
        "source_url": wx_url,
        "referrer_edu_url": referrer_url,
        "wechat_account": account,
        "wechat_title": title,
        "local_file": pdf_name or html_name,
        "html_file": html_name,
        "sha256": pdf_sha or hashlib.sha256(raw).hexdigest(),
        "raw_bytes": pdf_bytes or len(raw),
    }


def crawl_one_uni(
    row: dict,
    files_dir: pathlib.Path,
    use_proxy: bool = False,
    max_uni_sec: float = 90.0,
) -> tuple[list[dict], dict]:
    uni = row["uni_name_cn"]
    deadline = time.time() + max_uni_sec
    raw_dom = (row.get("root_domain") or "").lower().strip()
    root_dom = raw_dom
    is_indep_college = ("大学" in uni and uni.endswith("学院")) or ("学院" in uni and len(raw_dom.split(".")) > 3)
    if root_dom.endswith(".edu.cn") and not is_indep_college:
        parts = root_dom.split(".")
        if len(parts) > 3:
            root_dom = ".".join(parts[-3:])
    miss_raw = row.get("missing_years_2018_2025") or row.get("missing_2024_2025") or "2024,2025"
    target_years = {int(x) for x in miss_raw.split(",") if x.strip().isdigit()} | {2025, 2026}
    raw_seeds = [s.strip() for s in (row.get("seed_edu_urls") or "").split("|") if s.strip().startswith("http")]
    seeds: list[str] = []
    for s in raw_seeds:
        low_s = s.lower()
        if any(bad in low_s for bad in ("/_upload/article/files/", "/assets/userfiles/", "/system/_content/")):
            p = urllib.parse.urlparse(s)
            s = f"{p.scheme}://{p.netloc}/"
        if s not in seeds:
            seeds.append(s)
    if root_dom and root_dom.endswith(".edu.cn") and len(root_dom.split(".")) == 3:
        for sub in ("xxgk", "jy", "job", "career", "www"):
            cand = f"https://{sub}.{root_dom}/"
            if cand not in seeds:
                seeds.append(cand)
    if not seeds:
        return [], {"visited": 0, "ok200": 0, "codes": {}}
    seed_hosts = {urllib.parse.urlparse(s).netloc.lower() for s in seeds if s}

    sess = _make_session(use_proxy=use_proxy)
    hits: list[dict] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    seen_wx: set[str] = set()
    code_counter: Counter[int] = Counter()
    u_safe = _safe_name(uni)

    def _save_binary(url: str, raw: bytes, ext: str, yr_hint: int, title_hint: str) -> None:
        if len(raw) < 4000 or len(raw) > 150_000_000:
            return
        if ext == "pdf" and raw[:4] != b"%PDF":
            return
        sha = hashlib.sha256(raw).hexdigest()
        if sha in seen_files:
            return
        seen_files.add(sha)
        # Reject explicit pre-2018 historical reports (2010-2017) unless a 2018-2026 year is present
        if re.search(r"201[0-7]", title_hint) and not re.search(r"20(?:1[89]|2[0-6])", title_hint):
            return
        yr = yr_hint or _infer_year(title_hint, url)
        if yr == 0:
            if any(k in title_hint for k in ("就业质量", "毕业去向", "就业报告", "质量年度报告")):
                yr = 2025
            else:
                return
        if yr not in target_years:
            return
        fname = f"{u_safe}_{yr}_{sha[:8]}.{ext}"
        (files_dir / fname).write_bytes(raw)
        hits.append({
            "uni_name_cn": uni,
            "cohort_year": yr,
            "source_type": f"edu_{ext}",
            "source_url": url,
            "title_hint": title_hint[:100],
            "local_file": fname,
            "sha256": sha,
            "raw_bytes": len(raw),
        })

    def _scan(url: str, depth: int, hint: str = "") -> None:
        if time.time() >= deadline or url in seen_pages or depth > 4 or len(seen_pages) > 55:
            return
        seen_pages.add(url)
        code, raw, ct, fu = _http_get(sess, url, timeout=(6, 15), max_sec=20.0, deadline=deadline)
        code_counter[code] += 1
        if code != 200 or not raw:
            return
        if "mp.weixin.qq.com" in fu.lower():
            if fu not in seen_wx and time.time() < deadline:
                seen_wx.add(fu)
                rec = _save_wechat_article(fu, uni, url, hint, target_years, files_dir, use_proxy=use_proxy)
                if rec:
                    hits.append(rec)
            return
        if raw[:4] == b"%PDF" or "application/pdf" in ct:
            _save_binary(fu, raw, "pdf", _infer_year(hint, fu), hint)
            return
        if raw[:4] == b"PK\x03\x04" and (".docx" in fu.lower() or "wordprocessingml" in ct):
            _save_binary(fu, raw, "docx", _infer_year(hint, fu), hint)
            return

        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        ptitle = (soup.title.get_text(" ", strip=True) if soup.title else "") + " " + hint
        page_is_report = any(k in ptitle for k in REPORT_KW)

        body_txt = soup.get_text(" ", strip=True)
        yr_page = _infer_year(ptitle, fu)
        if page_is_report and yr_page in target_years and any(k in body_txt for k in ("落实率", "就业率", "深造率")):
            sha = hashlib.sha256(raw).hexdigest()
            if sha not in seen_files:
                seen_files.add(sha)
                fname = f"{u_safe}_{yr_page}_{sha[:8]}.html"
                (files_dir / fname).write_bytes(raw)
                hits.append({
                    "uni_name_cn": uni,
                    "cohort_year": yr_page,
                    "source_type": "edu_html",
                    "source_url": fu,
                    "title_hint": ptitle[:100],
                    "local_file": fname,
                    "sha256": sha,
                    "raw_bytes": len(raw),
                })

        for ifr in soup.find_all(["iframe", "embed", "object"], src=True):
            if time.time() >= deadline:
                break
            isrc = urllib.parse.urljoin(fu, ifr["src"].strip())
            m_pdf = re.search(r"[?&]file=([^&]+\.pdf)", isrc, re.I)
            if m_pdf:
                pdf_u = urllib.parse.urljoin(fu, urllib.parse.unquote(m_pdf.group(1)))
                c2, r2, _, f2 = _http_get(sess, pdf_u, timeout=(8, 20), max_sec=35.0, deadline=deadline)
                if c2 == 200 and r2[:4] == b"%PDF":
                    _save_binary(f2, r2, "pdf", yr_page or _infer_year(ptitle, f2), ptitle)

        if page_is_report:
            for pdf_rel in list(dict.fromkeys(re.findall(r'["\']([^"\']+?\.pdf(?:\?[^"\']*)?)["\']', html, re.I)))[:8]:
                if time.time() >= deadline:
                    break
                pdf_u = urllib.parse.urljoin(fu, pdf_rel)
                c2, r2, _, f2 = _http_get(sess, pdf_u, timeout=(8, 20), max_sec=35.0, deadline=deadline)
                if c2 == 200 and r2[:4] == b"%PDF":
                    _save_binary(f2, r2, "pdf", yr_page or _infer_year(ptitle, f2), ptitle)

        articles: list[tuple[int, str, str]] = []
        navs: list[tuple[int, str, str]] = []
        for a in soup.find_all("a", href=True):
            if time.time() >= deadline:
                break
            href = (a.get("href") or "").strip()
            atext = a.get_text(" ", strip=True)
            atitle = (a.get("title") or "").strip()
            txt = f"{atext} {atitle}".strip() if (atitle and atitle not in atext) else atext
            if not href or href.startswith(("#", "javascript:", "mailto:")):
                continue
            if any(b in txt for b in BAD_KW):
                continue
            full = urllib.parse.urljoin(fu, href)
            low = full.lower()
            if "mp.weixin.qq.com/s" in low:
                if (any(k in txt for k in REPORT_KW) or page_is_report) and full not in seen_wx:
                    seen_wx.add(full)
                    rec = _save_wechat_article(full, uni, fu, f"{txt} {ptitle}", target_years, files_dir, use_proxy=use_proxy)
                    if rec:
                        hits.append(rec)
                continue
            link_host = urllib.parse.urlparse(full).netloc.lower()
            if root_dom and (root_dom not in link_host) and (link_host not in seed_hosts):
                continue
            if any(low.endswith(ext) for ext in (".pdf", ".docx")) or "download.jsp" in low or "downloadattach" in low:
                if any(k in txt for k in REPORT_KW) or page_is_report or _infer_year(txt, full) in target_years:
                    c2, r2, _, f2 = _http_get(sess, full, timeout=(8, 20), max_sec=35.0, deadline=deadline)
                    if c2 == 200 and r2[:4] == b"%PDF":
                        _save_binary(f2, r2, "pdf", _infer_year(txt, f2) or yr_page, f"{txt} {ptitle}")
                    elif c2 == 200 and r2[:4] == b"PK\x03\x04":
                        _save_binary(f2, r2, "docx", _infer_year(txt, f2) or yr_page, f"{txt} {ptitle}")
                continue
            if any(k in txt for k in REPORT_KW):
                yl = _infer_year(txt, full)
                prio = 20 if yl in (2024, 2025, 2026) else (12 if yl in target_years else 6)
                articles.append((prio, full, txt))
            elif depth <= 2 and any(k in txt for k in NAV_KW) and len(txt) <= 36:
                nprio = 12 if any(k in txt for k in ("就业", "清单", "目录", "质量", "毕业")) else 5
                navs.append((nprio, full, txt))

        if (page_is_report or depth >= 1) and time.time() < deadline:
            for wu in list(dict.fromkeys(WX_URL_RE.findall(html))):
                if time.time() >= deadline:
                    break
                if wu not in seen_wx:
                    seen_wx.add(wu)
                    rec = _save_wechat_article(wu, uni, fu, ptitle, target_years, files_dir, use_proxy=use_proxy)
                    if rec:
                        hits.append(rec)

        articles.sort(key=lambda x: -x[0])
        for _, link, txt in articles[:12]:
            if time.time() >= deadline:
                break
            _scan(link, depth + 1, txt)
        if depth <= 2 and time.time() < deadline:
            navs.sort(key=lambda x: -x[0])
            for _, link, txt in navs[:8]:
                if time.time() >= deadline:
                    break
                _scan(link, depth + 1, txt)

    for s in seeds[:6]:
        if time.time() >= deadline:
            break
        _scan(s, 0)
    return hits, {"visited": len(seen_pages), "ok200": code_counter.get(200, 0), "codes": dict(code_counter)}


def main() -> int:
    ap = argparse.ArgumentParser(description="本地国内 IP 高校官网一手报告与外链公众号采集器 (v1.6)")
    ap.add_argument("--batch", choices=["1", "2", "3"], default="1", help="选择缺口批次 (1=WAF+双一流, 2=普通本科, 3=高职)")
    ap.add_argument("--only-waf", action="store_true", help="仅采集 8 所海外 WAF 拦截高校")
    ap.add_argument("--province", default="", help="按省份筛选（如 江苏省 / 北京市）")
    ap.add_argument("--limit", type=int, default=0, help="最多扫描高校数（0=不限）")
    ap.add_argument("--workers", type=int, default=10, help="并发线程数（默认 10）")
    ap.add_argument("--max-uni-sec", type=int, default=90, help="单校最长扫描秒数（默认 90s，防止卡死）")
    ap.add_argument("--use-proxy", action="store_true", help="使用系统代理（默认绕开海外代理走国内直连）")
    ap.add_argument("--reset-done", action="store_true", help="清空断点记录，重新扫描本次目标高校")
    args = ap.parse_args()

    qfile = BATCH_FILES[args.batch]
    if not qfile.exists():
        print(f"[ERR] 找不到队列文件: {qfile}")
        return 1

    out_dir = OUT_ROOT / f"batch{args.batch}"
    files_dir = out_dir / "files"
    files_dir.mkdir(parents=True, exist_ok=True)
    manifest_f = out_dir / "manifest.jsonl"
    done_f = out_dir / "done_unis.txt"

    if args.reset_done and done_f.exists():
        done_f.unlink()

    done_unis = set()
    if done_f.exists():
        done_unis = {ln.strip() for ln in done_f.read_text(encoding="utf-8").splitlines() if ln.strip()}

    rows = list(csv.DictReader(qfile.open(encoding="utf-8-sig")))
    if args.only_waf:
        rows = [r for r in rows if r.get("is_waf_china_ip") == "1"]
    if args.province:
        rows = [r for r in rows if args.province in (r.get("province") or "")]
    rows = [r for r in rows if r["uni_name_cn"] not in done_unis]
    if args.limit > 0:
        rows = rows[: args.limit]

    print(
        f"[LOCAL HARVESTER v1.6] batch={args.batch} | targets={len(rows)} | "
        f"direct_china_ip={not args.use_proxy} | max_uni_sec={args.max_uni_sec}s | out={out_dir}",
        flush=True,
    )
    if not rows:
        print("[DONE] 该批次所有高校均已扫描完成！直接运行: python3 scripts/03_pack_for_cloud_upload.py")
        return 0

    t0 = time.time()
    stats: Counter[str] = Counter()
    done_cnt = 0

    ex = concurrent.futures.ThreadPoolExecutor(max_workers=args.workers)
    futs = {
        ex.submit(crawl_one_uni, r, files_dir, args.use_proxy, float(args.max_uni_sec)): r["uni_name_cn"]
        for r in rows
    }
    pending = set(futs.keys())
    try:
        while pending:
            done_set, pending = concurrent.futures.wait(
                pending, timeout=20.0, return_when=concurrent.futures.FIRST_COMPLETED
            )
            if not done_set:
                rem_names = [futs[p] for p in list(pending)[:4]]
                print(
                    f"  [WAIT] done={done_cnt}/{len(rows)} | elapsed={time.time()-t0:.0f}s | "
                    f"in_flight={len(pending)} ({', '.join(rem_names)}...)",
                    flush=True,
                )
                continue
            for f in done_set:
                uni = futs[f]
                try:
                    recs, diag = f.result()
                except Exception as e:
                    print(f"  [WARN] {uni}: {e}", flush=True)
                    recs, diag = [], {"visited": 0, "ok200": 0, "codes": {}}
                done_cnt += 1
                with done_f.open("a", encoding="utf-8") as fd:
                    fd.write(uni + "\n")
                if args.only_waf or recs:
                    print(
                        f"  [SCAN] {uni}: visited={diag['visited']} ok200={diag['ok200']} codes={diag['codes']} -> hits={len(recs)}",
                        flush=True,
                    )
                if recs:
                    with manifest_f.open("a", encoding="utf-8") as fm:
                        for rec in recs:
                            fm.write(json.dumps(rec, ensure_ascii=False) + "\n")
                            stats[rec["source_type"]] += 1
                            print(
                                f"    [HIT] {rec['uni_name_cn']} {rec['cohort_year']} | {rec['source_type']} | "
                                f"{rec['local_file']} ({rec['raw_bytes']//1024} KB)",
                                flush=True,
                            )
                if done_cnt % 5 == 0 or done_cnt == len(rows):
                    print(
                        f"  [PROG] {done_cnt}/{len(rows)} | elapsed={time.time()-t0:.0f}s | hits={dict(stats)}",
                        flush=True,
                    )
    except KeyboardInterrupt:
        print("\n[INTERRUPTED] 已安全保存断点与已抓到的原件，稍后直接重跑同一命令可无缝续传！", flush=True)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    print(f"\n[DONE in {time.time()-t0:.1f}s] hits={dict(stats)} | 下一步运行: python3 scripts/03_pack_for_cloud_upload.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
