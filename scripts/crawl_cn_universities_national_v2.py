#!/usr/bin/env python3
"""
crawl_cn_universities_national_v2.py
====================================
Next-Generation Nationwide Multi-Entry Crawler across ALL 2,715 MOE-registered
Mainland Chinese Higher Education Institutions (`data/cn_master_university_registry.json`).

Key architectural breakthroughs over Waves 1-4:
  1. Official Homepage Auto-Discovery: Fetches each university's MOE-cataloged homepage
     to automatically discover its real `信息公开` (xxgk/xwgk/zwgk) and `就业信息网`
     (jy/job/career/zsjy/scc/jyzx) portals rather than guessing subdomains blindly.
  2. Universal Attachment Extraction: Supports `<a href>`, `<iframe src>`, `<embed src>`,
     VSB `showVsbpdfIframe(...)`, `pdfjs/viewer.html?file=...`, `download.jsp` WITH
     mandatory `Referer` header, `virtual_attach_file.vsb`, and `.docx` XML parsing.
  3. Sharded Checkpointing & Zero-Hang Budgets: Processes in shards of 150 universities,
     writing `config/cn_uni_employment_panel.json`, CSV, Parquet, scanned queue, and
     per-university JSONL audit log after EVERY shard. Hard chunked-read & per-school
     wall-clock deadlines prevent slow hosts from ever stalling progress.
  4. Strict Zero-Bypass Compliance: Never bypasses WAF JS challenges, CAPTCHAs, SSO/CAS
     login redirects, or password-protected PDFs; never fabricates or interpolates metrics.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import hashlib
import io
import json
import os
import re
import ssl
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
ARCHIVE_DIR = ROOT / "data" / "cn_uni_archive"
SCANNED_DIR = ROOT / "data" / "cn_uni_scanned"
ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
SCANNED_DIR.mkdir(parents=True, exist_ok=True)

REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
SCANNED_QUEUE_JSON = ROOT / "data" / "cn_uni_scanned_queue.json"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"
CRAWL_LOG_JSONL = ROOT / "data" / "cn_uni_national_crawl_log.jsonl"

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE

# Keywords for navigation menus and employment report pages
HOME_PORTAL_KW = (
    "信息公开", "校务公开", "党务校务公开", "政务公开",
    "就业信息", "就业网", "就业指导", "招生就业", "招生与就业", "毕业生就业", "就业服务", "就业创业",
)
NAV_KW = (
    "教学质量", "信息公开目录", "公开目录", "事项清单", "公开清单",
    "公开事项", "主动公开", "学生管理", "学生事务", "招生就业",
    "质量报告", "质量年报", "就业信息", "就业质量", "就业服务", "就业工作",
    "学生就业", "毕业就业", "就业创业", "去向落实", "资料下载", "通知公告",
)
BAD_TITLE_KW = (
    "本科教学质量", "本科教育教学", "艺术教育", "信息公开工作", "信息公开年度",
    "财务", "预算", "决算", "收费", "招标", "采购", "体育", "美育", "实验室",
    "双高", "高职教育质量", "高等职业教育质量", "人才培养质量", "质量年度报告",
    "思政", "党史", "招聘会", "宣讲会", "双选会", "实习", "补贴", "选调", "征兵",
    "基层就业政策", "求职创业补贴", "调研通知", "采购公告", "中标", "比选",
)


def safe_fetch(
    url: str,
    referer: str | None = None,
    timeout: int = 7,
    read_budget: float = 16.0,
    max_bytes: int = 50_000_000,
) -> tuple[bytes | None, str, str]:
    headers = {
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/pdf,application/vnd.openxmlformats-officedocument.wordprocessingml.document,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    }
    if referer:
        headers["Referer"] = referer
    req = urllib.request.Request(url, headers=headers)
    try:
        read_deadline = time.time() + read_budget
        with urllib.request.urlopen(req, timeout=timeout, context=CTX) as resp:
            ctype = (resp.headers.get("Content-Type") or "").lower()
            cdisp = (resp.headers.get("Content-Disposition") or "").lower()
            final_url = resp.geturl()
            if any(w in final_url.lower() for w in ["cas/login", "authserver", "webvpn", "sso/login", "ids.xmu", "pass."]):
                return None, ctype, "LOGIN_REDIRECT_SKIPPED"
            chunks: list[bytes] = []
            total = 0
            while total < max_bytes:
                if time.time() > read_deadline:
                    return None, ctype, "READ_DEADLINE_EXCEEDED"
                chunk = resp.read(min(65536, max_bytes - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
            data = b"".join(chunks)
            if len(data) < 200:
                return None, ctype, "TOO_SMALL"
            is_bin = b"%PDF-" in data[:64] or data[:4] == b"PK\x03\x04" or "pdf" in ctype or "pdf" in cdisp
            if not is_bin:
                head = data[:4096].decode("utf-8", errors="ignore").lower()
                if any(w in head for w in [
                    "enter the password", "challenge-platform", "人机验证",
                    "统一身份认证", "请输入验证码", "滑动验证", "访问过于频繁", "安全验证",
                ]):
                    return None, ctype, "WAF_OR_AUTH_SKIPPED"
            return data, ctype + ";" + cdisp, "OK"
    except Exception as exc:
        return None, "", f"ERR:{type(exc).__name__}"


def decode_html(b: bytes) -> str:
    for enc in ("utf-8", "gb18030", "gbk"):
        try:
            return b.decode(enc)
        except Exception:
            continue
    return b.decode("utf-8", errors="ignore")


def extract_year_from_title(title: str) -> int | None:
    m = re.search(r"(201[89]|202[0-6])\s*(?:届|年度|年)", title)
    if m:
        return int(m.group(1))
    m2 = re.search(r"[（(]\s*(201[89]|202[0-6])\s*[)）]", title)
    return int(m2.group(1)) if m2 else None


def extract_year_from_body(text: str) -> int | None:
    head = text[:4500]
    for pat in [
        r"(201[89]|202[0-6])\s*届\s*(?:普通)?(?:高校)?(?:本专科|本科|研究生|高职|专科)?毕业生就业质量",
        r"(201[89]|202[0-6])\s*(?:届|年度|年)\s*毕业生就业质量(?:年度)?报告",
        r"毕业生就业质量(?:年度)?报告[（(]\s*(201[89]|202[0-6])\s*(?:届|年度|年)?\s*[)）]",
        r"《[^》]{0,28}(201[89]|202[0-6])\s*(?:届|年度|年)[^》]{0,18}就业质量[^》]{0,10}》",
        r"(201[89]|202[0-6])\s*届(?:普通)?(?:本科|专科|高职)?毕业生",
    ]:
        m = re.search(pat, head)
        if m:
            return int(m.group(1))
    return None


def is_employment_report_title(title: str) -> bool:
    t = re.sub(r"\s+", "", title)
    if not t:
        return False
    # Allow explicit employment quality report even if "质量年度报告" substring appears inside "毕业生就业质量年度报告"
    if any(k in t for k in ("就业质量", "就业报告", "就业年报", "就业质量年报", "毕业去向分析", "毕业生就业工作情况", "就业白皮书")):
        if any(bad in t for bad in ("外包", "采购", "招标", "中标", "比选", "调研通知", "解读会", "培训会", "意见", "管理办法")):
            return False
        return True
    if any(bad in t for bad in BAD_TITLE_KW):
        return False
    return any(k in t for k in ("就业情况", "就业数据", "毕业去向", "就业率、就业流向", "就业流向"))


def extract_pdf_text(pdf_path: Path) -> tuple[str, bool]:
    """Returns (text, is_encrypted)."""
    try:
        info = subprocess.run(["pdfinfo", str(pdf_path)], capture_output=True, text=True, timeout=12)
        if info.returncode != 0 and "Incorrect password" in (info.stderr or ""):
            return "", True
        if re.search(r"Encrypted:\s*yes", info.stdout or "", re.I):
            r_try = subprocess.run(["pdftotext", "-l", "3", str(pdf_path), "-"], capture_output=True, text=True, timeout=12)
            if r_try.returncode != 0:
                return "", True
        r = subprocess.run(["pdftotext", "-l", "35", str(pdf_path), "-"], capture_output=True, text=True, timeout=22)
        if r.returncode != 0:
            if "Incorrect password" in (r.stderr or ""):
                return "", True
            return "", False
        return r.stdout or "", False
    except Exception:
        return "", False


def extract_docx_text(raw: bytes) -> str:
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            xml_bytes = zf.read("word/document.xml")
        root = ET.fromstring(xml_bytes)
        texts = [el.text for el in root.iter() if el.text]
        return " ".join(texts)
    except Exception:
        return ""


def parse_metrics_v2(text: str, uni_name: str, fallback_title_year: int | None = None) -> dict[str, Any] | None:
    """Audit-hardened parser v2: handles 本科/专科/高职/综合 reports with zero fabrication."""
    compact = re.sub(r"(?<=[\u4e00-\u9fff])\s+(?=[\u4e00-\u9fff])", "", text)
    compact = re.sub(r"(?<=[\u4e00-\u9fff])\s+(?=\d)", "", compact)
    compact = re.sub(r"(?<=\d)\s+(?=[\u4e00-\u9fff%％])", "", compact)
    compact = re.sub(r"\s+", " ", compact)

    head_sample = compact[:3800]
    # Strict wrong-report guards
    wrong_doc_headers = (
        "本科教学质量报告", "本科教育教学质量报告", "本科教学质量年度报告",
        "信息公开工作年度报告", "信息公开年度报告", "艺术教育发展年度报告",
        "高等职业教育质量年度报告", "高等职业教育质量报告", "职业教育质量年度报告",
        "基层就业政策公告", "部门决算", "部门预算", "招生章程",
    )
    if any(w in head_sample for w in wrong_doc_headers) and not any(
        ok in head_sample for ok in ("毕业生就业质量", "就业质量年度报告", "就业质量报告", "就业质量年报", "毕业去向分析报告")
    ):
        return None
    if not any(k in compact[:8000] for k in ("毕业生", "就业质量", "去向落实", "就业率")):
        return None

    yr = extract_year_from_body(compact) or fallback_title_year
    if yr is None or yr < 2018 or yr > 2026:
        return None

    evidence: dict[str, str] = {}

    def first_int(patterns: list[str], lo: int, hi: int, key: str) -> int | None:
        for pat in patterns:
            for m in re.finditer(pat, compact):
                raw_num = m.group(1).replace(",", "").replace("，", "")
                try:
                    val = int(raw_num)
                except Exception:
                    continue
                if lo <= val <= hi:
                    s = max(0, m.start() - 18)
                    e = min(len(compact), m.end() + 20)
                    ctx = compact[s:e]
                    if key == "total_graduates" and any(
                        b in ctx for b in (
                            "留学", "出国", "西部", "选调", "问卷", "回收", "调研",
                            "用人单位", "困难", "少数民族", "在校生", "招生", "生源", "补贴", "签约", "升学",
                        )
                    ):
                        continue
                    evidence[key] = ctx.strip()
                    return val
        return None

    def first_pct(patterns: list[str], lo: float, hi: float, key: str) -> float | None:
        for pat in patterns:
            for m in re.finditer(pat, compact):
                try:
                    val = float(m.group(1))
                except Exception:
                    continue
                if lo <= val <= hi:
                    s = max(0, m.start() - 18)
                    e = min(len(compact), m.end() + 18)
                    ctx = compact[s:e]
                    if key == "dest_rate" and any(b in ctx for b in ("最高", "最低", "学院", "专业", "男生", "女生", "困难")):
                        continue
                    evidence[key] = ctx.strip()
                    return round(val / 100.0, 4)
        return None

    # 1. Total graduates (supports 本科/专科/高职/全校)
    total_grad = first_int([
        r"(?:20\d{2}\s*(?:届|年))?(?:全日制)?(?:普通)?(?:本专科|高职|专科)?毕业生(?:总人数|总数|总计|规模)(?:为|达|达到|共计|共有|共|合计)?\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
        r"(?:我校|学校|全校|学院|本校)(?:20\d{2}\s*(?:届|年))?(?:全日制)?(?:普通)?(?:本专科|高职|专科)?毕业生(?:（[^）]{1,18}）)?(?:共计|共有|共|总计|合计|人数为|为|有)?\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
        r"共有(?:20\d{2}\s*(?:届|年))?(?:全日制)?(?:普通)?(?:本专科|高职|专科)?毕业生\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
        r"(?:20\d{2}\s*(?:届|年))(?:全日制)?(?:普通)?(?:本专科|高职|专科)?毕业生(?:共计|共有|共|人数为|为)\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
        r"(?:20\d{2}\s*(?:届|年))(?:全日制)?(?:普通)?(?:本专科|高职|专科)?毕业生\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 150, 28000, "total_graduates")

    ba_grad = first_int([
        r"本科(?:毕业生|生)(?:共有|共计|共|为)?\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 100, 22000, "ba_graduates")
    ma_grad = first_int([
        r"硕士(?:研究生|毕业生|生)(?:共有|共计|共|为)?\s*([1-9]\d{1,4}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 10, 16000, "ma_graduates")
    phd_grad = first_int([
        r"博士(?:研究生|毕业生|生)(?:共有|共计|共|为)?\s*([1-9]\d{0,3}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 1, 6000, "phd_graduates")

    if total_grad is None and ba_grad and (ma_grad or phd_grad):
        total_grad = ba_grad + (ma_grad or 0) + (phd_grad or 0)
    if total_grad and ba_grad and ba_grad > total_grad:
        ba_grad = None

    # 2. Overall destination / employment rate
    dest_rate = first_pct([
        r"(?:总体|整体|全校|总)(?:初次|年终)?(?:毕业)?去向落实率(?:平均)?(?:为|达到|达|高达|是)?\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:总体|整体|全校|全员)(?:初次|年终)?就业率(?:平均)?(?:为|达到|达|高达|是)?\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:20\d{2}届)?毕业生(?:总体|整体|初次|年终)?(?:毕业)?去向落实率(?:平均)?(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:初次|年终)?毕业去向落实率(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"毕业生(?:初次|年终)?就业率(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:初次|年终)就业率(?:为|达到|达|高达|是)?\s*(\d{2}\.\d{1,2})\s*[%％]",
    ], 60.0, 100.0, "dest_rate")

    # 3. Further study rate
    ba_fs_rate = first_pct([
        r"本科(?:毕业生|生)?(?:总体|整体)?深造率(?:为|达到|达|高达|是)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"本科(?:毕业生|生)?(?:国内)?升学(?:及|与|和)?出国(?:（境）|\(境\))?(?:深造)?(?:率|比例)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"本科(?:毕业生|生)?深造(?:比例|比率)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 1.0, 95.0, "ba_further_study_rate")

    fs_rate = first_pct([
        r"(?<!本科)(?<!本科生)(?<!本科毕业)(?:总体|整体|全校|毕业生)?(?:继续)?深造率(?:为|达到|达|高达|是)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?<!本科)(?<!本科生)(?:国内)?升学(?:及|与|和)?出国(?:（境）|\(境\))?(?:深造)?(?:总)?(?:比例|率)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:专升本|升学)(?:比例|率|占比)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 1.0, 95.0, "further_study_rate")

    # 4. Direct / flexible / SOE
    direct_emp = first_pct([
        r"(?:直接就业|签约就业|协议和合同就业|签就业协议形式就业|单位就业)(?:比例|率|占比)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 5.0, 98.0, "direct_emp_rate")

    flex_emp = first_pct([
        r"灵活就业(?:比例|率|占比)?(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 0.1, 60.0, "flexible_emp_rate")

    soe_rate = first_pct([
        r"国有企业(?:就业)?(?:人数)?(?:占比|比例)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:到|进入)国有企业(?:就业)?(?:的)?(?:比例|占比)?(?:为|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"国有企业\s*(?:[（(]\s*(?:\d{1,5}\s*人\s*[,，、]?\s*)?(?:占|占比)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]\s*[)）])",
        r"国有企业\s+(?:\d{1,5}\s+)?(\d{1,2}\.\d{1,2})\s*[%％]",
    ], 1.0, 85.0, "soe_emp_rate")

    # 5. IT / Software sector (strictly anchored to IT label so multi-item lists never grab prior industry %)
    it_rate = first_pct([
        r"信息传输[、,，/]?软件和信息技术服务业[”\"'）)]?\s*[（(]\s*(?:\d{1,5}\s*人\s*[,，、]?\s*)?(?:占|占比|比例)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]\s*[)）]",
        r"信息传输[、,，/]?软件和信息技术服务业[”\"']?(?:占比|比例|就业比例)(?:为|占|达到|达)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"信息传输[、,，/]?软件和信息技术服务业\s+\d{1,5}\s+(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"信息传输[、,，/]?软件和信息技术服务业\s+(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 0.3, 65.0, "it_tech_ind_rate")

    if total_grad is None and dest_rate is None and ba_fs_rate is None and fs_rate is None and it_rate is None:
        return None

    # Require at least 1 strong employment-report signal so stray news/notices never slip through
    if dest_rate is None and ba_fs_rate is None and fs_rate is None and it_rate is None and soe_rate is None and direct_emp is None:
        # Only total_graduates matched — require explicit "就业质量" in opening text
        if not any(k in compact[:5000] for k in ("就业质量", "去向落实", "就业报告", "就业年报")):
            return None

    pg_share = None
    if total_grad and ba_grad and total_grad > ba_grad:
        pg_share = round((total_grad - ba_grad) / total_grad, 4)

    return {
        "cohort_year": yr,
        "total_graduates": total_grad,
        "ba_graduates": ba_grad,
        "ma_graduates": ma_grad,
        "phd_graduates": phd_grad,
        "pg_grad_share": pg_share,
        "dest_rate": dest_rate,
        "further_study_rate": fs_rate,
        "ba_further_study_rate": ba_fs_rate,
        "direct_emp_rate": direct_emp,
        "flexible_emp_rate": flex_emp,
        "soe_emp_rate": soe_rate,
        "it_tech_ind_rate": it_rate,
        "evidence": evidence,
    }


def extract_links_v2(
    html_text: str, base_url: str, depth: int, is_homepage: bool = False
) -> tuple[list[tuple[str, str]], list[tuple[str, str]], list[tuple[str, str]]]:
    """Returns (attachments[pdf/docx], emp_pages, nav_pages)."""
    soup = BeautifulSoup(html_text, "lxml")
    atts: list[tuple[str, str]] = []
    emp_pages: list[tuple[str, str]] = []
    nav_pages: list[tuple[str, str]] = []
    seen: set[str] = set()

    def add_att(raw_u: str, title: str):
        full = urllib.parse.urljoin(base_url, raw_u.strip())
        if full not in seen and full.startswith("http"):
            seen.add(full)
            atts.append((full, title))

    for a in soup.find_all("a", href=True):
        href = a.get("href", "").strip()
        if not href or href.startswith(("javascript:", "#", "mailto:", "tel:")) or "<" in href or ">" in href:
            continue
        full = urllib.parse.urljoin(base_url, href)
        if full in seen or not full.startswith("http"):
            continue
        title = a.get_text(" ", strip=True) or a.get("title", "").strip() or Path(urllib.parse.urlparse(full).path).name
        low = full.lower()
        t_clean = re.sub(r"\s+", "", title)

        if any(k in low for k in (".pdf", ".docx", "virtual_attach_file", "download.jsp", "downfile.jsp", "downloadfile", "downloadattach")):
            add_att(full, title)
        elif is_employment_report_title(title) or any(k in low for k in ("gxbysjyzl", "bysjyzl", "jyzlndbg", "jyzlbg", "jyzlnb", "tag/jyzlbg", "tag/zlbg")):
            seen.add(full)
            emp_pages.append((full, title))
        elif is_homepage and any(hk in t_clean for hk in HOME_PORTAL_KW) and len(t_clean) <= 18:
            seen.add(full)
            nav_pages.append((full, title))
        elif depth <= 1 and any(nk in t_clean for nk in NAV_KW) and len(t_clean) <= 22 and not any(b in t_clean for b in ("财务", "预算", "决算", "收费", "招标", "采购", "艺术", "体育")):
            seen.add(full)
            nav_pages.append((full, title))

    # MOE 50-item checklist <tr> rows where label is in <td> and link text is generic ("查看"/"详情"/"点击")
    for tr in soup.find_all("tr"):
        row_txt = re.sub(r"\s+", "", tr.get_text(" ", strip=True))
        if 8 <= len(row_txt) <= 180 and any(k in row_txt for k in ("就业质量", "就业报告", "就业年报", "就业率、就业流向")):
            for a in tr.find_all("a", href=True):
                href = a.get("href", "").strip()
                if not href or href.startswith(("javascript:", "#", "mailto:", "tel:")) or "<" in href:
                    continue
                full = urllib.parse.urljoin(base_url, href)
                if full not in seen and full.startswith("http"):
                    seen.add(full)
                    if any(k in full.lower() for k in (".pdf", ".docx", "download.jsp", "virtual_attach_file")):
                        atts.append((full, row_txt[:60]))
                    else:
                        emp_pages.append((full, row_txt[:60]))

    # Extract embedded PDFs from iframes, embeds, VSB showVsbpdfIframe, pdf.js viewer?file=...
    for tag in soup.find_all(["iframe", "embed", "object"]):
        src = (tag.get("src") or tag.get("data") or "").strip()
        if not src:
            continue
        if "file=" in src.lower():
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(src).query)
            for fv in qs.get("file", []):
                add_att(urllib.parse.unquote(fv), Path(fv).name)
        elif any(k in src.lower() for k in (".pdf", "download.jsp", "virtual_attach_file")):
            add_att(src, Path(urllib.parse.urlparse(src).path).name)

    for m in re.finditer(r"""showVsbpdfIframe\s*\(\s*['"]([^'"]+)['"]""", html_text, re.I):
        add_att(m.group(1), Path(m.group(1)).name)
    for m in re.finditer(r"""file=([^&'"\s<>]+?\.pdf)""", html_text, re.I):
        add_att(urllib.parse.unquote(m.group(1)), Path(m.group(1)).name)
    for m in re.finditer(r"""['"]([^'"\s<>]+?\.(?:pdf|docx)(?:\?[^'"\s<>]*)?)['"]""", html_text, re.I):
        raw_u = m.group(1).strip()
        if raw_u.startswith(("http", "/")) or "/" in raw_u:
            add_att(raw_u, Path(urllib.parse.urlparse(raw_u).path).name)

    return atts, emp_pages, nav_pages


def crawl_university_v2(entry: dict[str, Any]) -> dict[str, Any]:
    uni_name = entry["uni_name_cn"]
    tier = entry["uni_tier"]
    province = entry["province"]
    official_url = entry["official_url"]
    root_dom = entry["root_domain"]

    t_start = time.time()
    walk_deadline = t_start + 30.0
    res: dict[str, Any] = {
        "uni_name_cn": uni_name,
        "uni_tier": tier,
        "province": province,
        "root_domain": root_dom,
        "status": "NO_PUBLIC_REPORTS",
        "records": [],
        "scanned_pdfs": [],
        "pages_fetched": 0,
        "waf_or_auth_hits": 0,
    }

    # Candidate attachments: (url, title, guessed_year, referer)
    candidate_atts: list[tuple[str, str, int | None, str | None]] = []
    candidate_htmls: list[tuple[str, str, int | None]] = []
    seen_pages: set[str] = set()
    seen_atts: set[str] = set()

    def add_att(u: str, t: str, y: int | None = None, ref: str | None = None):
        if u not in seen_atts:
            seen_atts.add(u)
            candidate_atts.append((u, t, y or extract_year_from_title(t), ref))

    def walk(url: str, depth: int = 0, referer: str | None = None, is_home: bool = False):
        if url in seen_pages or depth > 4 or len(candidate_atts) >= 7 or time.time() > walk_deadline:
            return
        seen_pages.add(url)
        raw, ctype, st = safe_fetch(url, referer=referer, timeout=6, read_budget=10.0)
        if st in ("LOGIN_REDIRECT_SKIPPED", "WAF_OR_AUTH_SKIPPED"):
            res["waf_or_auth_hits"] += 1
            return
        if st != "OK" or raw is None:
            return
        res["pages_fetched"] += 1
        if b"%PDF-" in raw[:64] or "pdf" in ctype or raw[:4] == b"PK\x03\x04":
            add_att(url, Path(urllib.parse.urlparse(url).path).name, None, referer)
            return

        html = decode_html(raw)
        atts, emp_pages, nav_pages = extract_links_v2(html, url, depth, is_homepage=is_home)
        soup_hdr = BeautifulSoup(html[:12000], "lxml")
        page_title = soup_hdr.title.get_text(" ", strip=True) if soup_hdr.title else ""
        h1_txt = " ".join(h.get_text(" ", strip=True) for h in soup_hdr.find_all(["h1", "h2"])[:3])
        page_year = extract_year_from_title(page_title) or extract_year_from_title(h1_txt)
        low_u = url.lower()
        in_emp = (
            any(k in low_u for k in ("jyzl", "bysjy", "ndbg", "zlnb", "jybg", "gxbys", "zlbg"))
            or is_employment_report_title(page_title)
            or is_employment_report_title(h1_txt)
        )

        for au, at in atts:
            if is_employment_report_title(at) or in_emp or depth >= 2:
                add_att(au, at, extract_year_from_title(at) or page_year, url)
        if in_emp and not atts and not emp_pages:
            candidate_htmls.append((url, html, page_year))

        def emp_score(item: tuple[str, str]) -> tuple[int, int]:
            u2, t2 = item
            y = extract_year_from_title(t2) or 0
            hit = 1 if ("就业质量" in t2 or "就业报告" in t2 or "就业年报" in t2 or "gxbysjyzl" in u2.lower() or "bysjyzl" in u2.lower()) else 0
            return (hit, y)

        emp_pages.sort(key=emp_score, reverse=True)
        for eu, et in emp_pages[:7]:
            if len(candidate_atts) >= 7 or time.time() > walk_deadline:
                break
            y = extract_year_from_title(et)
            if y is not None and (y < 2018 or y > 2026):
                continue
            if depth < 3:
                walk(eu, depth + 1, referer=url)
            else:
                r2, ct2, st2 = safe_fetch(eu, referer=url, timeout=6, read_budget=10.0)
                if st2 != "OK" or r2 is None:
                    continue
                if b"%PDF-" in r2[:64] or "pdf" in ct2 or r2[:4] == b"PK\x03\x04":
                    add_att(eu, et, y, url)
                else:
                    h2 = decode_html(r2)
                    a2, _, _ = extract_links_v2(h2, eu, depth + 1)
                    if a2:
                        for au2, at2 in a2[:3]:
                            add_att(au2, at2 or et, y or extract_year_from_title(at2), eu)
                    else:
                        candidate_htmls.append((eu, h2, y))

        if (is_home or depth <= 1) and len(candidate_atts) < 3 and len(emp_pages) < 2:
            def nav_score(item: tuple[str, str]) -> tuple[int, int, int]:
                _, t2 = item
                return (
                    1 if ("信息公开" in t2 or "校务公开" in t2 or "教学质量" in t2) else 0,
                    1 if ("就业" in t2 or "质量报告" in t2) else 0,
                    1 if ("目录" in t2 or "清单" in t2) else 0,
                )
            nav_pages.sort(key=nav_score, reverse=True)
            limit_n = 4 if is_home else 3
            next_depth = 0 if is_home else (depth + 1)
            for nu, _ in nav_pages[:limit_n]:
                if len(candidate_atts) >= 7 or time.time() > walk_deadline:
                    break
                walk(nu, next_depth, referer=url, is_home=False)

    direct_seeds: list[str] = entry.get("direct_seeds") or []
    max_yrs = 6 if direct_seeds else 4
    if direct_seeds:
        walk_deadline = t_start + 45.0
        for du in direct_seeds:
            if len(candidate_atts) >= 10 or time.time() > walk_deadline:
                break
            walk(du, 0, is_home=False)

    # Phase A: Try official xxgk subdomains first (https + http fallback)
    fast_seeds = [] if direct_seeds else [
        f"https://xxgk.{root_dom}/",
        f"http://xxgk.{root_dom}/",
        f"https://info.{root_dom}/",
        f"https://gk.{root_dom}/",
        f"https://gongkai.{root_dom}/",
    ]
    for su in fast_seeds:
        if len(candidate_atts) >= 4 or time.time() > walk_deadline:
            break
        walk(su, 0, is_home=False)

    # Phase B: Official homepage auto-discovery (discovers real xxgk & career portal links!)
    if not direct_seeds and len(candidate_atts) < 2 and time.time() < walk_deadline:
        home_urls = [official_url]
        if official_url.startswith("http://"):
            home_urls.insert(0, official_url.replace("http://", "https://", 1))
        for hu in home_urls:
            before = res["pages_fetched"]
            walk(hu, 0, is_home=True)
            if res["pages_fetched"] > before and (len(candidate_atts) >= 2 or len(seen_pages) > before + 1):
                break

    # Phase C: Standard Chinese career center endpoints (云就业 / 91job / 就业信息网)
    if not direct_seeds and len(candidate_atts) < 2 and time.time() < walk_deadline:
        for cu in (
            f"https://jy.{root_dom}/news/index/tag/jyzlbg",
            f"https://job.{root_dom}/news/index/tag/jyzlbg",
            f"https://career.{root_dom}/news/index/tag/jyzlbg",
            f"https://jy.{root_dom}/",
            f"https://job.{root_dom}/",
        ):
            if len(candidate_atts) >= 4 or time.time() > walk_deadline:
                break
            walk(cu, 1, is_home=False)

    # Download & extract attachments
    candidate_atts.sort(key=lambda x: x[2] or 0, reverse=True)
    by_year: dict[int, dict[str, Any]] = {}
    scanned_added = 0
    att_deadline = time.time() + (40.0 if direct_seeds else 26.0)

    for au, at, ay, ref in candidate_atts[: (10 if direct_seeds else 7)]:
        if len(by_year) >= max_yrs or time.time() > att_deadline:
            break
        if ay is not None and (ay < 2018 or ay > 2026):
            continue
        raw, ctype, st = safe_fetch(au, referer=ref, timeout=9, read_budget=18.0, max_bytes=55_000_000)
        if st != "OK" or raw is None:
            continue
        sha = hashlib.sha256(raw).hexdigest()

        # Handle DOCX
        if raw[:4] == b"PK\x03\x04" and (".docx" in au.lower() or "wordprocessingml" in ctype or ".docx" in at.lower()):
            txt = extract_docx_text(raw)
            parsed = parse_metrics_v2(txt, uni_name, ay)
            if parsed is None:
                continue
            yr = int(parsed["cohort_year"])
            fp = ARCHIVE_DIR / f"{uni_name}_{yr}_{sha[:8]}.docx"
            fp.write_bytes(raw)
            if yr not in by_year:
                by_year[yr] = {
                    "uni_name_cn": uni_name,
                    "uni_tier": tier,
                    "province": province,
                    **{k: v for k, v in parsed.items() if k != "evidence"},
                    "source_url": au,
                    "sha256": sha,
                    "local_archive": fp.name,
                    "extraction_method": "docx_national_v2",
                }
            continue

        # Handle PDF
        if b"%PDF-" not in raw[:64]:
            continue
        tmp_path = ARCHIVE_DIR / f"{uni_name}_{ay or 'unk'}_{sha[:8]}.pdf"
        tmp_path.write_bytes(raw)
        txt, is_enc = extract_pdf_text(tmp_path)
        if is_enc:
            tmp_path.unlink(missing_ok=True)
            continue
        zh_chars = len(re.findall(r"[\u4e00-\u9fff]", txt))
        if zh_chars < 250:
            # Queue genuinely scanned PDF for MinerU 4.5.3 OCR (max 1 per school to keep MinerU focused on unique unis)
            if scanned_added < 1 and len(raw) >= 120_000 and len(by_year) == 0:
                sc_path = SCANNED_DIR / f"{uni_name}_{ay or 'unk'}_{sha[:8]}.pdf"
                if not sc_path.exists():
                    sc_path.write_bytes(raw)
                res["scanned_pdfs"].append({
                    "uni_name_cn": uni_name,
                    "uni_tier": tier,
                    "province": province,
                    "guessed_year": ay,
                    "title": at[:120],
                    "source_url": au,
                    "sha256": sha,
                    "local_path": str(sc_path),
                    "bytes": len(raw),
                })
                scanned_added += 1
            tmp_path.unlink(missing_ok=True)
            continue

        parsed = parse_metrics_v2(txt, uni_name, ay)
        if parsed is None:
            tmp_path.unlink(missing_ok=True)
            continue
        yr = int(parsed["cohort_year"])
        final_path = ARCHIVE_DIR / f"{uni_name}_{yr}_{sha[:8]}.pdf"
        if final_path != tmp_path:
            tmp_path.rename(final_path)
        if yr not in by_year or sum(v is not None for v in parsed.values()) > sum(v is not None for v in by_year[yr].values()):
            by_year[yr] = {
                "uni_name_cn": uni_name,
                "uni_tier": tier,
                "province": province,
                **{k: v for k, v in parsed.items() if k != "evidence"},
                "source_url": au,
                "sha256": sha,
                "local_archive": final_path.name,
                "extraction_method": "pdftotext_national_v2",
            }

    # HTML fallback if <2 PDF records found
    if len(by_year) < 2:
        for hu, htxt, hy in candidate_htmls[:4]:
            soup = BeautifulSoup(htxt, "lxml")
            plain = soup.get_text("\n", strip=True)
            parsed = parse_metrics_v2(plain, uni_name, hy)
            if parsed is None:
                continue
            yr = int(parsed["cohort_year"])
            if yr in by_year:
                continue
            sha = hashlib.sha256(htxt.encode("utf-8", errors="ignore")).hexdigest()
            hp = ARCHIVE_DIR / f"{uni_name}_{yr}_{sha[:8]}.html"
            hp.write_text(htxt, encoding="utf-8", errors="ignore")
            by_year[yr] = {
                "uni_name_cn": uni_name,
                "uni_tier": tier,
                "province": province,
                **{k: v for k, v in parsed.items() if k != "evidence"},
                "source_url": hu,
                "sha256": sha,
                "local_archive": hp.name,
                "extraction_method": "html_national_v2",
            }

    res["records"] = list(by_year.values())
    if res["records"]:
        res["status"] = f"EXTRACTED_{len(res['records'])}"
    elif res["scanned_pdfs"]:
        res["status"] = f"QUEUED_MINERU_{len(res['scanned_pdfs'])}"
    elif res["waf_or_auth_hits"] > 0:
        res["status"] = "WAF_OR_AUTH_SKIPPED"
    elif res["pages_fetched"] == 0:
        res["status"] = "UNREACHABLE"
    return res


def save_checkpoint(
    existing: list[dict[str, Any]],
    scanned_queue: list[dict[str, Any]],
    log_entries: list[dict[str, Any]],
    t0: float,
    total_probed: int,
) -> tuple[int, int, int]:
    existing.sort(key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(existing, ensure_ascii=False, indent=2), encoding="utf-8")

    df = pd.DataFrame(existing)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    dedup_scan = {item["sha256"]: item for item in scanned_queue}
    SCANNED_QUEUE_JSON.write_text(json.dumps(list(dedup_scan.values()), ensure_ascii=False, indent=2), encoding="utf-8")

    if log_entries:
        with CRAWL_LOG_JSONL.open("a", encoding="utf-8") as lf:
            for le in log_entries:
                lf.write(json.dumps(le, ensure_ascii=False) + "\n")

    n_unis = int(df["uni_name_cn"].nunique())
    n_reps = int(len(df))
    n_provs = int(df["province"].nunique())

    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8")) if AUDIT_JSON.exists() else {}
    audit["national_v2_updated_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    audit["national_v2_probed_so_far"] = total_probed
    audit["national_v2_elapsed_sec"] = round(time.time() - t0, 1)
    audit["total_verified_universities"] = n_unis
    audit["total_verified_school_years"] = n_reps
    audit["provinces_covered"] = n_provs
    audit["mineru_scanned_queue_total"] = len(dedup_scan)
    audit["tier_breakdown"] = {str(k): int(v) for k, v in df.groupby("uni_tier")["uni_name_cn"].nunique().items()}
    audit["year_breakdown"] = {str(k): int(v) for k, v in df["cohort_year"].value_counts().sort_index().items()}
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
    return n_unis, n_reps, n_provs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--segment", choices=["all", "priority", "undergrad", "vocational"], default="all")
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--limit", type=int, default=0, help="0 = no limit")
    ap.add_argument("--shard-size", type=int, default=150)
    ap.add_argument("--workers", type=int, default=28)
    ap.add_argument("--skip-logged", action="store_true", help="Skip unis already attempted in CRAWL_LOG_JSONL")
    args = ap.parse_args()

    t0 = time.time()
    registry: list[dict[str, Any]] = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    existing: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in existing}
    have_unis = {r["uni_name_cn"] for r in existing}
    scanned_queue: list[dict[str, Any]] = (
        json.loads(SCANNED_QUEUE_JSON.read_text(encoding="utf-8")) if SCANNED_QUEUE_JSON.exists() else []
    )

    logged_unis: set[str] = set()
    if args.skip_logged and CRAWL_LOG_JSONL.exists():
        for line in CRAWL_LOG_JSONL.read_text(encoding="utf-8").splitlines():
            try:
                logged_unis.add(json.loads(line)["uni_name_cn"])
            except Exception:
                pass

    missing_provs = {"西藏自治区", "新疆维吾尔自治区", "宁夏回族自治区", "海南省", "青海省", "甘肃省", "内蒙古自治区", "江西省", "福建省", "山西省"}

    def priority_key(x: dict[str, Any]) -> tuple[int, int, str]:
        t = x["uni_tier"]
        if "985" in t:
            tr = 0
        elif "211" in t:
            tr = 1
        elif t == "DoubleFirstClass":
            tr = 2
        elif t == "Provincial_Key_Public":
            tr = 3
        elif t in ("Regional_Applied_Public", "SinoForeign_Joint_Univ"):
            tr = 4
        elif t in ("Regional_Applied_Private", "Vocational_Undergrad_Public", "Vocational_Undergrad_Private"):
            tr = 5
        else:
            tr = 6
        mp = 0 if x["province"] in missing_provs else 1
        return (tr, mp, x["uni_name_cn"])

    candidates = [x for x in registry if x["uni_name_cn"] not in have_unis and x["uni_name_cn"] not in logged_unis]
    if args.segment == "priority":
        candidates = [x for x in candidates if ("985" in x["uni_tier"] or "211" in x["uni_tier"] or x["uni_tier"] == "DoubleFirstClass" or x["province"] in missing_provs)]
    elif args.segment == "undergrad":
        candidates = [x for x in candidates if x["level"] == "本科"]
    elif args.segment == "vocational":
        candidates = [x for x in candidates if x["level"] != "本科"]

    candidates.sort(key=priority_key)
    if args.start:
        candidates = candidates[args.start:]
    if args.limit > 0:
        candidates = candidates[:args.limit]

    print(
        f"[National V2] Segment={args.segment} | Starting from {len(have_unis)} unis / {len(existing)} reports. "
        f"Probing {len(candidates)} unextracted institutions in shards of {args.shard_size} (workers={args.workers})...",
        flush=True,
    )

    total_probed = 0
    total_added = 0

    for shard_idx in range(0, len(candidates), args.shard_size):
        shard = candidates[shard_idx : shard_idx + args.shard_size]
        s_t0 = time.time()
        shard_logs: list[dict[str, Any]] = []
        shard_added = 0
        shard_new_unis = 0

        ex = concurrent.futures.ThreadPoolExecutor(max_workers=args.workers)
        futs = {ex.submit(crawl_university_v2, entry): entry for entry in shard}
        done = 0
        try:
            for fut in concurrent.futures.as_completed(futs, timeout=220):
                done += 1
                total_probed += 1
                entry = futs[fut]
                try:
                    r = fut.result()
                except Exception as exc:
                    shard_logs.append({"uni_name_cn": entry["uni_name_cn"], "status": f"EXC:{type(exc).__name__}"})
                    continue

                shard_logs.append({
                    "uni_name_cn": r["uni_name_cn"],
                    "uni_tier": r["uni_tier"],
                    "province": r["province"],
                    "status": r["status"],
                    "n_records": len(r["records"]),
                    "n_scanned": len(r["scanned_pdfs"]),
                    "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                })
                for rec in r["records"]:
                    key = (rec["uni_name_cn"], int(rec["cohort_year"]))
                    if key not in have_keys:
                        have_keys.add(key)
                        existing.append(rec)
                        shard_added += 1
                        total_added += 1
                        if rec["uni_name_cn"] not in have_unis:
                            have_unis.add(rec["uni_name_cn"])
                            shard_new_unis += 1
                if r["scanned_pdfs"]:
                    scanned_queue.extend(r["scanned_pdfs"])
        except concurrent.futures.TimeoutError:
            print(f"  [Shard {shard_idx//args.shard_size + 1} timeout guard at {done}/{len(shard)}]", flush=True)
        finally:
            ex.shutdown(wait=False, cancel_futures=True)

        n_unis, n_reps, n_provs = save_checkpoint(existing, scanned_queue, shard_logs, t0, total_probed)
        print(
            f"  [Shard {shard_idx//args.shard_size + 1}/{(len(candidates)-1)//args.shard_size + 1}] "
            f"probed={total_probed}/{len(candidates)} ({time.time()-s_t0:.1f}s) | "
            f"+{shard_new_unis} unis / +{shard_added} reports | "
            f"TOTAL={n_unis} unis / {n_reps} reports / {n_provs} provs | mineru_q={len(scanned_queue)}",
            flush=True,
        )

    print(
        f"\n[National V2 COMPLETE in {time.time()-t0:.1f}s] "
        f"Grand Total: {len(have_unis)} unis | {len(existing)} reports (+{total_added} new)",
        flush=True,
    )
    os._exit(0)


if __name__ == "__main__":
    raise SystemExit(main())
