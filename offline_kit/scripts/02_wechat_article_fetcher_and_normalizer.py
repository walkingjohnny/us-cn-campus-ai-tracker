#!/usr/bin/env python3
"""
02_wechat_article_fetcher_and_normalizer.py
===========================================
面向本地收集的**微信公众号文章链接**或**人工/工具导出的 PDF/HTML/长图文件**的标准化入包脚本：

模式 A（--urls-file）：读取公众号文章链接清单（支持纯链接每行一条，或 `高校名,年份,https://mp.weixin.qq.com/s/...` CSV），
  自动抓取官方 HTML 正文 + 下载全部内嵌 `mmbiz.qpic.cn` 信息图并把超长海报自动切片为重叠 PDF（供云端 MinerU VLM 精准识别）。

模式 B（--import-dir）：扫描你人工下载的 PDF/DOCX/HTML/长图，或 `wechat-article-exporter` 导出的目录，
  自动标准化命名 `<高校名>_<年份>_<8位hash>.<ext>`、将图片合成为无损 PDF、计算 SHA-256 并写入 `manifest.jsonl`。

用法示例：
  python3 scripts/02_wechat_article_fetcher_and_normalizer.py --urls-file my_wechat_links.txt
  python3 scripts/02_wechat_article_fetcher_and_normalizer.py --import-dir ~/Downloads/uni_reports
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import pathlib
import re
import shutil
import time
import urllib.parse

import requests
import urllib3
from bs4 import BeautifulSoup
from PIL import Image

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

KIT_ROOT = pathlib.Path(__file__).resolve().parent.parent
QUEUES_DIR = KIT_ROOT / "queues"
OUT_DIR = KIT_ROOT / "offline_output" / "wechat_and_manual"
FILES_DIR = OUT_DIR / "files"
MANIFEST_F = OUT_DIR / "manifest.jsonl"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


def _load_known_unis() -> list[str]:
    names: set[str] = set()
    for cf in QUEUES_DIR.glob("*.csv"):
        for r in csv.DictReader(cf.open(encoding="utf-8-sig")):
            if r.get("uni_name_cn"):
                names.add(r["uni_name_cn"].strip())
    return sorted(names, key=len, reverse=True)


def _detect_uni(text: str, uni_list: list[str]) -> str:
    for u in uni_list:
        if u in text:
            return u
    return ""


def _detect_year(text: str) -> int:
    m2 = re.search(r"20(1[7-9]|2[0-5])\s*[-—–~至]\s*20(1[89]|2[0-6])", text)
    if m2:
        return int("20" + m2.group(2))
    m1 = re.search(r"(201[89]|202[0-6])", text)
    return int(m1.group(1)) if m1 else 0


def _safe_name(s: str) -> str:
    return re.sub(r'[\\/:*?"<>|\s]+', "", s).strip()


def _slice_img_to_pages(img: Image.Image) -> list[Image.Image]:
    img = img.convert("RGB")
    if img.height <= 2800:
        return [img]
    pages: list[Image.Image] = []
    y0 = 0
    while y0 < img.height and len(pages) < 35:
        y1 = min(img.height, y0 + 2200)
        pages.append(img.crop((0, y0, img.width, y1)))
        if y1 >= img.height:
            break
        y0 += 2050
    return pages


def fetch_wechat_urls(urls_file: pathlib.Path, uni_list: list[str]) -> int:
    FILES_DIR.mkdir(parents=True, exist_ok=True)
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"})

    lines = [ln.strip() for ln in urls_file.read_text(encoding="utf-8-sig").splitlines() if ln.strip() and not ln.strip().startswith("#")]
    ok = 0
    for idx, ln in enumerate(lines, 1):
        # Support either raw URL or CSV "高校名,年份,URL"
        parts = [p.strip() for p in re.split(r"[,，\t]", ln)]
        uni_hint, yr_hint, url = "", 0, ""
        for p in parts:
            if p.startswith("http"):
                url = p.split("#")[0]
            elif re.fullmatch(r"20[12]\d", p):
                yr_hint = int(p)
            elif p and not uni_hint:
                uni_hint = p
        if not url:
            continue
        if "/s/" in url and "?" in url:
            url = url.split("?")[0]

        time.sleep(0.6)
        try:
            r = sess.get(url, timeout=(10, 25), verify=False)
        except Exception as e:
            print(f"  [{idx}/{len(lines)}] ERR {url}: {e}")
            continue
        if r.status_code != 200:
            print(f"  [{idx}/{len(lines)}] HTTP {r.status_code}: {url}")
            continue
        html = r.text
        if any(k in html for k in ("环境异常", "去验证", "wappoc_appmsgcaptcha")):
            print(f"  [{idx}/{len(lines)}] 微信触发频率限制，已自动停止，请稍后再试。")
            break

        soup = BeautifulSoup(html, "html.parser")
        title = soup.find(id="activity-name").get_text(" ", strip=True) if soup.find(id="activity-name") else ""
        account = soup.find(id="js_name").get_text(" ", strip=True) if soup.find(id="js_name") else ""
        body_el = soup.find(id="js_content")
        body_txt = body_el.get_text(" ", strip=True) if body_el else ""
        blob = f"{uni_hint} {title} {account} {body_txt[:1500]}"

        uni = uni_hint or _detect_uni(blob, uni_list) or _safe_name(account) or f"未知高校{idx}"
        yr = yr_hint or _detect_year(f"{title} {body_txt[:1000]}") or 2025

        raw = r.content
        h8 = hashlib.sha256(url.encode("utf-8")).hexdigest()[:8]
        u_safe = _safe_name(uni)
        html_name = f"{u_safe}_{yr}_{h8}_wx.html"
        (FILES_DIR / html_name).write_bytes(raw)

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
                    im_obj = Image.open(io.BytesIO(ir.content))
                    if im_obj.width < 400 or im_obj.height < 200:
                        continue
                    if im_obj.width <= 450 and abs(im_obj.width - im_obj.height) < 30:
                        continue
                    pil_imgs.extend(_slice_img_to_pages(im_obj))
                except Exception:
                    continue
            if pil_imgs:
                pdf_name = f"{u_safe}_{yr}_{h8}_wximgs.pdf"
                pdf_path = FILES_DIR / pdf_name
                pil_imgs[0].save(pdf_path, save_all=True, append_images=pil_imgs[1:], resolution=150.0)
                pb = pdf_path.read_bytes()
                pdf_sha = hashlib.sha256(pb).hexdigest()
                pdf_bytes = len(pb)

        rec = {
            "uni_name_cn": uni,
            "cohort_year": yr,
            "source_type": "wechat_official_offline",
            "source_url": url,
            "wechat_account": account,
            "wechat_title": title,
            "local_file": pdf_name or html_name,
            "html_file": html_name,
            "sha256": pdf_sha or hashlib.sha256(raw).hexdigest(),
            "raw_bytes": pdf_bytes or len(raw),
        }
        with MANIFEST_F.open("a", encoding="utf-8") as fm:
            fm.write(json.dumps(rec, ensure_ascii=False) + "\n")
        ok += 1
        print(f"  [OK {ok}] {uni} {yr} | {rec['local_file']} | {title[:40]}")
    return ok


def import_local_dir(src_dir: pathlib.Path, uni_list: list[str]) -> int:
    FILES_DIR.mkdir(parents=True, exist_ok=True)
    ok = 0
    for fp in sorted(src_dir.rglob("*")):
        if not fp.is_file():
            continue
        ext = fp.suffix.lower().lstrip(".")
        if ext not in ("pdf", "docx", "doc", "html", "htm", "png", "jpg", "jpeg", "webp"):
            continue
        raw = fp.read_bytes()
        if len(raw) < 2000:
            continue
        sha = hashlib.sha256(raw).hexdigest()
        hint_blob = f"{fp.parent.name} {fp.stem}"
        uni = _detect_uni(hint_blob, uni_list) or _safe_name(fp.stem.split("_")[0])[:20]
        yr = _detect_year(hint_blob) or 2025
        u_safe = _safe_name(uni)

        if ext in ("png", "jpg", "jpeg", "webp"):
            try:
                im_obj = Image.open(io.BytesIO(raw))
                pages = _slice_img_to_pages(im_obj)
                fname = f"{u_safe}_{yr}_{sha[:8]}_img.pdf"
                out_fp = FILES_DIR / fname
                pages[0].save(out_fp, save_all=True, append_images=pages[1:], resolution=150.0)
                pb = out_fp.read_bytes()
                rec = {
                    "uni_name_cn": uni,
                    "cohort_year": yr,
                    "source_type": "manual_img_pdf",
                    "source_url": f"local_import://{fp.name}",
                    "local_file": fname,
                    "sha256": hashlib.sha256(pb).hexdigest(),
                    "raw_bytes": len(pb),
                    "original_filename": fp.name,
                }
            except Exception:
                continue
        else:
            out_ext = "html" if ext == "htm" else ext
            fname = f"{u_safe}_{yr}_{sha[:8]}.{out_ext}"
            shutil.copy2(fp, FILES_DIR / fname)
            rec = {
                "uni_name_cn": uni,
                "cohort_year": yr,
                "source_type": f"manual_{out_ext}",
                "source_url": f"local_import://{fp.name}",
                "local_file": fname,
                "sha256": sha,
                "raw_bytes": len(raw),
                "original_filename": fp.name,
            }

        with MANIFEST_F.open("a", encoding="utf-8") as fm:
            fm.write(json.dumps(rec, ensure_ascii=False) + "\n")
        ok += 1
        print(f"  [IMPORT {ok}] {uni} {yr} <- {fp.name} -> {rec['local_file']}")
    return ok


def main() -> int:
    ap = argparse.ArgumentParser(description="公众号文章抓取与人工/导出原件标准化工具")
    ap.add_argument("--urls-file", help="公众号文章链接文件（txt 或 csv）")
    ap.add_argument("--import-dir", help="人工下载或 wechat-article-exporter 导出的本地目录")
    args = ap.parse_args()

    if not args.urls_file and not args.import_dir:
        ap.print_help()
        return 1

    uni_list = _load_known_unis()
    total = 0
    if args.urls_file:
        total += fetch_wechat_urls(pathlib.Path(args.urls_file).expanduser(), uni_list)
    if args.import_dir:
        total += import_local_dir(pathlib.Path(args.import_dir).expanduser(), uni_list)

    print(f"\n[DONE] 已标准化整理 {total} 份原件 -> {OUT_DIR}")
    print("下一步运行打包上传脚本: python3 scripts/03_pack_for_cloud_upload.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
