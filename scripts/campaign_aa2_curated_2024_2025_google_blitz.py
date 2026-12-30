#!/usr/bin/env python3
"""
campaign_aa2_curated_2024_2025_google_blitz.py
==============================================
Campaign AA2: Curated Google-Discovered 2024-2025 (and historical index) official `.edu.cn`
portals & direct PDFs — with strict enterprise/provincial/sub-college filtering,
deduplicated uncapped VSB image-gallery PDF assembly, and MOE canonical name normalization.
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

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls as _extract_vsb_pdf_urls
from campaign_z2_ug_xxgk_deep_pagination import save_and_parse_extended
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_aa" / "aa2"
FETCH_JSONL = OUT_DIR / "aa2_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

BAD_ENTERPRISE_OR_SUB = (
    "企业年报", "企业参与", "参与高等职业教育", "股份有限公司", "有限公司",
    "质量报告编制", "编制和提交的通知", "编制工作的通知", "样表", "模板", "样式",
    "信息公开工作年度报告", "信息公开年度报告", "信息公开工作报告",
    "部门预算", "部门决算", "单位预算", "单位决算", "艺术教育发展", "体育工作",
    "债券信息", "招生章程", "本科专业情况表", "工作要点", "实验室",
    "巴黎卓越", "硕士项目", "珠海校区", "分院", "系202", "系毕业生",
)

# (canonical_uni_name_cn, grp, default_year_or_0, url)
CURATED_TARGETS: list[tuple[str, str, int, str]] = [
    # Regular UG 2024-2025 (and historical index pages)
    ("内蒙古科技大学", "UG", 2025, "https://www.imust.edu.cn/2024-2025jaoxuezhiliangbaogao.pdf"),
    ("成都体育学院", "UG", 2025, "https://jxzlpgzx.cdsu.edu.cn/"),
    ("上海视觉艺术学院", "UG", 2025, "https://info.siva.edu.cn/2026/1026/c954a33204/page.htm"),
    ("上海视觉艺术学院", "UG", 0, "https://info.siva.edu.cn/954/list.htm"),
    ("榆林学院", "UG", 2025, "https://fzghc.yulinu.edu.cn/info/1057/86470.htm"),
    ("湖北科技学院", "UG", 2025, "https://xxgkw.hbust.edu.cn/info/1179/2839.htm"),
    ("武汉工程大学", "UG", 2025, "https://xxgk.wit.edu.cn/info/1210/8727.htm"),
    ("浙江万里学院", "UG", 2025, "https://career.zwu.edu.cn/4e/8c/c8883a216716/page.htm"),
    ("上海电力大学", "UG", 2025, "https://xxgk.shiep.edu.cn/30/13/c6185a274451/page.htm"),
    ("西交利物浦大学", "UG", 2025, "https://www.xjtlu.edu.cn/wp-content/uploads/2026/04/69e9d64f22e59831b438a568d71a46c1.pdf"),
    ("安徽信息工程学院", "UG", 2025, "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0"),
    ("昆明理工大学", "UG", 2025, "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf"),
    ("鲁迅美术学院", "UG", 2025, "https://www.lumei.edu.cn/info/1192/61065.htm"),
    ("陕西科技大学", "UG", 2025, "https://xxgk.sust.edu.cn/__local/A/0B/AA/CEAB62DD97240385CEF7742F1F5_EE14C4C6_5A007A.pdf"),
    ("广东工商职业技术大学", "UG", 2025, "https://jyzd.gdbtu.edu.cn/info/1402/5952.htm"),
    ("安徽艺术学院", "UG", 0, "https://www.ahua.edu.cn/xxgk/jyzlbg/list.htm"),
    ("南京大学", "UG", 2024, "https://xxgk.nju.edu.cn/83/52/c16401a754514/page.htm"),
    ("东南大学", "UG", 2024, "https://xxgk.seu.edu.cn/bkjxzlbg/list.htm"),
    ("厦门大学", "UG", 0, "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm"),
    ("复旦大学", "UG", 0, "https://xxgk.fudan.edu.cn/bysjyzlndbg/list.htm"),
    ("复旦大学", "UG", 0, "https://xxgk.fudan.edu.cn/bkjxzlbg_12643/list.htm"),
    ("南开大学", "UG", 0, "https://xxgk.nankai.edu.cn/2927/list.htm"),
    ("北京交通大学", "UG", 0, "https://www.bjtu.edu.cn/xxgkw/xxgk_xxgkml/jxzl/jxzl_xsjy/xsjy_jyzlndbg/index.htm"),
    ("同济大学", "UG", 2024, "http://news.tongji.edu.cn/info/1006/90303.htm"),
    ("同济大学", "UG", 0, "https://xxgk.tongji.edu.cn/index.php?classid=11616"),
    ("温州肯恩大学", "UG", 2024, "https://news.wku.edu.cn/zh-hans/node/4492"),
    ("上海中侨职业技术大学", "UG", 0, "https://dzb.shzq.edu.cn/jygzzjyfx/list.htm"),
    # Vocational 2024-2025 (and historical index pages)
    ("山东轻工职业学院", "VOC", 2025, "http://improve.sdlivc.edu.cn/info/1022/3262.htm"),
    ("山东轻工职业学院", "VOC", 0, "http://improve.sdlivc.edu.cn/zlbg.htm"),
    ("山东特殊教育职业学院", "VOC", 2025, "https://www.sdse.edu.cn/jwc/info/1152/1699.htm"),
    ("山东信息职业技术学院", "VOC", 0, "https://gongkai.sdcit.edu.cn/jxzlndbg/index.jhtml"),
    ("浙江经贸职业技术学院", "VOC", 2025, "https://www.zjiet.edu.cn/2025/1229/c109a63975/page.htm"),
    ("浙江安防职业技术学院", "VOC", 2025, "https://www.zjcst.edu.cn/wap/Col/Col83/Index.html"),
    ("江西卫生职业学院", "VOC", 2025, "https://www.ncmc.edu.cn/zpzx/info/1014/1326.htm"),
    ("安徽警官职业学院", "VOC", 0, "https://www.ahjgxy.edu.cn/32/list.htm"),
    ("河北轨道运输职业技术学院", "VOC", 0, "https://www.hbgdys.cn/xxgk1/zlnb/index.htm"),
    ("辽宁铁道职业技术学院", "VOC", 2025, "https://www.lntdxy.edu.cn/zlglc/info/1038/1483.htm"),
    ("辽宁铁道职业技术学院", "VOC", 2024, "https://www.lntdxy.edu.cn/info/1291/20002.htm"),
    ("辽宁职业学院", "VOC", 2025, "https://www.lnvc.edu.cn:98/news-show-55.html"),
    ("辽宁职业学院", "VOC", 0, "https://www.lnvc.edu.cn:98/news-list-zlbg.html"),
    ("云南国土资源职业学院", "VOC", 2025, "https://fzgh.yngtxy.edu.cn/info/1092/1278.htm"),
    ("哈尔滨职业技术大学", "VOC", 2025, "https://www.hrbzy.edu.cn/xxgk/4e/da/c985a20186/page.htm"),
    ("唐山幼儿师范高等专科学校", "VOC", 0, "https://www.tsyzh.edu.cn/zlnb.htm"),
    ("苏州市职业大学", "VOC", 0, "https://www.jssvc.edu.cn/xxgg/"),
    ("苏州市职业大学", "VOC", 2024, "https://www.jssvc.edu.cn/xxgg/202412/P020250117458070516587.pdf"),
    ("张家口职业技术学院", "VOC", 2025, "https://www.zjkptc.edu.cn/html/961/2025-12-30/content-14350.html"),
    ("邯郸科技职业学院", "VOC", 0, "https://www.hdkz.edu.cn/news/xxgk/"),
    ("广东职业技术学院", "VOC", 2025, "https://www.gdpt.edu.cn/a_11/637"),
    ("广东建设职业技术学院", "VOC", 2025, "https://xxgk.gdcvi.edu.cn/gkml/jxzlxx/gzjyzlndbg/374651fac46544088f1df2463f1e2e33.htm"),
    ("黄河水利职业技术学院", "VOC", 2025, "https://www.yrctu.edu.cn/jwc/info/1053/6026.htm"),
    ("广东岭南职业技术学院", "VOC", 2025, "https://lnc.edu.cn/xxgkw/jyjg/bysjyxx/content_33185"),
    ("泰州职业技术学院", "VOC", 0, "https://www.tzpc.edu.cn/51/list.htm"),
    ("广东省外语艺术职业学院", "VOC", 2025, "https://www.gtcfla.edu.cn/info/1537/65724.htm"),
    ("上海出版印刷高等专科学校", "VOC", 2025, "https://www.sppc.edu.cn/2025/1218/c2773a79214/page.htm"),
    ("青岛职业技术学院", "VOC", 2025, "https://www.qtc.edu.cn/info/1162/46441.htm"),
    ("河南质量工程职业学院", "VOC", 2025, "https://www.zlxy.edu.cn/jwc/info/1222/4521.htm"),
    ("河南质量工程职业学院", "VOC", 0, "https://www.zlxy.edu.cn/jwc/zlnb.htm"),
    ("南阳医学高等专科学校", "VOC", 2025, "https://yjs.nymc.edu.cn/info/1094/3199.htm"),
    ("泉州医学高等专科学校", "VOC", 2025, "https://www.qzmc.edu.cn/attachment/2025-12/30/9573e3bf-55fb-415a-ad13-5a4b3dc2580c.pdf"),
    ("重庆城市管理职业学院", "VOC", 2025, "https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf"),
    ("防城港职业技术学院", "VOC", 0, "https://www.fcgzy.edu.cn/xxgk/gknb/"),
    ("广西农业工程职业技术学院", "VOC", 0, "http://www.gxngy.cn/xxgk/jbxxgk.htm"),
    ("山西省财政税务专科学校", "VOC", 0, "https://www.sxftc.edu.cn/xxgk1.htm"),
    ("苏州工业职业技术学院", "VOC", 2025, "https://www.siit.edu.cn/2026/1029/c3601a116160/page.htm"),
    ("芜湖职业技术学院", "VOC", 2024, "https://www.whit.edu.cn/wuhuzhiyexueyuan2024jiebiyeshengjiuyezhiliangniandubaogao.pdf"),
    ("安徽汽车职业技术学院", "VOC", 2024, "https://www.ahavtc.edu.cn/virtual_attach_file.vsb?afc=bnzNEboRLPnR-sMe7-iMlUYU4nVM4UyPoRNsoRAknz-8LR-0gihFp2hmCIa0LSyYnSyZMSyZUNUZL4-bnzN8nRr2nmAfUl7DLRlbUNlYL46FMRQkM8UYnz6FM8L4UzNJv2nto4OYLmCsCD7bM4CsQ2UiCzlDMSbaQ2CeosXEgDTJQty0LzGYMYyPL4C4LSbw62h8c&oid=2028444086&tid=1027&nid=13631&e=.pdf"),
    ("四川建筑职业技术学院", "VOC", 2025, "https://www.scac.edu.cn/zlbg-year2025.pdf"),
]


def _is_bad_title(txt: str) -> bool:
    return any(k in txt for k in BAD_ENTERPRISE_OR_SUB)


def _assemble_vsb_gallery(
    sess: requests.Session,
    html: str,
    page_url: str,
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    yr: int,
    pdf_dir: pathlib.Path,
) -> dict[str, Any] | None:
    """Assemble uncapped (up to 120 pages), deduplicated VSB report image gallery into PDF for MinerU VLM."""
    soup = BeautifulSoup(html, "html.parser")
    img_urls: list[str] = []
    seen_u: set[str] = set()
    for img in soup.find_all("img"):
        src = (img.get("src") or img.get("data-src") or img.get("orisrc") or "").strip()
        if not src or src.startswith("data:"):
            continue
        low = src.lower()
        if any(b in low for b in ("logo", "banner", "icon", "qrcode", "ewm", "weixin", "weibo", "footer", "header", "bg", "btn", ".gif", ".svg")):
            continue
        if not any(e in low for e in (".jpg", ".jpeg", ".png", ".webp")):
            continue
        full = urllib.parse.urljoin(page_url, src)
        if full not in seen_u:
            seen_u.add(full)
            img_urls.append(full)
    if len(img_urls) < 4:
        return None
    pil_imgs: list[Image.Image] = []
    seen_hashes: set[str] = set()
    for u in img_urls[:120]:
        code, raw, _, _ = _http_get(sess, u, timeout=(8, 15))
        if code != 200 or not raw or len(raw) < 12000:
            continue
        h = hashlib.md5(raw).hexdigest()
        if h in seen_hashes:
            continue
        seen_hashes.add(h)
        try:
            im = Image.open(io.BytesIO(raw))
            w, ht = im.size
            if w < 400 or ht < 350:
                continue
            pil_imgs.append(im.convert("RGB"))
        except Exception:
            continue
    if len(pil_imgs) < 4:
        return None
    buf = io.BytesIO()
    pil_imgs[0].save(buf, format="PDF", save_all=True, append_images=pil_imgs[1:], resolution=150.0)
    pdf_bytes = buf.getvalue()
    sha = hashlib.sha256(pdf_bytes).hexdigest()
    safe_uni = re.sub(r"[^\w\u4e00-\u9fff]+", "", uni)[:24]
    fp = pdf_dir / f"{safe_uni}_{yr}_{sha[:10]}_imggallery.pdf"
    fp.write_bytes(pdf_bytes)
    return {
        "uni_name_cn": uni,
        "group": grp,
        "uni_tier": tier,
        "province": prov,
        "cohort_year": yr,
        "status": "pdf_imggallery",
        "pdf_url": page_url,
        "pdf_path": str(fp.relative_to(ROOT)),
        "pdf_sha256": sha,
        "pdf_bytes": len(pdf_bytes),
        "gallery_pages": len(pil_imgs),
        "dest_rate": None,
        "snippet": f"AA2 VSB gallery ({len(pil_imgs)} pages) ready for MinerU VLM",
    }


def _crawl_target(
    item: tuple[str, str, int, str],
    t1_dest: set[tuple[str, int]],
    reg_map: dict[str, dict],
) -> list[dict[str, Any]]:
    uni, grp, def_yr, url = item
    rinfo = reg_map.get(uni, {})
    tier = rinfo.get("uni_tier", "Vocational" if grp == "VOC" else "Regular_Undergrad")
    prov = rinfo.get("province", "")
    pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
    doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

    if def_yr and (uni, def_yr) in t1_dest:
        return []

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_files: set[str] = set()

    def _try_file(furl: str, hint: str, yr_hint: int) -> bool:
        if furl in seen_files or _is_bad_title(hint):
            return False
        seen_files.add(furl)
        c, raw, _, fu = _http_get(sess, furl, timeout=(10, 35))
        if c != 200 or not raw or len(raw) < 4000:
            return False
        rec = save_and_parse_extended(
            uni, grp, tier, prov, fu, raw,
            f"{uni} {yr_hint or ''} {hint}",
            t1_dest, pdf_dir, doc_dir,
        )
        if rec:
            hits.append(rec)
            return True
        return False

    def _inspect_article(aurl: str, atitle: str, yr_hint: int, depth: int = 0) -> None:
        if _is_bad_title(atitle):
            return
        code, raw, _, fu = _http_get(sess, aurl, timeout=(10, 25))
        if code != 200 or not raw:
            return
        if raw[:4] == b"%PDF" or raw[:4] in (b"PK\x03\x04", b"\xd0\xcf\x11\xe0"):
            rec = save_and_parse_extended(
                uni, grp, tier, prov, fu, raw,
                f"{uni} {yr_hint or ''} {atitle}",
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
        page_title = (soup.title.get_text(" ", strip=True) if soup.title else "") + " " + atitle
        yr_page = _infer_year(page_title, fu) or yr_hint

        # 1. VSB PDF URLs (showvsbpdf / virtual_attach / __local / download.jsp)
        got_file = False
        for _, pu, plbl in _extract_vsb_pdf_urls(html, fu):
            if _try_file(pu, f"{plbl} {page_title} {yr_page or ''}", yr_page):
                got_file = True

        # 2. Direct links to PDF/DOC/DOCX/ZIP
        sub_articles: list[tuple[str, str, int]] = []
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            txt = a.get_text(" ", strip=True)
            if not href or href.startswith(("#", "javascript:")):
                continue
            if _is_bad_title(txt):
                continue
            full = urllib.parse.urljoin(fu, href)
            low = full.lower()
            if any(low.endswith(ext) for ext in (".pdf", ".docx", ".doc", ".zip")) or "download" in low or "attach" in low:
                yr_l = _infer_year(txt + " " + page_title, full) or yr_page
                if yr_l and (uni, yr_l) in t1_dest:
                    continue
                if _try_file(full, f"{txt} {page_title}", yr_l):
                    got_file = True
            elif depth == 0 and any(k in txt for k in ("质量报告", "质量年报", "就业质量", "教学质量", "质量年度报告")):
                yr_s = _infer_year(txt, full) or 0
                if yr_s and (uni, yr_s) in t1_dest:
                    continue
                if urllib.parse.urlparse(full).netloc.endswith(urllib.parse.urlparse(fu).netloc.split(".")[-3] if len(urllib.parse.urlparse(fu).netloc.split(".")) >= 3 else ""):
                    sub_articles.append((full, txt, yr_s))

        # 3. Follow sub-articles if this was an index page
        if depth == 0 and sub_articles:
            seen_sub: set[str] = set()
            for su, st, sy in sub_articles[:16]:
                if su in seen_sub or su == fu:
                    continue
                seen_sub.add(su)
                _inspect_article(su, st, sy, depth=1)

        # 4. If single report page had no PDF, try VSB image gallery & HTML verbatim text
        if not got_file and yr_page and 2018 <= yr_page <= 2026 and (uni, yr_page) not in t1_dest:
            grec = _assemble_vsb_gallery(sess, html, fu, uni, grp, tier, prov, yr_page, pdf_dir)
            if grec:
                hits.append(grec)
                return
            body_txt = soup.get_text("\n", strip=True)
            if len(body_txt) >= 350 and any(k in body_txt for k in ("毕业去向落实率", "去向落实率", "就业率")):
                metrics, snip = parse_text_upgraded(body_txt, yr_page, grp == "UG")
                m = _norm_metrics(metrics or {})
                if m.get("dest_rate") is not None:
                    sha = hashlib.sha256(raw).hexdigest()
                    safe_uni = re.sub(r"[^\w\u4e00-\u9fff]+", "", uni)[:24]
                    hp = doc_dir / f"{safe_uni}_{yr_page}_{sha[:10]}.html"
                    hp.write_bytes(raw)
                    hits.append({
                        "uni_name_cn": uni,
                        "group": grp,
                        "uni_tier": tier,
                        "province": prov,
                        "cohort_year": yr_page,
                        "status": "html_ok",
                        "pdf_url": fu,
                        "pdf_path": str(hp.relative_to(ROOT)),
                        "pdf_sha256": sha,
                        "pdf_bytes": len(raw),
                        **m,
                        "snippet": (snip or "")[:240],
                    })

    _inspect_article(url, f"{uni} {def_yr or ''}", def_yr, depth=0)
    return hits


def main() -> None:
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for d in (UG_PDF_DIR, UG_DOC_DIR, VOC_PDF_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}

    lock = threading.Lock()
    stats: Counter[str] = Counter()
    all_hits: list[dict[str, Any]] = []

    print(f"[AA2 CURATED GOOGLE BLITZ] Crawling {len(CURATED_TARGETS)} curated 2024-2025 official edu.cn portals...", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        futs = [ex.submit(_crawl_target, item, t1_dest, reg_map) for item in CURATED_TARGETS]
        for f in concurrent.futures.as_completed(futs):
            try:
                recs = f.result()
            except Exception as e:
                print(f"  [AA2-ERR] {e}", flush=True)
                continue
            with lock:
                for rec in recs:
                    all_hits.append(rec)
                    stats[rec.get("status", "?")] += 1
                    print(
                        f"  [AA2-HIT] {rec['uni_name_cn']} ({rec['group']}) {rec['cohort_year']} | "
                        f"{rec['status']} | dest={rec.get('dest_rate')} | {rec.get('pdf_url', '')[-60:]}",
                        flush=True,
                    )

    with FETCH_JSONL.open("w", encoding="utf-8") as fw:
        for r in all_hits:
            fw.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(f"[AA2 DONE in {time.time() - t0:.1f}s] total_hits={len(all_hits)} stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
