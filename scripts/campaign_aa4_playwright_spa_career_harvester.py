#!/usr/bin/env python3
"""
campaign_aa4_playwright_spa_career_harvester.py
===============================================
Campaign AA4: Headless Chromium Playwright Harvester for JS/SPA/Yunjiuye (`bysjy`)
and `pdf.js`-embedded Official 2024-2026 Employment & Quality Report Portals.

Genuinely orthogonal to static `requests` crawlers:
  - Renders Vue/React/Yunjiuye (`*.bysjy.com.cn`, `career.`, `job.`, `jy.`) portals
    and dynamic `pdf.js` / `iframe` / XHR report viewers.
  - Intercepts live network responses (`application/pdf` or `.pdf` URLs) + parses
    rendered DOM `a[href]`, `iframe[src]`, `embed[src]`, and `pdf.js?file=...`.
  - Respects WAF/login/CAPTCHA walls strictly (zero bypass, 14s per-page hard cap).
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import sys
import time
import urllib.parse
from collections import Counter
from typing import Any

import requests
import urllib3
from playwright.sync_api import sync_playwright

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_z2_ug_xxgk_deep_pagination import save_and_parse_extended, SKIP_WAF_DOMAINS
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_aa" / "aa4"
FETCH_JSONL = OUT_DIR / "aa4_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "aa4_done_unis.txt"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SKIP_HOSTS = set(SKIP_WAF_DOMAINS) | {"ecnu.edu.cn", "o.bysjy.com.cn", "cdn.bysjy.com.cn", "oss.bysjy.com.cn", "ujs.edu.cn", "ecust.edu.cn"}

GOOD_KW = (
    "就业质量", "质量年度报告", "质量报告", "质量年报", "本科教学质量报告",
    "去向落实", "毕业生就业质量", "职业教育质量",
)
BAD_KW = (
    "企业年报", "企业参与", "参与高等职业教育", "股份有限公司", "有限公司",
    "信息公开工作年度报告", "信息公开年度报告", "信息公开工作报告",
    "部门预算", "部门决算", "招生章程", "编制工作", "工作要点",
    "审计报告", "艺术教育", "体育工作", "债券", "管理办法", "实施办法",
    "巴黎卓越", "硕士项目", "珠海校区",
)

# Priority explicit JS/SPA/pdf.js targets (uni_name_cn, grp, def_yr, url)
EXPLICIT_SPA_TARGETS: list[tuple[str, str, int, str]] = [
    ("厦门大学", "UG", 2025, "https://jy.xmu.edu.cn/news/view/aid/583858/tag/xxgk"),
    ("厦门大学", "UG", 0, "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm"),
    ("济南职业学院", "VOC", 0, "http://qsy.jinan.gov.cn/col/col8843/index.html"),
    ("海南科技职业大学", "UG", 2025, "https://www.hvust.edu.cn/news/newsDetail/28941"),
    ("浙江安防职业技术学院", "VOC", 2025, "https://www.zjcst.edu.cn/wap/Col/Col83/Index.html"),
    ("广东岭南职业技术学院", "VOC", 2025, "https://lnc.edu.cn/xxgkw/jyjg/bysjyxx/content_33185"),
    ("苏州工业职业技术学院", "VOC", 2025, "https://www.siit.edu.cn/2026/1029/c3601a116160/page.htm"),
    ("上海出版印刷高等专科学校", "VOC", 2025, "https://www.sppc.edu.cn/2025/1218/c2773a79214/page.htm"),
    ("浙江万里学院", "UG", 2025, "https://career.zwu.edu.cn/4e/8c/c8883a216716/page.htm"),
    ("浙江财经大学", "UG", 2025, "https://zccareer.zufe.edu.cn/news/view/aid/417589/tag/cyxz"),
    ("广东职业技术学院", "VOC", 2025, "https://www.gdpt.edu.cn/a_11/637"),
    ("广东建设职业技术学院", "VOC", 2025, "https://xxgk.gdcvi.edu.cn/gkml/jxzlxx/gzjyzlndbg/374651fac46544088f1df2463f1e2e33.htm"),
    ("武汉工程大学", "UG", 2025, "https://xxgk.wit.edu.cn/info/1210/8727.htm"),
    ("南京大学", "UG", 2024, "https://xxgk.nju.edu.cn/83/52/c16401a754514/page.htm"),
    ("东南大学", "UG", 0, "https://xxgk.seu.edu.cn/bkjxzlbg/list.htm"),
    ("复旦大学", "UG", 0, "https://xxgk.fudan.edu.cn/bysjyzlndbg/list.htm"),
    ("南开大学", "UG", 0, "https://xxgk.nankai.edu.cn/2927/list.htm"),
    ("浙江经贸职业技术学院", "VOC", 2025, "https://www.zjiet.edu.cn/2025/1229/c109a63975/page.htm"),
    ("浙江工商职业技术学院", "VOC", 2025, "https://www.zjbti.net.cn/2026/0112/c1728a54526/page.htm"),
    ("山东轻工职业学院", "VOC", 2025, "http://improve.sdlivc.edu.cn/info/1022/3262.htm"),
    ("防城港职业技术学院", "VOC", 0, "https://www.fcgzy.edu.cn/xxgk/gknb/"),
    ("河南质量工程职业学院", "VOC", 2025, "https://www.zlxy.edu.cn/jwc/info/1222/4521.htm"),
    ("上海视觉艺术学院", "UG", 2025, "https://info.siva.edu.cn/2026/1026/c954a33204/page.htm"),
    ("张家口职业技术学院", "VOC", 2025, "https://www.zjkptc.edu.cn/html/961/2025-12-30/content-14350.html"),
    ("哈尔滨职业技术大学", "VOC", 2025, "https://www.hrbzy.edu.cn/xxgk/4e/da/c985a20186/page.htm"),
]


def _extract_file_param(u: str) -> str | None:
    try:
        q = urllib.parse.parse_qs(urllib.parse.urlparse(u).query)
        for k in ("file", "pdf", "url", "path", "src"):
            if k in q and q[k]:
                val = urllib.parse.unquote(q[k][0])
                if ".pdf" in val.lower() or "download" in val.lower() or "attach" in val.lower():
                    return urllib.parse.urljoin(u, val)
    except Exception:
        pass
    return None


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

    done_keys: set[str] = set()
    if DONE_UNIS_TXT.exists():
        done_keys = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    # Build target queue: explicit SPAs first, then proven career/bysjy portals missing 2024/2025
    queue: list[tuple[str, str, int, str]] = []
    seen_q: set[str] = set()
    for item in EXPLICIT_SPA_TARGETS:
        uni, grp, yr, url = item
        if yr and (uni, yr) in t1_dest:
            continue
        k = f"{uni}|{url}"
        if k in done_keys or k in seen_q:
            continue
        seen_q.add(k)
        queue.append(item)

    spa_hints = ("bysjy.com.cn", "career.", "job.", "jy.", "jyw.", "jyzd.", "xxgk.")
    portal_unis: dict[str, str] = {}
    for r in panel:
        u = r["uni_name_cn"]
        if (u, 2024) in t1_dest and (u, 2025) in t1_dest:
            continue
        if u in portal_unis:
            continue
        src = (r.get("source_url") or "").strip()
        if not src.startswith("http"):
            continue
        pu = urllib.parse.urlparse(src)
        host = pu.netloc.lower()
        if any(sh in host for sh in SKIP_HOSTS):
            continue
        if any(k in host for k in spa_hints):
            # Prefer specific list/news directory or root
            base = f"{pu.scheme}://{pu.netloc}/"
            portal_unis[u] = base

    for u, base in list(portal_unis.items())[:85]:
        rinfo = reg_map.get(u, {})
        grp = "UG" if rinfo.get("level") == "本科" else "VOC"
        k = f"{u}|{base}"
        if k in done_keys or k in seen_q:
            continue
        seen_q.add(k)
        queue.append((u, grp, 0, base))

    print(f"[AA4 PLAYWRIGHT SPA] Launching headless Chromium over {len(queue)} JS/SPA/career targets...", flush=True)

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    stats: Counter[str] = Counter()

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context(ignore_https_errors=True, user_agent=UA)
        # Speed up rendering by aborting media/fonts/images
        context.route(
            "**/*",
            lambda route: route.abort()
            if route.request.resource_type in ("image", "media", "font")
            else route.continue_(),
        )
        page = context.new_page()

        for idx, (uni, grp, def_yr, start_url) in enumerate(queue, 1):
            rinfo = reg_map.get(uni, {})
            tier = rinfo.get("uni_tier", "Regular_Undergrad" if grp == "UG" else "Vocational")
            prov = rinfo.get("province", "")
            pdf_dir = UG_PDF_DIR if grp == "UG" else VOC_PDF_DIR
            doc_dir = UG_DOC_DIR if grp == "UG" else VOC_DOC_DIR

            key = f"{uni}|{start_url}"
            hits: list[dict[str, Any]] = []
            seen_files: set[str] = set()
            found_yrs: set[int] = set()

            def _try_download(furl: str, hint: str, referer: str) -> bool:
                if not furl or furl in seen_files or any(b in hint for b in BAD_KW):
                    return False
                seen_files.add(furl)
                yr_pre = _infer_year(hint, furl) or def_yr
                if yr_pre and ((uni, yr_pre) in t1_dest or yr_pre in found_yrs):
                    return False
                try:
                    resp = sess.get(furl, headers={"Referer": referer, "User-Agent": UA}, timeout=(8, 25), verify=False, allow_redirects=True)
                    if resp.status_code != 200 or len(resp.content) < 5000:
                        return False
                    rec = save_and_parse_extended(
                        uni, grp, tier, prov, resp.url, resp.content,
                        f"{uni} {yr_pre or ''} {hint}",
                        t1_dest, pdf_dir, doc_dir,
                    )
                    if rec:
                        hits.append(rec)
                        found_yrs.add(int(rec["cohort_year"]))
                        return True
                except Exception:
                    pass
                return False

            def _visit(url: str, depth: int, hint_title: str = "") -> None:
                captured_pdfs: list[str] = []

                def _on_resp(resp):
                    try:
                        u = resp.url
                        ct = (resp.headers.get("content-type") or "").lower()
                        if "application/pdf" in ct or ".pdf" in u.lower().split("?")[0]:
                            if u not in captured_pdfs:
                                captured_pdfs.append(u)
                    except Exception:
                        pass

                page.on("response", _on_resp)
                try:
                    page.goto(url, wait_until="domcontentloaded", timeout=13000)
                    page.wait_for_timeout(1800)
                except Exception:
                    page.remove_listener("response", _on_resp)
                    return
                page.remove_listener("response", _on_resp)

                final_u = page.url
                try:
                    title = page.title() or ""
                    body_text = page.evaluate("() => (document.body ? document.body.innerText : '')") or ""
                    dom_links = page.evaluate(
                        """() => {
                            const out = [];
                            for (const a of document.querySelectorAll('a[href]')) {
                                out.push({tag:'a', href: a.href, text: (a.innerText||'').trim()});
                            }
                            for (const f of document.querySelectorAll('iframe[src], embed[src], object[data]')) {
                                out.push({tag:'frame', href: f.src || f.data || '', text: f.title || ''});
                            }
                            return out;
                        }"""
                    ) or []
                except Exception:
                    return

                # Skip obvious CAPTCHA / login walls
                if any(w in body_text[:600] for w in ("请输入验证码", "滑动验证", "请登录后查看", "统一身份认证")):
                    return

                full_hint = f"{hint_title} {title}"
                yr_page = _infer_year(full_hint + "\n" + body_text[:1000], final_u) or def_yr

                # 1. Any XHR/iframe intercepted PDFs
                got_pdf = False
                for pu in captured_pdfs:
                    if _try_download(pu, full_hint, final_u):
                        got_pdf = True

                # 2. DOM iframe/embed/pdf.js?file=... & direct PDF links
                sub_links: list[tuple[int, str, str]] = []
                for item in dom_links:
                    href = (item.get("href") or "").strip()
                    txt = (item.get("text") or "").strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    if any(b in txt for b in BAD_KW):
                        continue
                    fp_param = _extract_file_param(href)
                    if fp_param:
                        if _try_download(fp_param, f"{txt} {full_hint}", final_u):
                            got_pdf = True
                        continue
                    low = href.lower().split("?")[0]
                    if low.endswith((".pdf", ".docx", ".doc", ".zip")) or "download" in href.lower() or "attach" in href.lower():
                        if any(k in txt for k in GOOD_KW) or any(k in full_hint for k in GOOD_KW) or item.get("tag") == "frame":
                            if _try_download(href, f"{txt} {full_hint}", final_u):
                                got_pdf = True
                    elif depth == 0 and any(k in txt for k in GOOD_KW):
                        yr_l = _infer_year(txt, href) or 0
                        if yr_l and ((uni, yr_l) in t1_dest or yr_l in found_yrs):
                            continue
                        prio = 3 if yr_l in (2025, 2024, 2026) else (2 if yr_l >= 2018 else 1)
                        sub_links.append((prio, href, txt))

                # 3. Follow top rendered sub-articles
                if depth == 0 and sub_links:
                    sub_links.sort(key=lambda x: -x[0])
                    seen_s: set[str] = set()
                    for _, su, st in sub_links[:4]:
                        if su in seen_s or su == final_u or len(hits) >= 4:
                            continue
                        seen_s.add(su)
                        _visit(su, depth + 1, st)

                # 4. Rendered SPA text fallback (verbatim HTML)
                if not got_pdf and yr_page and 2018 <= yr_page <= 2026 and (uni, yr_page) not in t1_dest and yr_page not in found_yrs:
                    if len(body_text) >= 400 and any(k in body_text for k in ("毕业去向落实率", "去向落实率", "就业率")):
                        metrics, snip = parse_text_upgraded(body_text, yr_page, grp == "UG")
                        m = _norm_metrics(metrics or {})
                        if m.get("dest_rate") is not None:
                            raw_b = body_text.encode("utf-8")
                            sha = hashlib.sha256(raw_b).hexdigest()
                            safe_uni = re.sub(r"[^\w\u4e00-\u9fff]+", "", uni)[:24]
                            hp = doc_dir / f"{safe_uni}_{yr_page}_{sha[:10]}_spa.txt"
                            hp.write_bytes(raw_b)
                            hits.append({
                                "uni_name_cn": uni,
                                "group": grp,
                                "uni_tier": tier,
                                "province": prov,
                                "cohort_year": yr_page,
                                "status": "html_ok",
                                "pdf_url": final_u,
                                "pdf_path": str(hp.relative_to(ROOT)),
                                "pdf_sha256": sha,
                                "pdf_bytes": len(raw_b),
                                **m,
                                "snippet": (snip or "")[:240],
                            })
                            found_yrs.add(yr_page)

            _visit(start_url, 0, f"{uni} {def_yr or ''}")

            with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
                fd.write(key + "\n")
            if hits:
                with FETCH_JSONL.open("a", encoding="utf-8") as fw:
                    for rec in hits:
                        fw.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        stats[rec.get("status", "?")] += 1
                        print(
                            f"  [AA4-HIT] {rec['uni_name_cn']} ({rec['group']}) {rec['cohort_year']} | "
                            f"{rec['status']} | dest={rec.get('dest_rate')} | {rec.get('pdf_url', '')[-55:]}",
                            flush=True,
                        )
            if idx % 15 == 0 or idx == len(queue):
                print(
                    f"  [AA4 PROG] {idx}/{len(queue)} | elapsed={time.time() - t0:.0f}s | stats={dict(stats)}",
                    flush=True,
                )

        browser.close()

    print(f"[AA4 COMPLETE in {time.time() - t0:.1f}s] stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
