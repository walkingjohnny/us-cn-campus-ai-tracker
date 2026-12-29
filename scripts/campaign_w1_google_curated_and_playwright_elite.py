#!/usr/bin/env python3
"""
campaign_w1_google_curated_and_playwright_elite.py
==================================================
Campaign W (Round 3 of 3-Round Sweep):
  1. `--stage crawl`:
     Harvests ~60 newly curated Google-indexed official `.edu.cn` multi-year portals
     and 2024-2026 PDF/HTML report pages (covering 5 Zero-T1 Elite-141, 4 newly
     cracked Zero-T1 Provincial Key universities, 985/211 2025-2026 releases, and
     30+ Vocational 2024-2025 official reports).
     Uses a 2-tier engine:
       - Tier A: Fast HTTP/HTTPS + JS `showVsbpdfIframe`/`PDFObject`/`download.jsp`
         attachment extraction
       - Tier B: Headless Playwright with **live `page.on("response")` `%PDF` byte
         interception** (captures PDFs streamed inside `pdf.js` / Vue SPA / VSB
         iframe viewers like `xxgk.nju.edu.cn`, `jyb.zstu.edu.cn`, `gongkai.cqu.edu.cn`,
         `xxgk.scu.edu.cn`, `jwc.xzu.edu.cn`, `xwgk.sus.edu.cn`, `www.ncc.edu.cn`).
  2. `--stage merge`:
     Merges all verified Tier-1 official records into Master Panel + Vocational 2024-2025 table.
  3. `--stage archive_finalize`:
     Packs & uploads ALL Campaigns U + V + W (+ backfill) originals losslessly (`ZIP_STORED`)
     to Google Drive, rebuilds Unified Provenance Ledger & Drive Index, runs incremental
     P1 `School × Major × Year` expansion (both new PDFs AND any newly harvested MinerU
     Markdowns) + clean & Drive sync, and executes full audits (`finalize_campaign_f_audit.py`
     + `generate_full_completeness_audit.py`).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import time
import urllib.parse
from collections import Counter
from typing import Any

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_t1_playwright_and_backfill import (
    DRIVE_P1_CSV_ID,
    DRIVE_P1_PQ_ID,
    DRIVE_UG_ROOT,
    DRIVE_VOC_2024,
    DRIVE_VOC_2025,
    DRIVE_VOC_CSV_ID,
    DRIVE_VOC_PQ_ID,
    J3_ZIP_INDEX,
    P1_CSV,
    P1_PQ,
    _pack_upload_group,
    run_gdrive_with_retry,
)
from campaign_v1_elite_and_zerot1_breakthrough import (
    _extract_embedded_attachments,
    _http_get,
    _infer_year,
)
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_w" / "w1"
FETCH_JSONL = OUT_DIR / "w1_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# (uni_name_cn, grp, use_pw_first, list_of_official_edu_urls)
CURATED_W_SEEDS: list[tuple[str, str, bool, list[str]]] = [
    # --- Zero-T1 Elite-141 Playwright Breakthrough ---
    ("上海体育大学", "UG", True, [
        "https://xwgk.sus.edu.cn/xxgkml1/xxgkml1/xssw/xsjyfw/bysjyzlndbg.htm",
        "https://xwgk.sus.edu.cn/xxgkml1/xxgkml1/jxgl/bkjxzlbg.htm",
        "https://xwgk.sus.edu.cn/info/1250/14825.htm",
    ]),
    ("重庆大学", "UG", True, [
        "https://gongkai.cqu.edu.cn/xxgkqd/jxzlxx/gxbysjyzlndbg.htm",
        "https://gongkai.cqu.edu.cn/xxgkqd/jxzlxx/bkjxzlbg.htm",
        "https://gongkai.cqu.edu.cn/info/1237/4430.htm",
        "https://gongkai.cqu.edu.cn/info/1239/4784.htm",
    ]),
    ("四川大学", "UG", True, [
        "https://xxgk.scu.edu.cn/index/xsgl/xsjy/gxbysjyzlndbg.htm",
        "https://xxgk.scu.edu.cn/index/xsgl/xsjy.htm",
        "https://xxgk.scu.edu.cn/info/1115/6503.htm",
        "https://xxgk.scu.edu.cn/info/1115/5375.htm",
    ]),
    ("西藏大学", "UG", True, [
        "https://jwc.xzu.edu.cn/info/1008/2091.htm",
        "https://jwc.xzu.edu.cn/info/1008/1427.htm",
        "https://jwc.xzu.edu.cn/info/1008/1426.htm",
    ]),
    ("哈尔滨工业大学", "UG", True, [
        "http://xxgk.hit.edu.cn/",
    ]),
    # --- Elite-141 & 985/211 2025-2026 Releases ---
    ("厦门大学", "UG", True, [
        "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("南京大学", "UG", True, [
        "https://xxgk.nju.edu.cn/16401/list.htm",
        "https://xxgk.nju.edu.cn/b3/3b/c16401a832315/page.htm",
    ]),
    ("华东师范大学", "UG", False, [
        "https://xxgk.ecnu.edu.cn/11842/list.htm",
    ]),
    ("中国地质大学（北京）", "UG", False, [
        "https://jwc.cugb.edu.cn/zlpj/zlbg/",
    ]),
    # --- Newly Cracked Zero-T1 Provincial Key Undergrad ---
    ("浙江理工大学", "UG", True, [
        "https://jyb.zstu.edu.cn/news/view/aid/26115/tag/tzgg",
    ]),
    ("常州大学", "UG", True, [
        "https://jwc.cczu.edu.cn/jxzlw/2024/0727/c1479a368347/page.htm",
    ]),
    ("信阳师范大学", "UG", True, [
        "http://jxpg.xynu.edu.cn/zlbg.htm",
        "https://job.xynu.edu.cn/xynu/p/page/newsInfo.html?channel_code=ZYXZ&cand01=10000040820219",
    ]),
    ("西华大学", "UG", True, [
        "http://zb.xhu.edu.cn/e3/2a/c7891a189226/page.htm",
    ]),
    # --- Undergrad 2024-2026 Official Releases ---
    ("香港中文大学（深圳）", "UG", False, [
        "https://career.cuhk.edu.cn/attachment/careercuhk/ueditor/file/20260228/3244_%E9%A6%99%E6%B8%AF%E4%B8%AD%E6%96%87%E5%A4%A7%E5%AD%A6%EF%BC%88%E6%B7%B1%E5%9C%B3%EF%BC%892025%E5%B1%8A%E5%9B%BD%E5%86%85%E7%BB%9F%E6%8B%9B%E6%9C%AC%E7%A7%91%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A.pdf",
    ]),
    ("陕西科技大学", "UG", False, [
        "https://xxgk.sust.edu.cn/__local/A/0B/AA/CEAB62DD97240385CEF7742F1F5_EE14C4C6_5A007A.pdf",
    ]),
    ("湖南工商大学", "UG", False, [
        "https://pjb.hutb.edu.cn/u/cms/pgw/202503/13170209hsy3.pdf",
    ]),
    ("青岛科技大学", "UG", False, [
        "https://xxgk.qust.edu.cn/gksx/jxzl/bkjxzlbg.htm",
    ]),
    ("山东科技大学", "UG", False, [
        "https://xxgk.sdust.edu.cn/jxzl/bkjxzlbg.htm",
    ]),
    ("青岛农业大学", "UG", True, [
        "https://jw.qau.edu.cn/content/glpg/6d7b0a8a5675451aa4f51b068e7225d5",
    ]),
    ("成都体育学院", "UG", False, [
        "https://jxzlpgzx.cdsu.edu.cn/",
    ]),
    ("浙江万里学院", "UG", True, [
        "https://career.zwu.edu.cn/jyzlbg/list.htm",
        "https://career.zwu.edu.cn/4e/8c/c8883a216716/page.htm",
    ]),
    ("中国计量大学现代科技学院", "UG", True, [
        "https://jy.ldxk.edu.cn/news/view/aid/664954/tag/zcfg",
    ]),
    ("武汉科技大学", "UG", False, [
        "https://xxgk.wust.edu.cn/kjfw/jxzlxx/bkjxzlbg/bkjxzlbg.htm",
    ]),
    ("武汉工程大学", "UG", True, [
        "https://xxgk.wit.edu.cn/info/1210/8727.htm",
    ]),
    ("上海商学院", "UG", False, [
        "https://xxgk.sbs.edu.cn/xxgklm/xsswgl/bysjyzlndbg/index.htm",
    ]),
    ("榆林学院", "UG", True, [
        "https://fzghc.yulinu.edu.cn/info/1057/86470.htm",
    ]),
    ("山东工商学院", "UG", True, [
        "https://xxgk.sdtbu.edu.cn/info/1017/2933.htm",
    ]),
    ("深圳大学", "UG", False, [
        "https://xxgk.szu.edu.cn/jxzl1/bkjxzlbg.htm",
    ]),
    ("山东农业工程学院", "UG", False, [
        "https://www.sdaeu.edu.cn/xwgk/zdgkml/jxzl/bkjxzlbg.htm",
    ]),
    ("中国民航大学", "UG", True, [
        "https://www.cauc.edu.cn/xxgk2018/info/1041/1531.htm",
    ]),
    ("南京财经大学红山学院", "UG", False, [
        "http://hs.nufe.edu.cn/xxgk/category_5_33/listm.htm",
    ]),
    # --- Vocational 2024-2025 High-Value Official Portals & Direct PDFs ---
    ("广州城建职业学院", "VOC", False, [
        "https://jypd.gzccc.edu.cn/__local/E/E9/7D/8CFFB09C9F27EB57EA73FB4522B_40A3F2F6_123065.pdf",
        "https://www.gzccc.edu.cn/zlnb/zlnb2025/gzcjzyxygdzyjyzlbg_2025nd_.htm",
    ]),
    ("湖南机电职业技术学院", "VOC", False, [
        "https://www.hnjdzy.edu.cn/upload/files/2025/2/966b4f963355e643.pdf",
    ]),
    ("天津现代职业技术学院", "VOC", True, [
        "https://jw.tjmvtc.edu.cn/info/1059/1279.htm",
    ]),
    ("湖北职业技术学院", "VOC", False, [
        "https://www.hbvtc.edu.cn/rcpy/zlndbg.htm",
    ]),
    ("茂名职业技术学院", "VOC", True, [
        "https://www.mmpt.edu.cn/nbzlzdygj/info/1002/1153.htm",
    ]),
    ("遂宁职业学院", "VOC", True, [
        "https://suiningc.edu.cn/info/1091/24341.htm",
    ]),
    ("北京信息职业技术学院", "VOC", False, [
        "https://www.bitc.edu.cn/xwgk/xxgknr.htm",
        "https://www.bitc.edu.cn/info/1361/5871.htm",
    ]),
    ("荆门职业学院", "VOC", False, [
        "https://www.jmvc.edu.cn/zhiliangnianbao/",
    ]),
    ("广东职业技术学院", "VOC", True, [
        "https://www.gdpt.edu.cn/a_11/637",
    ]),
    ("广东省外语艺术职业学院", "VOC", True, [
        "https://www.gtcfla.edu.cn/info/1537/65724.htm",
    ]),
    ("深圳职业技术大学", "VOC", False, [
        "https://www.szpu.edu.cn/info/1157/22790.htm",
    ]),
    ("青岛职业技术学院", "VOC", True, [
        "https://www.qtc.edu.cn/info/1162/46441.htm",
    ]),
    ("苏州工业职业技术学院", "VOC", True, [
        "https://www.siit.edu.cn/2025/1229/c3603a109563/page.htm",
    ]),
    ("长春职业技术学院", "VOC", True, [
        "https://www.cvit.edu.cn/info/1212/2135.htm",
    ]),
    ("永城职业学院", "VOC", False, [
        "http://www.ycvc.edu.cn/info/1006/4454.htm",
    ]),
    ("顺德职业技术学院", "VOC", False, [
        "https://www.sdpt.edu.cn/index/zlnb_2025n.htm",
    ]),
    ("广东建设职业技术学院", "VOC", True, [
        "https://xxgk.gdcvi.edu.cn/gkml/jxzlxx/gzjyzlndbg/374651fac46544088f1df2463f1e2e33.htm",
    ]),
    ("山东城市建设职业学院", "VOC", True, [
        "https://www.sduc.edu.cn/info/1217/14378.htm",
    ]),
    ("黄河水利职业技术学院", "VOC", True, [
        "https://www.yrctu.edu.cn/jwc/info/1053/6026.htm",
    ]),
    ("驻马店幼儿师范高等专科学校", "VOC", False, [
        "https://zyz.edu.cn/xwgk.htm",
    ]),
    ("湖南外国语职业学院", "VOC", False, [
        "https://www.huwai.edu.cn/xxgk1/zlndbg.htm",
    ]),
    ("南宁职业技术大学", "VOC", False, [
        "https://www.nnvtu.edu.cn/xwzx/xxgk2.htm",
    ]),
    ("南京城市职业学院", "VOC", True, [
        "https://www.ncc.edu.cn/2025/1110/c5115a57715/page.htm",
    ]),
    ("江苏经贸职业技术学院", "VOC", False, [
        "https://www.jvic.edu.cn/zlgl/3332/list.htm",
    ]),
    ("泰州职业技术学院", "VOC", False, [
        "https://www.tzpc.edu.cn/51/list.htm",
    ]),
    ("四川商务职业学院", "VOC", False, [
        "https://www.scsw.edu.cn/ddb/info/1052/1844.htm",
    ]),
    ("江西职业技术大学", "VOC", True, [
        "https://jyw.jxpu.edu.cn/info/1012/2806.htm",
    ]),
    ("山东胜利职业学院", "VOC", False, [
        "http://www.sdslvc.edu.cn/ztzl/jsgcsbwz/ndzlbg.htm",
    ]),
    ("东营科技职业学院", "VOC", True, [
        "https://www.dykj.edu.cn/info/1047/5059.htm",
    ]),
    ("兰州资源环境职业技术大学", "VOC", False, [
        "https://www.lzre.edu.cn/jyjx/zlnb.htm",
    ]),
]


def _save_and_parse_pdf(
    uni: str, grp: str, tier: str, prov: str, url: str, raw: bytes, hint: str
) -> dict[str, Any] | None:
    if not raw.startswith(b"%PDF") or len(raw) < 5000:
        return None
    is_ug = grp == "UG"
    sha = hashlib.sha256(raw).hexdigest()
    out_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp = out_dir / f"{uni}_tmp_{sha[:8]}.pdf"
    tmp.write_bytes(raw)
    try:
        txt = subprocess.check_output(
            ["pdftotext", str(tmp), "-"], stderr=subprocess.DEVNULL, timeout=20
        ).decode("utf-8", "ignore")
    except Exception:
        txt = ""
    yr = _infer_year(hint + "\n" + txt[:2500], url)
    if not yr or yr < 2018 or yr > 2026:
        tmp.unlink(missing_ok=True)
        return None
    # Reject enterprise annual reports ("企业参与...人才培养报告")
    head = (hint + " " + txt[:600]).replace("\n", " ")
    if "参与" in head and "有限公司" in head and "学校" not in head[:40]:
        tmp.unlink(missing_ok=True)
        return None
    fp = out_dir / f"{uni}_{yr}_{sha[:8]}.pdf"
    if fp != tmp:
        tmp.rename(fp)
    if len(txt.strip()) < 800:
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
            "raw_bytes": len(raw), "status": "pdf_scanned", "metrics": {},
            "audit_snippet": hint[:120],
        }
    metrics, snip = parse_text_upgraded(txt, yr, is_ug)
    st = "pdf_ok" if metrics.get("dest_rate") is not None else "pdf_no_dest"
    return {
        "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
        "cohort_year": yr, "source_url": url, "sha256": sha,
        "local_archive": str(fp.relative_to(ROOT)), "raw_format": "pdf",
        "raw_bytes": len(raw), "status": st, "metrics": metrics,
        "audit_snippet": (snip or hint)[:120],
    }


def stage_crawl(mode: str = "all") -> int:
    import concurrent.futures
    import threading

    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)

    reg_list = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg_list}
    alias = {
        "深圳职业技术大学": "深圳职业技术学院",
        "南宁职业技术大学": "南宁职业技术学院",
        "江西职业技术大学": "九江职业技术学院",
        "兰州资源环境职业技术大学": "兰州资源环境职业技术学院",
    }

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})

    done_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    pw_targets: list[tuple[str, str, str, str, str, str]] = []
    logged = 0
    lock = threading.Lock()

    def _log(rec: dict[str, Any]):
        nonlocal logged
        with lock:
            if rec["sha256"] in done_shas:
                return
            done_shas.add(rec["sha256"])
            with FETCH_JSONL.open("a", encoding="utf-8") as fout:
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
            logged += 1
            print(
                f"  [W-HIT] {rec['uni_name_cn']} {rec['cohort_year']} | {rec['status']} | dest={rec['metrics'].get('dest_rate')} | {rec['source_url'][:85]}",
                flush=True,
            )

    def _crawl_http_one(item: tuple[str, str, bool, list[str]]) -> list[tuple[str, str, str, str, str, str]]:
        uni_raw, grp, use_pw, seeds = item
        uni = uni_raw if uni_raw in reg_map else alias.get(uni_raw, uni_raw)
        r = reg_map.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")
        local_sess = requests.Session()
        local_sess.headers.update({"User-Agent": UA})
        local_pw: list[tuple[str, str, str, str, str, str]] = []
        seen_u: set[str] = set()
        queue: list[tuple[str, str, int]] = [(u, uni_raw, 0) for u in seeds]

        while queue and len(seen_u) < 25:
            url, lbl, depth = queue.pop(0)
            if url in seen_u or depth > 2:
                continue
            seen_u.add(url)
            if use_pw and depth == 0 and not url.lower().endswith(".pdf"):
                local_pw.append((uni, grp, tier, prov, url, lbl))

            code, raw, ctype, final_u = _http_get(local_sess, url, timeout=(6, 12))
            if code != 200 or len(raw) < 400:
                if depth == 0 and not use_pw:
                    local_pw.append((uni, grp, tier, prov, url, lbl))
                continue

            if raw.startswith(b"%PDF"):
                rec = _save_and_parse_pdf(uni, grp, tier, prov, final_u, raw, lbl)
                if rec:
                    _log(rec)
                continue

            try:
                html = raw.decode("utf-8")
            except Exception:
                html = raw.decode("gb18030", "ignore")
            tm = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
            ptitle = re.sub(r"\s+", " ", tm.group(1)).strip() if tm else lbl

            atts = _extract_embedded_attachments(html, final_u)
            bin_queued = 0
            for att_u, att_lbl in atts[:20]:
                if att_u in seen_u:
                    continue
                if "企业" in att_lbl and "参与" in att_lbl:
                    continue
                low = att_u.lower()
                is_bin = any(k in low for k in (".pdf", "download.jsp", "downloadattachurl", "infofile_download", "virtual_attach_file", "__local/", "_upload/"))
                if is_bin:
                    queue.insert(0, (att_u, att_lbl or ptitle, depth + 1))
                    bin_queued += 1
                elif depth < 2 and any(k in (att_lbl + att_u) for k in ("就业质量", "本科教学质量", "质量年度报告", "质量报告", "毕业生的规模", "就业率", "zlnb", "bkjxzl")):
                    queue.append((att_u, att_lbl, depth + 1))
            if bin_queued == 0 and depth <= 1 and any(k in html.lower() for k in ("pdfjs", "pdfviewer", "showvsbpdfiframe", "pdfobject", "viewer.html", "vue", "webpack")):
                local_pw.append((uni, grp, tier, prov, final_u, ptitle))
        return local_pw

    # Pass 1: Parallel HTTP crawl (10 threads)
    if mode in ("all", "http_rest"):
        subset = CURATED_W_SEEDS[25:] if mode == "http_rest" else CURATED_W_SEEDS
        print(f"[W-1 PASS 1 HTTP] Parallel crawling {len(subset)} curated portals (10 threads)...", flush=True)
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            for lpw in ex.map(_crawl_http_one, subset):
                pw_targets.extend(lpw)
        print(f"[W-1 PASS 1 HTTP DONE] logged={logged} | pw_targets={len(pw_targets)}", flush=True)

    if mode == "pw_only":
        for uni_raw, grp, use_pw, seeds in CURATED_W_SEEDS:
            if not use_pw:
                continue
            uni = uni_raw if uni_raw in reg_map else alias.get(uni_raw, uni_raw)
            r = reg_map.get(uni, {})
            tier, prov = r.get("uni_tier", ""), r.get("province", "")
            for u in seeds:
                if not u.lower().endswith(".pdf"):
                    pw_targets.append((uni, grp, tier, prov, u, uni_raw))

    # Pass 2: Headless Playwright with LIVE `%PDF` network interception!
    if mode in ("all", "pw_only") and pw_targets:
        from playwright.sync_api import sync_playwright

        seen_pw: set[str] = set()
        uniq_pw = []
        for t in pw_targets:
            if t[4] not in seen_pw:
                seen_pw.add(t[4])
                uniq_pw.append(t)

        print(f"[W-1 PASS 2 PLAYWRIGHT] Rendering {len(uniq_pw)} pages with live PDF network capture...", flush=True)
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            ctx = browser.new_context(ignore_https_errors=True, user_agent=UA)
            page = ctx.new_page()

            for idx, (uni, grp, tier, prov, url, lbl) in enumerate(uniq_pw, 1):
                captured_pdfs: list[tuple[str, bytes]] = []

                def _on_resp(resp, _cap=captured_pdfs):
                    try:
                        if resp.status == 200:
                            ct = (resp.headers.get("content-type") or "").lower()
                            u = resp.url
                            if "pdf" in ct or u.lower().endswith(".pdf") or "download.jsp" in u.lower() or "downloadattachurl" in u.lower():
                                body = resp.body()
                                if body.startswith(b"%PDF") and len(body) >= 5000:
                                    _cap.append((u, body))
                    except Exception:
                        pass

                page.on("response", _on_resp)
                try:
                    page.goto(url, wait_until="domcontentloaded", timeout=22000)
                    page.wait_for_timeout(3500)
                    ptitle = page.title() or lbl
                    html = page.content()

                    # Save any intercepted PDFs immediately
                    for pdf_u, pdf_b in captured_pdfs:
                        rec = _save_and_parse_pdf(uni, grp, tier, prov, pdf_u, pdf_b, ptitle)
                        if rec:
                            _log(rec)

                    # Also check DOM links & rendered attachments via HTTP with browser cookies!
                    atts = _extract_embedded_attachments(html, page.url)
                    # Collect sub-article pages for multi-year list pages (e.g. xwgk.sus, gongkai.cqu, xxgk.scu, gk.xmu, xxgk.nju)
                    sub_articles: list[tuple[str, str]] = []
                    for att_u, att_lbl in atts[:20]:
                        if "企业" in att_lbl and "参与" in att_lbl:
                            continue
                        low = att_u.lower()
                        if any(k in low for k in (".pdf", "download.jsp", "downloadattachurl", "infofile_download")):
                            code, raw, _, fu = _http_get(sess, att_u, timeout=(7, 16))
                            if code == 200 and raw.startswith(b"%PDF"):
                                rec = _save_and_parse_pdf(uni, grp, tier, prov, fu, raw, att_lbl or ptitle)
                                if rec:
                                    _log(rec)
                        elif any(k in att_lbl for k in ("2025", "2024", "2023", "2022", "2021", "2020", "2019", "2018")) and any(k in att_lbl for k in ("就业质量", "本科教学质量", "质量报告", "质量年度报告", "毕业生的规模")):
                            sub_articles.append((att_u, att_lbl))

                    # Follow up to 6 sub-article pages inside Playwright to intercept their embedded PDFs!
                    for sub_u, sub_lbl in sub_articles[:6]:
                        if sub_u in seen_pw:
                            continue
                        seen_pw.add(sub_u)
                        captured_pdfs.clear()
                        try:
                            page.goto(sub_u, wait_until="domcontentloaded", timeout=18000)
                            page.wait_for_timeout(3000)
                            for pdf_u, pdf_b in captured_pdfs:
                                rec = _save_and_parse_pdf(uni, grp, tier, prov, pdf_u, pdf_b, sub_lbl)
                                if rec:
                                    _log(rec)
                            sub_html = page.content()
                            for a_u, a_l in _extract_embedded_attachments(sub_html, page.url)[:6]:
                                low2 = a_u.lower()
                                if any(k in low2 for k in (".pdf", "download.jsp", "downloadattachurl", "infofile_download")):
                                    c2, r2, _, fu2 = _http_get(sess, a_u, timeout=(7, 16))
                                    if c2 == 200 and r2.startswith(b"%PDF"):
                                        rec = _save_and_parse_pdf(uni, grp, tier, prov, fu2, r2, sub_lbl)
                                        if rec:
                                            _log(rec)
                        except Exception:
                            continue
                except Exception:
                    pass
                finally:
                    page.remove_listener("response", _on_resp)
                if idx % 10 == 0 or idx == len(uniq_pw):
                    print(f"  [W-1 PW {idx}/{len(uniq_pw)}] total_logged={logged}", flush=True)
            browser.close()

    print(f"[W-1 CRAWL DONE] total_logged={logged}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = added_meta = upgraded_t1_dest = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "html_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        if st == "pdf_no_dest":
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or not is_genuine_report_text(fp, is_ug):
                continue
            if sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None) < 2:
                continue
        elif not has_dest:
            continue

        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_w1_{o.get('raw_format','pdf')}"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                continue
            if not has_dest:
                continue
            ex.update(
                {
                    "extraction_method": method,
                    "source_url": o["source_url"],
                    "sha256": o["sha256"],
                    "local_archive": o["local_archive"],
                    "raw_format": o.get("raw_format", "pdf"),
                    "raw_bytes": o.get("raw_bytes", 0),
                    "audit_note": f"W1_curated_pw: {str(o.get('audit_snippet',''))[:120]}",
                }
            )
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"W1_curated_pw: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "W1_official_report_meta_no_headline_dest",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            if has_dest:
                added_dest += 1
            else:
                added_meta += 1
            by_gy[(o["group"], yr)] += 1

        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append(
                {
                    "uni_name_cn": uni,
                    "province": o.get("province", ""),
                    "cohort_year": yr,
                    "dest_rate": m.get("dest_rate"),
                    "total_graduates": m.get("total_graduates"),
                    "monthly_income_rmb": m.get("monthly_income_rmb"),
                    "major_match_rate": m.get("major_match_rate"),
                    "employer_satisfaction": m.get("employer_satisfaction"),
                    "source_url": o["source_url"],
                    "sha256": o["sha256"],
                    "local_archive": o["local_archive"],
                    "extraction_method": method,
                }
            )

    if added_dest + upgraded_t2 + added_meta + upgraded_t1_dest > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[W-1 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def _archive_tag(tag: str, zip_index: dict[str, Any]) -> None:
    c_dir = ROOT / "data" / f"campaign_{tag}"
    if not c_dir.exists():
        return
    z_dir = ROOT / "data" / f"campaign_{tag}_gdrive_zips"
    z_dir.mkdir(parents=True, exist_ok=True)
    m_path = z_dir / "uploaded_manifest.json"

    import campaign_j3_provenance_and_archive as j3mod
    j3mod.ZIP_DIR = z_dir
    j3mod.MANIFEST_JSON = m_path
    manifest = json.loads(m_path.read_text(encoding="utf-8")) if m_path.exists() else {}

    all_pdfs = list(c_dir.rglob("*.pdf"))
    voc_pdfs = [p for p in all_pdfs if any("voc_pdfs" in pt for pt in p.parts)]
    ug_pdfs = [p for p in all_pdfs if p not in voc_pdfs]
    voc_2024 = [p for p in voc_pdfs if "_2024_" in p.name]
    voc_2025 = [p for p in voc_pdfs if "_2024_" not in p.name]
    html_doc_docx = list(c_dir.rglob("*.html")) + list(c_dir.rglob("*.docx")) + list(c_dir.rglob("*.doc"))

    print(
        f"[ARCHIVE campaign_{tag}] UG/BF_PDFs={len(ug_pdfs)} | VOC_2024={len(voc_2024)} | VOC_2025={len(voc_2025)} | HTML_DOC_DOCX={len(html_doc_docx)}",
        flush=True,
    )
    if ug_pdfs:
        _pack_upload_group(ug_pdfs, f"campaign_{tag}_undergrad_official_pdfs", "pdfs", DRIVE_UG_ROOT, manifest, zip_index)
    if voc_2024:
        _pack_upload_group(voc_2024, f"campaign_{tag}_vocational_2024_official_pdfs", "pdfs", DRIVE_VOC_2024, manifest, zip_index)
    if voc_2025:
        _pack_upload_group(voc_2025, f"campaign_{tag}_vocational_2025_official_pdfs", "pdfs", DRIVE_VOC_2025, manifest, zip_index)
    if html_doc_docx:
        _pack_upload_group(html_doc_docx, f"campaign_{tag}_official_html_doc_docx_snapshots", "files", DRIVE_UG_ROOT, manifest, zip_index)


def stage_archive_finalize() -> int:
    zip_index = json.loads(J3_ZIP_INDEX.read_text(encoding="utf-8")) if J3_ZIP_INDEX.exists() else {}
    for tag in ("u", "v", "w"):
        _archive_tag(tag, zip_index)
    J3_ZIP_INDEX.write_text(json.dumps(zip_index, ensure_ascii=False), encoding="utf-8")

    # Rebuild Unified Provenance Ledger & Drive Index
    subprocess.run(["python3", str(ROOT / "scripts/campaign_j3_provenance_and_archive.py"), "--stage", "build_ledger"], check=True)

    # Incremental P1 micro-panel expansion across V & W PDFs
    for tag in ("v", "w"):
        c_dir = ROOT / "data" / f"campaign_{tag}"
        if c_dir.exists() and list(c_dir.rglob("*.pdf")):
            subprocess.run(
                ["python3", str(ROOT / "scripts/p1_extract_cn_major_year_panel.py"), "--incremental", "--only-dir", f"data/campaign_{tag}"],
                check=True,
            )
    # Also re-run MinerU Markdown P1 extractor in case new batches finished
    subprocess.run(["python3", str(ROOT / "scripts/campaign_u1_mineru_p1_and_nodest_rescue.py"), "--stage", "mineru_p1"], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/p1_clean_and_verify_major_panel.py")], check=True)

    # Polite Drive table sync (8s spacing)
    for fid, fpath in [
        (DRIVE_P1_PQ_ID, P1_PQ),
        (DRIVE_P1_CSV_ID, P1_CSV),
        (DRIVE_VOC_PQ_ID, VOC_PQ),
        (DRIVE_VOC_CSV_ID, VOC_CSV),
    ]:
        out = run_gdrive_with_retry(["gdrive", "mutate", "update", fid, str(fpath)], max_attempts=6)
        print(f"  [Drive Sync] {fpath.name} -> {out}", flush=True)
        time.sleep(8)

    subprocess.run(["python3", str(ROOT / "scripts/finalize_campaign_f_audit.py")], check=True)
    subprocess.run(["python3", str(ROOT / "scripts/generate_full_completeness_audit.py")], check=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge", "archive_finalize"], required=True)
    ap.add_argument("--mode", choices=["all", "http_rest", "pw_only"], default="all")
    args = ap.parse_args()
    if args.stage == "crawl":
        return stage_crawl(mode=args.mode)
    if args.stage == "merge":
        return stage_merge()
    if args.stage == "archive_finalize":
        return stage_archive_finalize()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
