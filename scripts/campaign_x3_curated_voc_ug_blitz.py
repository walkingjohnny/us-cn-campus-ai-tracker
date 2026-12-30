#!/usr/bin/env python3
"""
campaign_x3_curated_voc_ug_blitz.py
===================================
Campaign X3 (Round 3 of 5-Round Sweep):
  Parallel 12-thread harvest of 55+ newly curated Google-indexed official `.edu.cn`
  portals discovered in Waves 1-5:
    - 30+ Vocational 2024-2025 official multi-year portals & PDFs across 18 provinces
    - 25+ Zero-T1 Regular Undergrad (incl. domain-changed/upgraded universities like
      吉林化工大学 jluct.edu.cn, 桂林医科大学 glmu.edu.cn, 陕西学前师范学院 snsy.edu.cn,
      兰州工业学院 lzit.edu.cn, 新疆工程学院 xjie.edu.cn, 南京工程学院 info.njit.edu.cn,
      吉林工程技术师范学院 xxgk.jlenu.edu.cn, 新余学院, 三江学院) & Elite-141 2025
      releases (华东师范大学 2025届, 华东理工大学, 中央音乐学院, 哈尔滨音乐学院).
  Upgraded attachment extractor handles `.pdf`, `.docx`, `virtual_attach_file.vsb`,
  `storage/download.jsp`, `DownloadAttachUrl`, `showVsbpdfIframe`, `PDFObject.embed`.
"""

from __future__ import annotations

import argparse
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
import zipfile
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
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_x" / "x3"
FETCH_JSONL = OUT_DIR / "x3_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

CURATED_X3_SEEDS: list[tuple[str, str, list[str]]] = [
    # --- Newly Cracked Zero-T1 Regular Undergrad + Domain-Changed Universities ---
    ("吉林化工学院", "UG", [
        "https://www.jluct.edu.cn/xxgk1/jxzlxx.htm",
    ]),
    ("新疆工程学院", "UG", [
        "https://www.xjie.edu.cn/list.jsp?urltype=tree.TreeTempUrl&wbtreeid=1061",
        "https://www.xjie.edu.cn/content.jsp?urltype=news.NewsContentUrl&wbtreeid=1061&wbnewsid=15808",
        "https://www.xjie.edu.cn/content.jsp?urltype=news.NewsContentUrl&wbtreeid=1061&wbnewsid=14422",
        "https://www.xjie.edu.cn/content.jsp?urltype=news.NewsContentUrl&wbtreeid=1061&wbnewsid=13975",
        "https://www.xjie.edu.cn/content.jsp?urltype=news.NewsContentUrl&wbtreeid=1061&wbnewsid=13625",
    ]),
    ("南京工程学院", "UG", [
        "https://info.njit.edu.cn/gksx/jxzl/bysjyzlbg.htm",
        "https://info.njit.edu.cn/",
    ]),
    ("兰州工业学院", "UG", [
        "https://zgc.lzit.edu.cn/info/1018/2177.htm",
        "https://zgc.lzit.edu.cn/",
    ]),
    ("吉林工程技术师范学院", "UG", [
        "https://xxgk.jlenu.edu.cn/jxzlxx.htm",
    ]),
    ("新余学院", "UG", [
        "http://www.xyc.edu.cn/xxgkw/jxzl.htm",
    ]),
    ("陕西学前师范学院", "UG", [
        "https://xxgk.snsy.edu.cn/info/1045/1897.htm",
        "https://xxgk.snsy.edu.cn/",
    ]),
    ("桂林医学院", "UG", [
        "https://www.glmu.edu.cn/xxgkw/gkml/jxzl.htm",
    ]),
    ("三江学院", "UG", [
        "https://www.sju.edu.cn/bkjxgzshpg/7292/list.htm",
    ]),
    ("南京航空航天大学金城学院", "UG", [
        "https://xb.nhjcxy.edu.cn/xxgk/xxgkzn/webinfo/2023/11/1000000000002052.htm",
    ]),
    # --- High-Value Undergrad & Elite-141 2024-2026 Releases ---
    ("华东师范大学", "UG", [
        "https://xxgk.ecnu.edu.cn/fb/41/c29049a785217/page.htm",
        "https://xxgk.ecnu.edu.cn/11842/list.htm",
    ]),
    ("华东理工大学", "UG", [
        "https://jwc.ecust.edu.cn/3948/list.htm",
    ]),
    ("中央音乐学院", "UG", [
        "https://www.ccom.edu.cn/jgk/dzgljg/xsjyzdzx/jyzlbg.htm",
    ]),
    ("哈尔滨音乐学院", "UG", [
        "https://www.hrbcm.edu.cn/xxgk1/jxzlxx.htm",
    ]),
    ("贵州商学院", "UG", [
        "https://www.gzcc.edu.cn/jypgzx/",
    ]),
    ("上海立信会计金融学院", "UG", [
        "https://www.lixin.edu.cn/wcm.files/upload/CMSnewjr/202603/202603031149056.pdf",
    ]),
    ("齐鲁师范学院", "UG", [
        "https://xxgkn.qlnu.edu.cn/info/1047/95611.htm",
    ]),
    ("桂林理工大学", "UG", [
        "https://xxgk.glut.edu.cn/info/1048/2720.htm",
    ]),
    ("山东科技大学", "UG", [
        "https://xxgk.sdust.edu.cn/info/1023/2005.htm",
        "https://xxgk.sdust.edu.cn/info/1065/2006.htm",
    ]),
    ("陕西科技大学", "UG", [
        "https://xxgk.sust.edu.cn/jxzlxx/bkjxzlbg.htm",
    ]),
    ("重庆文理学院", "UG", [
        "https://www.cqwu.edu.cn/channel_25628.html",
    ]),
    ("山东农业工程学院", "UG", [
        "https://www.sdaeu.edu.cn/xwgk/info/1042/2720.htm",
    ]),
    # --- Multi-Province Vocational 2024-2025 Blitz (30+ Official Portals) ---
    ("浙江经贸职业技术学院", "VOC", [
        "https://www.zjiet.edu.cn/2025/1229/c109a63975/page.htm",
    ]),
    ("安徽警官职业学院", "VOC", [
        "https://www.ahjgxy.edu.cn/32/list.htm",
    ]),
    ("浙江安防职业技术学院", "VOC", [
        "https://www.zjcst.edu.cn/wap/Col/Col83/Index.html",
    ]),
    ("山东特殊教育职业学院", "VOC", [
        "https://www.sdse.edu.cn/jwc/info/1152/1699.htm",
    ]),
    ("山东信息职业技术学院", "VOC", [
        "https://gongkai.sdcit.edu.cn/jxzlndbg/index.jhtml",
    ]),
    ("山东轻工职业学院", "VOC", [
        "http://improve.sdlivc.edu.cn/",
    ]),
    ("山西省财政税务专科学校", "VOC", [
        "https://www.sxftc.edu.cn/xxgk1.htm",
    ]),
    ("湛江幼儿师范专科学校", "VOC", [
        "https://www.zhjpec.edu.cn/contentList?id=zhjpec_news-382",
    ]),
    ("广东创新科技职业学院", "VOC", [
        "http://www.gdcxxy.edu.cn/cxxy/ndbg/index.html",
    ]),
    ("成都航空职业技术学院", "VOC", [
        "https://www.cap.edu.cn/info/1651/178391.htm",
    ]),
    ("辽宁铁道职业技术学院", "VOC", [
        "https://www.lntdxy.edu.cn/zlglc/info/1038/1483.htm",
    ]),
    ("黑龙江职业学院", "VOC", [
        "https://hljp.edu.cn/info/1131/18736.htm",
    ]),
    ("辽宁职业学院", "VOC", [
        "https://www.lnvc.edu.cn:98/news-list-zlbg.html",
    ]),
    ("辽宁石化职业技术学院", "VOC", [
        "https://www.lnpc.edu.cn/xykx/listm.htm",
    ]),
    ("山东文化产业职业学院", "VOC", [
        "https://jwc.sdcivc.edu.cn/docs/2025-02/7fc9bad8629c4698b0e1d0ce0c61b8ea.pdf",
    ]),
    ("山东胜利职业学院", "VOC", [
        "http://www.sdslvc.edu.cn/info/1177/17170.htm",
    ]),
    ("山东城市服务职业学院", "VOC", [
        "https://www.sdcs.edu.cn/information/info/1031/1775.htm",
    ]),
    ("河南质量工程职业学院", "VOC", [
        "https://www.zlxy.edu.cn/jwc/info/1222/3601.htm",
    ]),
    ("河北工业职业技术大学", "VOC", [
        "https://www.hbcit.edu.cn/info/1003/12513.htm",
    ]),
    ("陕西能源职业技术学院", "VOC", [
        "http://www.snein.edu.cn/jxzlkzzx_new/jxzl/zlnb.htm",
    ]),
    ("嘉兴职业技术学院", "VOC", [
        "https://www.jxvtc.edu.cn/info/1431/2752.htm",
    ]),
    ("张家口职业技术学院", "VOC", [
        "https://www.zjkptc.edu.cn/html/961/2025-12-30/content-14350.html",
    ]),
    ("上海科学技术职业学院", "VOC", [
        "https://xxgk.scst.edu.cn/74/34/c2285a29748/pagem.htm",
    ]),
    ("长江工程职业技术学院", "VOC", [
        "https://zlglc.cjit.edu.cn/info/1107/2628.htm",
        "https://zlglc.cjit.edu.cn/info/1107/2458.htm",
    ]),
    ("茂名职业技术学院", "VOC", [
        "https://www.mmpt.edu.cn/nbzlzdygj/info/1002/1163.htm",
    ]),
    ("山东商业职业技术学院", "VOC", [
        "https://www.sict.edu.cn/jg_bgs/jxzl/ndbg/2025/0522/56691.html",
    ]),
    ("江苏经贸职业技术学院", "VOC", [
        "https://www.jvic.edu.cn/fgc/2025/1110/c5204a139033/page.htm",
    ]),
    ("珠海城市职业技术学院", "VOC", [
        "https://www.zhcpt.edu.cn/xygl/zlnb.htm",
        "https://www.zhcpt.edu.cn/info/2058/86788.htm",
    ]),
    ("贵州健康职业学院", "VOC", [
        "https://www.gzjkzy.edu.cn/html/867/",
    ]),
    ("武汉外语外事职业学院", "VOC", [
        "http://www.wifa.edu.cn/xxgkw/",
    ]),
    ("承德护理职业学院", "VOC", [
        "https://www.cdnvc.edu.cn/xxgk2/dwzwgk.htm",
    ]),
    ("浙江工商职业技术学院", "VOC", [
        "https://www.zbti.edu.cn/",
    ]),
]


def _save_and_parse(uni: str, grp: str, tier: str, prov: str, url: str, raw: bytes, hint: str) -> dict[str, Any] | None:
    is_ug = grp == "UG"
    sha = hashlib.sha256(raw).hexdigest()

    if raw.startswith(b"%PDF") and len(raw) >= 5000:
        out_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        tmp = out_dir / f"{uni}_tmp_{sha[:8]}.pdf"
        tmp.write_bytes(raw)
        try:
            txt = subprocess.check_output(["pdftotext", str(tmp), "-"], stderr=subprocess.DEVNULL, timeout=18).decode("utf-8", "ignore")
        except Exception:
            txt = ""
        yr = _infer_year(hint + "\n" + txt[:2500], url)
        if not yr or yr < 2018 or yr > 2026:
            tmp.unlink(missing_ok=True)
            return None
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

    if raw.startswith(b"PK\x03\x04") and len(raw) >= 4000:
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                if "word/document.xml" not in zf.namelist():
                    return None
                txt = re.sub(r"<[^>]+>", " ", zf.read("word/document.xml").decode("utf-8", "ignore"))
        except Exception:
            return None
        yr = _infer_year(hint + "\n" + txt[:2500], url)
        if not yr or yr < 2018 or yr > 2026:
            return None
        metrics, snip = parse_text_upgraded(txt, yr, is_ug)
        if metrics.get("dest_rate") is None:
            return None
        out_dir = UG_DOC_DIR if is_ug else VOC_DOC_DIR
        out_dir.mkdir(parents=True, exist_ok=True)
        fp = out_dir / f"{uni}_{yr}_{sha[:8]}.docx"
        fp.write_bytes(raw)
        return {
            "group": grp, "uni_name_cn": uni, "uni_tier": tier, "province": prov,
            "cohort_year": yr, "source_url": url, "sha256": sha,
            "local_archive": str(fp.relative_to(ROOT)), "raw_format": "docx",
            "raw_bytes": len(raw), "status": "docx_ok", "metrics": metrics,
            "audit_snippet": (snip or hint)[:120],
        }
    return None


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    alias = {
        "河北工业职业技术大学": "河北工业职业技术学院",
        "成都航空职业技术大学": "成都航空职业技术学院",
    }
    done_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    lock = threading.Lock()
    logged = 0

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
                f"  [X3-HIT] {rec['uni_name_cn']} {rec['cohort_year']} | {rec['status']} | dest={rec['metrics'].get('dest_rate')} | {rec['source_url'][:85]}",
                flush=True,
            )

    def _crawl_one(item: tuple[str, str, list[str]]) -> int:
        uni_raw, grp, seeds = item
        uni = uni_raw if uni_raw in reg_map else alias.get(uni_raw, uni_raw)
        r = reg_map.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")
        sess = requests.Session()
        sess.headers.update({"User-Agent": UA})
        seen_u: set[str] = set()
        queue: list[tuple[str, str, int]] = [(u, uni_raw, 0) for u in seeds]
        hits = 0

        while queue and len(seen_u) < 30:
            url, lbl, depth = queue.pop(0)
            if url in seen_u or depth > 2:
                continue
            seen_u.add(url)
            code, raw, _, final_u = _http_get(sess, url, timeout=(6, 14))
            if code != 200 or len(raw) < 400:
                continue
            if raw.startswith(b"%PDF") or raw.startswith(b"PK\x03\x04"):
                rec = _save_and_parse(uni, grp, tier, prov, final_u, raw, lbl)
                if rec:
                    _log(rec)
                    hits += 1
                continue

            try:
                html = raw.decode("utf-8")
            except Exception:
                html = raw.decode("gb18030", "ignore")
            tm = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
            ptitle = re.sub(r"\s+", " ", tm.group(1)).strip() if tm else lbl

            # Hidden binary attachments (virtual_attach_file.vsb, download.jsp, showVsbpdfIframe, .pdf, .docx)
            for _, att_u, att_lbl in _extract_hidden_binary_urls(html, final_u):
                if att_u not in seen_u:
                    queue.insert(0, (att_u, att_lbl or ptitle, depth + 1))

            # Follow relevant article links from list pages
            if depth < 2:
                soup = BeautifulSoup(html, "html.parser")
                for a in soup.find_all("a", href=True):
                    txt = a.get_text(" ", strip=True)
                    if "企业" in txt and "参与" in txt:
                        continue
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    full = urllib.parse.urljoin(final_u, href)
                    if full in seen_u:
                        continue
                    if any(k in (txt + full) for k in ("就业质量", "本科教学质量", "质量年度报告", "质量报告", "质量年报", "bkjxzl", "jyzl", "zlnb")):
                        queue.append((full, txt or ptitle, depth + 1))
        return hits

    print(f"[X3 CURATED BLITZ] Crawling {len(CURATED_X3_SEEDS)} curated portals across 12 threads...", flush=True)
    t0 = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        list(ex.map(_crawl_one, CURATED_X3_SEEDS))
    print(f"[X3 CRAWL DONE in {time.time()-t0:.1f}s] total_logged={logged}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "pdf_no_dest"):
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
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_x3_{o.get('raw_format','pdf')}"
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
                    "audit_note": f"X3_curated: {str(o.get('audit_snippet',''))[:120]}",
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
                "audit_note": f"X3_curated: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "X3_official_report_meta_no_headline_dest",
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

    if added_dest + upgraded_t2 + upgraded_t1_dest + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(
        f"[X3 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "crawl":
        return stage_crawl()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
