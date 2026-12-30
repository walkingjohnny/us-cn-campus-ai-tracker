#!/usr/bin/env python3
"""
campaign_y2_elite141_2025_and_gaps.py
=====================================
Campaign Y2 (Round 2 of 10-Round Sweep):
  Dedicated Elite-141 (985/211/Double-First-Class) 2025 & missing-cell deep blitz:
    1. Curated freshly discovered 2025 official URLs (中国矿业大学 2025 PDF,
       南京林业大学 2025, 南京大学 2025, 北京师范大学 2025, 北京邮电大学 2024/2025,
       厦门大学 2025, 华东理工大学 2025, 上海外国语大学, 广东石油化工学院 2025 PDF, etc.).
    2. Deep multi-subdomain crawl across ALL Elite-141 universities missing 2025 or
       2024 or any 2018-2023 cell (respecting WAF/403/412 hard boundaries strictly —
       skipping cqu/scu/hit/xzu/ppsuc WAF-blocked hosts).
    3. Also accepts official `.edu.cn` HTML employment summary pages (like 北邮就业数据
       / 清华官方就业新闻) ONLY when on official `.edu.cn` and verified with genuine
       report metrics + SHA-256 archived HTML snapshot.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import pathlib
import re
import socket
import sys
import threading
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
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
from campaign_y1_proven_portals_2025_2026_refresh import (
    _is_bad_link,
    _is_good_report_hint,
    _save_and_parse_missing,
)
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_y" / "y2"
FETCH_JSONL = OUT_DIR / "y2_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
UG_HTML_DIR = OUT_DIR / "ug_html"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# Strictly respect known WAF/412/403/timeout hard boundaries (never bypass)
SKIP_WAF_DOMAINS = {"cqu.edu.cn", "scu.edu.cn", "hit.edu.cn", "xzu.edu.cn", "ppsuc.edu.cn"}

CURATED_ELITE_SEEDS: dict[str, list[str]] = {
    "中国矿业大学": [
        "https://xxgk.cumt.edu.cn/_upload/article/files/57/4c/e7d61fec4813a02780603a8cd566/ce9f6dd5-811e-408c-b023-3af9d0600822.pdf",
        "https://xxgk.cumt.edu.cn/",
    ],
    "南京林业大学": [
        "https://gjs.njfu.edu.cn/",
        "https://xxgk.njfu.edu.cn/",
    ],
    "南京大学": [
        "https://xxgk.nju.edu.cn/16401/list.htm",
        "https://xxgk.nju.edu.cn/b3/3b/c16401a832315/page.htm",
    ],
    "北京师范大学": [
        "https://xxgk.bnu.edu.cn/xxxgkml/jxzl/gxbysjyzlndbg/index.htm",
        "https://xxgk.bnu.edu.cn/",
    ],
    "北京邮电大学": [
        "https://xxgk.bupt.edu.cn/xxgksxqd1/jxzlxx/bysdgm_jg_jyl_jylx.htm",
        "https://xxgk.bupt.edu.cn/info/1043/4422.htm",
        "https://xxgk.bupt.edu.cn/info/1101/4421.htm",
    ],
    "华东理工大学": [
        "https://shpg.ecust.edu.cn/2026/0813/c13989a192727/page.htm",
        "https://jwc.ecust.edu.cn/3948/list.htm",
    ],
    "厦门大学": [
        "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
    ],
    "上海外国语大学": [
        "https://info.shisu.edu.cn/101/list.htm",
    ],
    "广东石油化工学院": [
        "https://site.gdupt.edu.cn/xxgk/guangdongshiyouhuagongxueyuan2025jiebiyeshengjiuyezhiliangniandubaogao.pdf",
    ],
}

ELITE_SUBDOMAINS = ["xxgk", "gk", "info", "jwc", "bksy", "gjs", "shpg", "jxpg", "career", "job", "jiuye"]


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, None)
        return True
    except Exception:
        return False


def _save_html_if_report(
    uni: str,
    tier: str,
    prov: str,
    url: str,
    raw: bytes,
    hint: str,
    t1_dest_keys: set[tuple[str, int]],
) -> dict[str, Any] | None:
    if len(raw) < 1200 or _is_bad_link(hint, url):
        return None
    try:
        html = raw.decode("utf-8")
    except Exception:
        html = raw.decode("gb18030", "ignore")
    soup = BeautifulSoup(html, "html.parser")
    for t in soup(["script", "style", "noscript"]):
        t.decompose()
    txt = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
    if len(txt) < 350:
        return None
    if not any(k in txt for k in ("去向落实率", "初次毕业去向落实率", "年终毕业去向落实率", "总体就业率", "就业质量报告", "毕业生就业数据")):
        return None
    yr = _infer_year(hint + "\n" + txt[:2500], url)
    if not yr or yr < 2018 or yr > 2026 or (uni, yr) in t1_dest_keys:
        return None
    metrics, snip = parse_text_upgraded(txt, yr, True)
    if metrics.get("dest_rate") is None:
        return None
    sha = hashlib.sha256(raw).hexdigest()
    UG_HTML_DIR.mkdir(parents=True, exist_ok=True)
    fp = UG_HTML_DIR / f"{uni}_{yr}_{sha[:8]}.html"
    fp.write_bytes(raw)
    return {
        "group": "UG", "uni_name_cn": uni, "uni_tier": tier, "province": prov,
        "cohort_year": yr, "source_url": url, "sha256": sha,
        "local_archive": str(fp.relative_to(ROOT)), "raw_format": "html",
        "raw_bytes": len(raw), "status": "html_ok", "metrics": metrics,
        "audit_snippet": (snip or hint)[:120],
    }


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, UG_DOC_DIR, UG_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)

    y1mod.UG_PDF_DIR = UG_PDF_DIR
    y1mod.VOC_PDF_DIR = UG_PDF_DIR
    y1mod.UG_DOC_DIR = UG_DOC_DIR
    y1mod.VOC_DOC_DIR = UG_DOC_DIR

    reg_list = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg_list}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest_keys = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }

    done_shas: set[str] = set()
    if FETCH_JSONL.exists():
        for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done_shas.add(json.loads(ln).get("sha256", ""))
                except Exception:
                    pass

    # Build Elite-141 + curated targets
    elite_unis = [
        r for r in reg_list
        if any(t in str(r.get("uni_tier", "")) for t in ("985", "211", "DoubleFirstClass"))
    ]
    # Add curated non-elite like 广东石油化工学院
    target_names = [r["uni_name_cn"] for r in elite_unis]
    for cu in CURATED_ELITE_SEEDS:
        if cu not in target_names:
            target_names.append(cu)

    # Probe Elite-141 subdomains in parallel
    probe_jobs = []
    for u in target_names:
        r = reg_map.get(u, {})
        root_d = str(r.get("root_domain", "") or "").strip().lower()
        if not root_d or root_d in SKIP_WAF_DOMAINS:
            continue
        if root_d.endswith(".edu.cn") and root_d.count(".") >= 3:
            root_d = ".".join(root_d.split(".")[-3:])
        if not root_d.endswith(".edu.cn"):
            continue
        for p in ELITE_SUBDOMAINS:
            probe_jobs.append((u, f"{p}.{root_d}"))

    live_hosts: dict[str, list[str]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=100) as ex:
        for res in ex.map(lambda x: x if _dns_ok(x[1]) else None, probe_jobs):
            if res:
                live_hosts.setdefault(res[0], []).append(f"https://{res[1]}/")

    work = []
    for u in target_names:
        seeds = list(CURATED_ELITE_SEEDS.get(u, []))
        for h in live_hosts.get(u, []):
            if h not in seeds:
                seeds.append(h)
        if seeds:
            work.append((u, seeds[:8]))

    print(f"[Y2 ELITE-141 BLITZ] Crawling {len(work)} Elite/curated unis (20 threads)...", flush=True)
    lock = threading.Lock()
    stats = Counter()
    t0 = time.time()

    def _log(rec: dict[str, Any]):
        with lock:
            if rec["sha256"] in done_shas:
                return
            done_shas.add(rec["sha256"])
            with FETCH_JSONL.open("a", encoding="utf-8") as fout:
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
            stats[rec["status"]] += 1
            print(
                f"  [Y2-HIT] {rec['uni_name_cn']} {rec['cohort_year']} | {rec['status']} | dest={rec['metrics'].get('dest_rate')} | {rec['source_url'][:80]}",
                flush=True,
            )

    def _crawl_one(item: tuple[str, list[str]]) -> int:
        uni, seeds = item
        r = reg_map.get(uni, {})
        tier, prov = r.get("uni_tier", ""), r.get("province", "")
        sess = requests.Session()
        sess.headers.update({"User-Agent": UA})
        seen_u: set[str] = set()
        queue: list[tuple[str, str, int]] = [(u, uni, 0) for u in seeds]
        hits = 0

        while queue and len(seen_u) < 30:
            url, lbl, depth = queue.pop(0)
            if url in seen_u or depth > 2:
                continue
            seen_u.add(url)
            code, raw, _, final_u = _http_get(sess, url, timeout=(6, 15))
            if code != 200 or len(raw) < 400:
                continue
            if raw.startswith(b"%PDF") or raw.startswith(b"PK\x03\x04"):
                rec = _save_and_parse_missing(uni, "UG", tier, prov, final_u, raw, lbl, t1_dest_keys)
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

            att_cnt = 0
            for _, att_u, att_lbl in _extract_hidden_binary_urls(html, final_u)[:6]:
                h_lbl = att_lbl if att_lbl and att_lbl != "js_embed" else ptitle
                if att_u not in seen_u and _is_good_report_hint(h_lbl, att_u):
                    queue.insert(0, (att_u, h_lbl, depth + 1))
                    att_cnt += 1

            # Check official HTML employment report page if no PDF attached
            if att_cnt == 0 and any(k in (ptitle + lbl) for k in ("就业质量", "就业数据", "本科教学质量报告")):
                rec = _save_html_if_report(uni, tier, prov, final_u, raw, ptitle or lbl, t1_dest_keys)
                if rec:
                    _log(rec)
                    hits += 1

            if depth < 2:
                soup = BeautifulSoup(html, "html.parser")
                cands: list[tuple[int, str, str]] = []
                for a in soup.find_all("a", href=True):
                    txt = a.get_text(" ", strip=True)
                    href = a["href"].strip()
                    if not href or href.startswith(("javascript:", "mailto:", "#")):
                        continue
                    full = urllib.parse.urljoin(final_u, href)
                    if full in seen_u or _is_bad_link(txt, full):
                        continue
                    if not (_is_good_report_hint(txt, full) or any(k in txt for k in ("教学质量信息", "就业数据", "毕业去向", "信息公开目录"))):
                        continue
                    try:
                        h1 = urllib.parse.urlparse(final_u).netloc.lower()
                        h2 = urllib.parse.urlparse(full).netloc.lower()
                        if ".".join(h1.split(".")[-3:]) != ".".join(h2.split(".")[-3:]):
                            continue
                    except Exception:
                        continue
                    pr = 0 if any(y in (txt + full) for y in ("2026", "2025", "2024")) else 1
                    cands.append((pr, full, txt or ptitle))
                cands.sort(key=lambda x: x[0])
                for _, full, clbl in cands[:14]:
                    queue.append((full, clbl, depth + 1))
        return hits

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        list(ex.map(_crawl_one, work))
    print(f"[Y2 ELITE DONE in {time.time()-t0:.1f}s] stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    by_yr = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "html_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        if st == "pdf_no_dest":
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or not is_genuine_report_text(fp, True):
                continue
            if sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None) < 2:
                continue
        elif not has_dest:
            continue

        key = (uni, yr)
        method = f"undergrad_campaign_y2_elite_{o.get('raw_format','pdf')}"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                    by_yr[yr] += 1
                continue
            if not has_dest:
                continue
            ex.update({
                "extraction_method": method,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"Y2_elite_blitz: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_yr[yr] += 1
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
                "audit_note": f"Y2_elite_blitz: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Y2_official_elite_meta_no_headline_dest",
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
            by_yr[yr] += 1

    if added_dest + upgraded_t2 + upgraded_t1_dest + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    print(
        f"[Y2 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | by_yr={dict(by_yr.most_common(12))} | Master={len(panel)}",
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
