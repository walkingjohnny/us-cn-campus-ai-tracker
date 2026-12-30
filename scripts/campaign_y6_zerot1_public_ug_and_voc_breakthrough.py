#!/usr/bin/env python3
"""
campaign_y6_zerot1_public_ug_and_voc_breakthrough.py
====================================================
Campaign Y6 (Round 6 of 10-Round Sweep):
  Full-coverage Zero-T1 breakthrough sweep across ALL remaining Zero-T1 universities
  in the MOE registry (192 UG + 72 VOC = 264 unis), combining:
    1. Renamed-university domain aliases (e.g. 新乡医学院->hamu.edu.cn, 潍坊医学院->sdsmu.edu.cn,
       滨州学院->sdua.edu.cn, 蚌埠医学院->bbmu.edu.cn, 赣南医学院->gmu.edu.cn,
       桂林医学院->glmu.edu.cn, 海南医学院->muha.edu.cn, 重庆科技学院->cqust.edu.cn, etc.).
    2. Untapped Wave-4 quality/evaluation/planning subdomain DNS discovery
       (zlglbgs, jyzlpg, jxzlpgzx, zpzx, fzghc, zlfzc, gpzx, dzb, xxgkw, ddpg, zgb,
       zlb, pgb, pjc, pjzx, ddzx, jxc, jyb, jyc, jyxx, jyzdzx, gkxx, zwgk, yb, bgs,
       ghb, ghc, fzgh, bkjx, bks, bksy, shpg, jxzlbzzx, zlbzzx, jxzlzx, jxpjzx,
       zljkzx, zlbz, jxpgzx, xxgk, jwc, job, zsjy, jiuye, www) with wildcard-DNS filtering.
    3. Deep CMS + hidden VSB/pdfjs/ueditor attachment harvesting, strictly primary-source only.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import random
import socket
import string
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

from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_v1_elite_and_zerot1_breakthrough import _http_get, _infer_year
from campaign_x2_hidden_vsb_pdf_harvester import _extract_hidden_binary_urls
import campaign_y1_proven_portals_2025_2026_refresh as y1mod
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"

OUT_DIR = ROOT / "data" / "campaign_y" / "y6"
FETCH_JSONL = OUT_DIR / "y6_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
UG_DOC_DIR = OUT_DIR / "ug_docs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
VOC_DOC_DIR = OUT_DIR / "voc_docs"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SKIP_WAF_DOMAINS = {"cqu.edu.cn", "scu.edu.cn", "hit.edu.cn", "xzu.edu.cn", "ppsuc.edu.cn"}

RENAME_DOMAIN_ALIASES: dict[str, list[str]] = {
    "新乡医学院": ["hamu.edu.cn", "xxmu.edu.cn"],
    "潍坊医学院": ["sdsmu.edu.cn", "wfmc.edu.cn"],
    "滨州学院": ["sdua.edu.cn", "bzu.edu.cn"],
    "蚌埠医学院": ["bbmu.edu.cn", "bbmc.edu.cn"],
    "赣南医学院": ["gmu.edu.cn"],
    "桂林医学院": ["glmu.edu.cn", "glmc.edu.cn"],
    "海南医学院": ["muha.edu.cn", "hainmc.edu.cn"],
    "重庆科技学院": ["cqust.edu.cn"],
    "福建理工大学": ["fjut.edu.cn"],
    "上海体育大学": ["sus.edu.cn"],
    "上海体育学院": ["sus.edu.cn"],
    "齐齐哈尔医学院": ["qmu.edu.cn"],
    "牡丹江医学院": ["mdjmu.edu.cn"],
    "牡丹江医科大学": ["mdjmu.edu.cn"],
    "河北中医学院": ["hebcm.edu.cn"],
    "河北中医药大学": ["hebcm.edu.cn"],
    "新疆财经大学": ["xjufe.edu.cn"],
    "塔里木大学": ["taru.edu.cn"],
    "喀什大学": ["ksu.edu.cn"],
    "燕山大学": ["ysu.edu.cn"],
    "河北农业大学": ["hebau.edu.cn"],
    "浙江理工大学": ["zstu.edu.cn"],
    "西南政法大学": ["swupl.edu.cn"],
    "西华大学": ["xhu.edu.cn"],
    "四川师范大学": ["sicnu.edu.cn"],
    "云南农业大学": ["ynau.edu.cn"],
    "云南财经大学": ["ynufe.edu.cn"],
    "西北师范大学": ["nwnu.edu.cn"],
    "陕西理工大学": ["snut.edu.cn"],
    "哈尔滨师范大学": ["hrbnu.edu.cn"],
    "吉林师范大学": ["jlnu.edu.cn"],
    "山东中医药大学": ["sdutcm.edu.cn"],
    "山东交通学院": ["sdjtu.edu.cn"],
    "滨州医学院": ["bzmc.edu.cn"],
    "九江学院": ["jju.edu.cn"],
    "南昌工程学院": ["nit.edu.cn"],
    "山西师范大学": ["sxnu.edu.cn"],
    "内蒙古民族大学": ["imun.edu.cn"],
    "吉林建筑大学": ["jlju.edu.cn"],
    "长春师范大学": ["ccsfu.edu.cn"],
    "长春工程学院": ["ccit.edu.cn"],
    "哈尔滨学院": ["hrbu.edu.cn"],
    "廊坊师范学院": ["lfnu.edu.cn"],
    "北华航天工业学院": ["nciae.edu.cn"],
    "成都医学院": ["cmc.edu.cn"],
    "贵州理工学院": ["git.edu.cn"],
    "福建技术师范学院": ["fpnu.edu.cn"],
    "龙岩学院": ["lyun.edu.cn"],
    "梧州学院": ["gxuwz.edu.cn"],
    "琼台师范学院": ["qtnu.edu.cn"],
}

SUBS = [
    "xxgk", "xxgkw", "gkxx", "zwgk",
    "jwc", "bkjx", "bks", "bksy",
    "zlglbgs", "jyzlpg", "jxzlpgzx", "zpzx", "zlfzc", "gpzx", "ddpg",
    "zgb", "zlb", "pgb", "pjc", "pjzx", "ddzx", "jxzlbzzx", "zlbzzx",
    "jxzlzx", "jxpjzx", "zljkzx", "zlbz", "jxpgzx", "shpg",
    "fzghc", "fzgh", "ghb", "ghc", "dzb", "yb", "bgs",
    "job", "jiuye", "zsjy", "jy", "jyw", "jyc", "jyb", "jyxx", "jyzdzx",
    "www",
]

COMMON_PATHS = [
    "",
    "xxgk.htm",
    "xxgk/",
    "xxgkw/",
    "zlnb.htm",
    "zlbg.htm",
    "bkjxzlbg.htm",
    "jyzlbg.htm",
    "jxzlpj.htm",
    "jxzl.htm",
]

REPORT_KW = (
    "质量报告", "质量年报", "就业质量", "教学质量", "年度报告",
    "质量年度报告", "职业教育质量", "去向落实", "就业报告", "本科教学质量",
)
NAV_KW = (
    "信息公开", "教学质量", "质量报告", "就业质量", "质量年报", "年度报告",
    "质量保障", "教学评估", "教育教学", "人才培养", "本科教学", "学生事务",
    "公开目录", "招生就业", "教学与科研", "教学监控", "发展规划",
)


def _dns_resolve(host: str) -> str | None:
    try:
        return socket.gethostbyname(host)
    except Exception:
        return None


def _probe_uni_hosts(domains: list[str]) -> list[str]:
    live: list[str] = []
    seen: set[str] = set()
    for dom in domains:
        dom = dom.strip().lower().lstrip(".")
        if not dom or dom in SKIP_WAF_DOMAINS:
            continue
        if not (_dns_resolve(f"www.{dom}") or _dns_resolve(dom)):
            continue
        # Wildcard DNS guard
        rand_sub = "".join(random.choices(string.ascii_lowercase + string.digits, k=11))
        wc_ip = _dns_resolve(f"{rand_sub}.{dom}")
        cands = [f"{s}.{dom}" for s in SUBS] + [dom]
        for h in cands:
            if h in seen:
                continue
            ip = _dns_resolve(h)
            if not ip:
                continue
            if wc_ip and ip == wc_ip and not h.startswith(("www.", "xxgk.", "jwc.", "job.")):
                continue
            seen.add(h)
            live.append(h)
            if len(live) >= 12:
                break
    return live


def _crawl_uni_hosts(
    uni: str,
    grp: str,
    tier: str,
    prov: str,
    hosts: list[str],
    t1_dest_keys: set[tuple[str, int]],
) -> list[dict[str, Any]]:
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits: list[dict[str, Any]] = []
    seen_pages: set[str] = set()
    seen_files: set[str] = set()
    t_start = time.time()

    def _try_file(furl: str, hint: str, pre_raw: bytes | None = None) -> None:
        if furl in seen_files or time.time() - t_start > 55:
            return
        seen_files.add(furl)
        raw = pre_raw
        final_url = furl
        if raw is None:
            code, raw, _, final_url = _http_get(sess, furl, timeout=(6, 16))
            if code != 200 or not raw:
                return
        res = y1mod._save_and_parse_missing(uni, grp, tier, prov, final_url, raw, hint, t1_dest_keys)
        if res:
            hits.append(res)
            if res.get("status") in ("pdf_ok", "docx_ok") and (res.get("metrics") or {}).get("dest_rate") is not None:
                t1_dest_keys.add((uni, int(res["cohort_year"])))

    def _visit(url: str, depth: int, base_root: str) -> None:
        if url in seen_pages or depth > 2 or time.time() - t_start > 55:
            return
        seen_pages.add(url)
        code, raw, ct, final_url = _http_get(sess, url, timeout=(6, 12))
        if code != 200 or not raw:
            return
        ct = (ct or "").lower()
        if raw[:5] == b"%PDF-" or raw[:4] == b"PK\x03\x04" or "pdf" in ct or "word" in ct:
            _try_file(final_url, final_url, pre_raw=raw)
            return
        try:
            html = raw.decode("utf-8")
        except UnicodeDecodeError:
            html = raw.decode("gb18030", errors="ignore")
        soup = BeautifulSoup(html, "html.parser")
        title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:160]

        for _item in _extract_hidden_binary_urls(html, final_url):
            hurl = _item[1] if isinstance(_item, tuple) else _item
            hhint = _item[2] if isinstance(_item, tuple) and len(_item) > 2 else ""
            if not y1mod._is_bad_link(hurl, f"{title} {hhint}"):
                _try_file(hurl, f"{title} {hhint} {hurl}")

        next_pages: list[tuple[int, str]] = []
        for a in soup.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
                continue
            txt = a.get_text(" ", strip=True)
            full = urllib.parse.urljoin(final_url, href)
            if y1mod._is_bad_link(full, txt):
                continue
            low_f = full.lower()
            is_bin = any(k in low_f for k in (".pdf", ".docx", ".doc", "downloadattach", "virtual_attach", "downfile", "download.jsp", "infofile_download"))
            if is_bin:
                if y1mod._is_good_report_hint(txt, full) or any(k in title for k in REPORT_KW) or depth >= 1:
                    _try_file(full, f"{title} {txt}")
            elif depth < 2:
                fhost = urllib.parse.urlparse(full).netloc.lower()
                if base_root and not fhost.endswith(base_root):
                    continue
                if any(k in txt for k in REPORT_KW) or any(k in low_f for k in ("zlbg", "zlnb", "jyzl", "bkjxzl")):
                    next_pages.append((0, full))
                elif depth == 0 and any(k in txt for k in NAV_KW):
                    next_pages.append((1, full))

        next_pages.sort(key=lambda x: x[0])
        for _, nu in next_pages[:12]:
            _visit(nu, depth + 1, base_root)

    for h in hosts:
        if time.time() - t_start > 55:
            break
        parts = h.split(".")
        base_root = ".".join(parts[-3:]) if h.endswith(".edu.cn") else ".".join(parts[-2:])
        _visit(f"https://{h}/", 0, base_root)
        if h.startswith(("www.", "xxgk.")):
            for p in COMMON_PATHS[1:5]:
                if time.time() - t_start > 55:
                    break
                _visit(f"https://{h}/{p}", 0, base_root)
    return hits


def stage_crawl() -> int:
    for d in (OUT_DIR, UG_PDF_DIR, VOC_PDF_DIR, UG_DOC_DIR, VOC_DOC_DIR):
        d.mkdir(parents=True, exist_ok=True)

    y1mod.UG_PDF_DIR = UG_PDF_DIR
    y1mod.VOC_PDF_DIR = VOC_PDF_DIR
    y1mod.UG_DOC_DIR = UG_DOC_DIR
    y1mod.VOC_DOC_DIR = VOC_DOC_DIR

    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))

    t1_unis = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    t1_dest_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    targets = [r for r in reg if r["uni_name_cn"] not in t1_unis]
    print(f"[Y6 ZERO-T1 DNS] Probing Wave-4 subdomains + rename aliases for {len(targets)} Zero-T1 unis...", flush=True)
    t0 = time.time()

    uni_hosts: list[tuple[dict[str, Any], list[str]]] = []

    def _probe_one(r: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
        uni = r["uni_name_cn"]
        doms = []
        if uni in RENAME_DOMAIN_ALIASES:
            doms.extend(RENAME_DOMAIN_ALIASES[uni])
        rd = (r.get("root_domain") or "").strip().lower()
        if rd and rd not in doms:
            doms.append(rd)
            # Also try .edu.cn migration if legacy
            if not rd.endswith(".edu.cn"):
                stem = rd.split(".")[0]
                if stem and len(stem) >= 3:
                    doms.append(f"{stem}.edu.cn")
        return r, _probe_uni_hosts(doms)

    with concurrent.futures.ThreadPoolExecutor(max_workers=90) as ex:
        for r, hosts in ex.map(_probe_one, targets):
            if hosts:
                uni_hosts.append((r, hosts))

    tot_hosts = sum(len(h) for _, h in uni_hosts)
    print(f"[Y6 DNS DONE in {time.time()-t0:.1f}s] {len(uni_hosts)}/{len(targets)} Zero-T1 unis live | {tot_hosts} live hosts", flush=True)

    stats = Counter()
    all_rows: list[dict[str, Any]] = []
    seen_shas: set[str] = set()
    lock = threading.Lock()
    done = 0
    t1 = time.time()

    def _run_one(item: tuple[dict[str, Any], list[str]]) -> list[dict[str, Any]]:
        r, hosts = item
        uni = r["uni_name_cn"]
        grp = "UG" if r.get("level") == "本科" else "VOC"
        tier = r.get("uni_tier", "普通本科" if grp == "UG" else "高职专科")
        prov = r.get("province", "")
        return _crawl_uni_hosts(uni, grp, tier, prov, hosts, set(t1_dest_keys))

    with concurrent.futures.ThreadPoolExecutor(max_workers=28) as ex:
        futs = {ex.submit(_run_one, it): it for it in uni_hosts}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                rows = fut.result()
            except Exception:
                rows = []
            with lock:
                for row in rows:
                    sha = row.get("sha256", "")
                    if sha and sha in seen_shas:
                        continue
                    seen_shas.add(sha)
                    all_rows.append(row)
                    stats[row.get("status", "other")] += 1
                    print(
                        f"  [Y6-HIT] {row['uni_name_cn']} ({row['group']}) {row['cohort_year']} | "
                        f"{row['status']} | dest={(row.get('metrics') or {}).get('dest_rate')} | {row['source_url'][:85]}",
                        flush=True,
                    )
                if done % 40 == 0 or done == len(uni_hosts):
                    print(f"  [Y6 {done}/{len(uni_hosts)} in {time.time()-t1:.1f}s] stats={dict(stats)}", flush=True)

    with FETCH_JSONL.open("w", encoding="utf-8") as f:
        for row in all_rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"[Y6 CRAWL DONE in {time.time()-t0:.1f}s] artifacts={len(all_rows)} stats={dict(stats)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        print("[Y6 MERGE] Missing y6_fetched.jsonl", flush=True)
        return 1
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    t1_unis_before = {r["uni_name_cn"] for r in panel if is_t1(r.get("extraction_method", ""))}
    voc_df = pd.read_parquet(VOC_PQ)
    voc_keys = {(str(r["uni_name_cn"]), int(r["cohort_year"])) for _, r in voc_df.iterrows()}

    added_dest = upgraded_t2 = upgraded_t1_dest = added_meta = 0
    new_t1_unis: set[str] = set()
    by_gy = Counter()
    new_voc_rows: list[dict[str, Any]] = []

    for ln in FETCH_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        if o.get("status") not in ("pdf_ok", "docx_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_y6_{o.get('raw_format','pdf')}"

        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                    upgraded_t1_dest += 1
                    by_gy[(o["group"], yr)] += 1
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
                "audit_note": f"Y6_zerot1_breakthrough: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
            if uni not in t1_unis_before:
                new_t1_unis.add(uni)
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
                "audit_note": f"Y6_zerot1_breakthrough: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "Y6_official_report_meta_no_headline_dest",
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
            if uni not in t1_unis_before:
                new_t1_unis.add(uni)

        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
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
            })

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
        f"[Y6 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | "
        f"upgraded_T1_dest={upgraded_t1_dest} | added_meta_T1={added_meta} | "
        f"new_voc_2425={len(new_voc_rows)} | new_t1_unis={len(new_t1_unis)} ({sorted(new_t1_unis)[:20]}) | "
        f"by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["crawl", "merge"], required=True)
    args = ap.parse_args()
    return stage_crawl() if args.stage == "crawl" else stage_merge()


if __name__ == "__main__":
    raise SystemExit(main())
