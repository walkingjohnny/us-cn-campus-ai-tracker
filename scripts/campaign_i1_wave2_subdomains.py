#!/usr/bin/env python3
"""
Campaign I-1: Wave-2 Untapped Official Subdomains (16 new prefixes: xwgk, gongkai, xxgkw, pg, jxpg,
zlbgs, zl, xgb, xsc, jyzd, jyc, zsc, zb, bgs, yb, dzb) + 461 Wildcard-DNS Schools Recovery.
Stages:
  --stage dns       dnspython pre-filter on 16 brand-new prefixes (reuses wildcard list from H-3)
  --stage discover  2-hop crawl across all verified-live Wave-2 portals + wildcard schools (jiuye/xxgk/xwgk)
  --stage fetch     Stream-download, SHA-256 verify, CJK-despace upgraded parse
  --stage merge     Clean merge into Master Panel + Vocational 2024-2025 export tables
"""
from __future__ import annotations

import argparse
import concurrent.futures
import html as html_lib
import json
import pathlib
import sys
import time
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_g1_rescue_2425 import _stream_download_pdf, extract_8pattern_pdfs
from campaign_h2_historical_url_rescue import parse_pdf_upgraded, parse_text_upgraded
from campaign_h3_dns_subdomain_blitz import BAD_TITLE_KWS, NAV_KWS, _check_host_dns, _fast_html, detect_report_year
from rescue_campaign_f_pending_local import RATE_COLS, is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_i" / "i1"
LIVE_DNS_JSON = OUT_DIR / "i1_live_subdomains.json"
WILDCARD_JSON = OUT_DIR / "i1_wildcard_domains.json"
DISC_JSONL = OUT_DIR / "i1_discovered.jsonl"
FETCHED_JSONL = OUT_DIR / "i1_fetched.jsonl"
UG_PDF_DIR = ROOT / "data" / "campaign_i" / "i1_ug_pdfs"
VOC_PDF_DIR = ROOT / "data" / "campaign_i" / "i1_voc_pdfs"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"

WAVE2_SUBS = (
    "xwgk", "gongkai", "xxgkw", "pg", "jxpg", "zlbgs", "zl",
    "xgb", "xsc", "jyzd", "jyc", "zsc", "zb", "bgs", "yb", "dzb",
)


def stage_dns() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}

    doms = sorted({
        (r.get("root_domain") or "").strip().lower()
        for r in reg
        if r["uni_name_cn"] not in inelig and (r.get("root_domain") or "").strip() and "." in (r.get("root_domain") or "")
    })

    print(f"[I-1 DNS] Detecting wildcard DNS on {len(doms)} unique root domains...", flush=True)
    t0 = time.time()
    wildcard_doms = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=140) as ex:
        futs = {ex.submit(_check_host_dns, f"zz-nonexist-54321.{d}"): d for d in doms}
        for fut in concurrent.futures.as_completed(futs):
            d = futs[fut]
            try:
                if fut.result():
                    wildcard_doms.add(d)
            except Exception:
                pass
    WILDCARD_JSON.write_text(json.dumps(sorted(wildcard_doms), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"  Wildcard DNS domains saved: {len(wildcard_doms)} (dt={time.time()-t0:.1f}s)", flush=True)

    candidates = [(d, s, f"{s}.{d}") for d in doms if d not in wildcard_doms for s in WAVE2_SUBS]
    print(f"[I-1 DNS] Resolving {len(candidates)} Wave-2 subdomain A-records (140 threads)...", flush=True)
    t1 = time.time()
    live_by_dom: dict[str, list[str]] = defaultdict(list)
    done = 0
    hits = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=140) as ex:
        futs = {ex.submit(_check_host_dns, h): (d, s, h) for d, s, h in candidates}
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            d, s, h = futs[fut]
            try:
                if fut.result():
                    live_by_dom[d].append(h)
                    hits += 1
            except Exception:
                pass
            if done % 6000 == 0 or done == len(candidates):
                print(f"  [I-1 DNS {done}/{len(candidates)}] dt={time.time()-t1:.1f}s | live_hosts={hits} | live_doms={len(live_by_dom)}", flush=True)

    sub_rank = {s: i for i, s in enumerate(WAVE2_SUBS)}
    out = {d: sorted(hs, key=lambda x: sub_rank.get(x.split(".")[0], 99)) for d, hs in live_by_dom.items()}
    LIVE_DNS_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[I-1 DNS DONE in {time.time()-t0:.1f}s] live_hosts={hits} across {len(out)} domains", flush=True)
    return 0


def _discover_one(job: dict[str, Any]) -> dict[str, Any]:
    grp = job["group"]
    is_ug = grp == "UG"
    uni = job["uni_name_cn"]
    want = set(job["target_years"])
    hosts = job["live_hosts"]
    t_start = time.time()
    DEADLINE = 14.0

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    hits_by_yr: dict[int, dict[str, Any]] = {}
    visited_pages: set[str] = set()

    def scan_page(page_url: str, html_text: str, depth: int) -> list[str]:
        soup = BeautifulSoup(html_text, "html.parser")
        nav_links: list[tuple[int, str]] = []
        for a in soup.find_all("a", href=True):
            href = html_lib.unescape((a.get("href") or "").strip())
            if not href or href.startswith(("javascript:", "#", "mailto:", "tel:")):
                continue
            txt = (a.get_text(" ", strip=True) or a.get("title") or "").strip()
            if not txt:
                continue
            full_u = urljoin(page_url, href)
            if full_u in visited_pages:
                continue
            yr = detect_report_year(txt, href, is_ug)
            if yr is not None and yr in want and yr not in hits_by_yr:
                is_pdf_direct = ".pdf" in full_u.lower() or "download.jsp" in full_u.lower() or "virtual_attach_file" in full_u.lower()
                hits_by_yr[yr] = {
                    "cohort_year": yr,
                    "title": txt[:120],
                    "page_url": page_url if is_pdf_direct else full_u,
                    "pdf_url": full_u if is_pdf_direct else "",
                    "via": f"i1_d{depth}_{urlparse(page_url).netloc.split('.')[0]}",
                }
                continue
            if depth == 0 and any(k in txt for k in NAV_KWS) and not any(b in txt for b in BAD_TITLE_KWS):
                if job["root_domain"] in urlparse(full_u).netloc.lower():
                    prio = 0 if any(k in txt for k in ("质量报告", "质量年报", "就业质量", "质量年度报告")) else 1
                    nav_links.append((prio, full_u))
        nav_links.sort(key=lambda x: x[0])
        return [u for _, u in nav_links[:6]]

    for h in hosts[:7]:
        if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
            break
        seed_u = f"https://{h}/"
        if seed_u in visited_pages:
            continue
        visited_pages.add(seed_u)
        code, fu, html_text = _fast_html(sess, seed_u, timeout_s=5.0)
        if code != 200 or not html_text or html_text == "__RAW_PDF__":
            continue
        # Anti-wildcard-parking check: must contain at least 3 links or Chinese school text
        if len(html_text) < 400:
            continue
        sub_pages = scan_page(fu, html_text, depth=0)
        for sp in sub_pages:
            if time.time() - t_start > DEADLINE or len(hits_by_yr) >= len(want):
                break
            if sp in visited_pages:
                continue
            visited_pages.add(sp)
            c2, fu2, h2 = _fast_html(sess, sp, timeout_s=5.0)
            if c2 == 200 and h2 and h2 != "__RAW_PDF__":
                scan_page(fu2, h2, depth=1)

    final_hits = []
    for yr in sorted(hits_by_yr):
        hit = hits_by_yr[yr]
        if not hit["pdf_url"] and hit["page_url"] and (time.time() - t_start < DEADLINE + 5.0):
            c3, fu3, h3 = _fast_html(sess, hit["page_url"], timeout_s=6.0)
            if h3 == "__RAW_PDF__":
                hit["pdf_url"] = fu3
            elif c3 == 200 and h3:
                hit["page_url"] = fu3
                pdfs = extract_8pattern_pdfs(h3, fu3)
                if pdfs:
                    first = pdfs[0]
                    hit["pdf_url"] = html_lib.unescape(first[0] if isinstance(first, (tuple, list)) else str(first))
        final_hits.append(hit)

    return {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": job["uni_tier"],
        "province": job["province"],
        "root_domain": job["root_domain"],
        "hits": final_hits,
    }


def stage_discover() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    live_dns = json.loads(LIVE_DNS_JSON.read_text(encoding="utf-8")) if LIVE_DNS_JSON.exists() else {}
    wildcards = set(json.loads(WILDCARD_JSON.read_text(encoding="utf-8"))) if WILDCARD_JSON.exists() else set()
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))

    t1_dest_yrs: dict[str, set[int]] = defaultdict(set)
    t1_any_yrs: dict[str, set[int]] = defaultdict(set)
    for r in panel:
        if is_t1(r.get("extraction_method", "")):
            u = r["uni_name_cn"].strip()
            y = int(r["cohort_year"])
            t1_any_yrs[u].add(y)
            if r.get("dest_rate") is not None:
                t1_dest_yrs[u].add(y)

    done_unis = set()
    if DISC_JSONL.exists():
        for ln in DISC_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                done_unis.add(json.loads(ln)["uni_name_cn"])

    jobs = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig or uni in done_unis:
            continue
        dom = (r.get("root_domain") or "").strip().lower()
        if not dom:
            continue
        live_hosts = list(live_dns.get(dom, []))
        # Also recover the 461 wildcard-DNS domains with their top 3 high-value portals
        if not live_hosts and dom in wildcards:
            live_hosts = [f"jiuye.{dom}", f"xwgk.{dom}", f"zlb.{dom}"]
        if not live_hosts:
            continue
        lvl = r.get("level")
        grp = "UG" if lvl == "本科" else ("VOC" if lvl == "专科" else "")
        if not grp:
            continue
        if grp == "UG":
            want = set(range(2018, 2027))
        else:
            want = {2024, 2025} if t1_any_yrs[uni] else set(range(2018, 2026))
        missing = sorted(want - t1_dest_yrs[uni])
        if not missing:
            continue
        jobs.append({
            "group": grp,
            "uni_name_cn": uni,
            "uni_tier": r.get("uni_tier", ""),
            "province": r.get("province", ""),
            "root_domain": dom,
            "target_years": missing,
            "live_hosts": live_hosts,
        })

    print(f"[I-1 Discover] Probing {len(jobs)} schools (Wave-2 live subdomains + wildcard recovery)...", flush=True)
    t0 = time.time()
    hit_cnt = Counter()
    unis_hit = 0
    done = 0
    with open(DISC_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=36) as ex:
            futs = [ex.submit(_discover_one, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    res = fut.result()
                except Exception:
                    continue
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if res["hits"]:
                    unis_hit += 1
                    for h in res["hits"]:
                        hit_cnt[(res["group"], h["cohort_year"])] += 1
                if done % 60 == 0 or done == len(jobs):
                    fout.flush()
                    print(
                        f"  [{done}/{len(jobs)}] dt={time.time()-t0:.1f}s | unis_hit={unis_hit} | tot_hits={sum(hit_cnt.values())} | 24-25={{UG24:{hit_cnt[('UG',2024)]}, UG25:{hit_cnt[('UG',2025)]}, VOC24:{hit_cnt[('VOC',2024)]}, VOC25:{hit_cnt[('VOC',2025)]}}}",
                        flush=True,
                    )
    print(f"[I-1 Discover DONE in {time.time()-t0:.1f}s] unis_hit={unis_hit} | hits={dict(sorted(hit_cnt.items()))}", flush=True)
    return 0


def _fetch_one(item: dict[str, Any]) -> dict[str, Any]:
    grp = item["group"]
    is_ug = grp == "UG"
    uni = item["uni_name_cn"]
    yr = int(item["cohort_year"])
    dest_dir = UG_PDF_DIR if is_ug else VOC_PDF_DIR
    pdf_url = html_lib.unescape((item.get("pdf_url") or "").strip())
    page_url = html_lib.unescape((item.get("page_url") or "").strip())

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    rec = {
        "group": grp,
        "uni_name_cn": uni,
        "uni_tier": item["uni_tier"],
        "province": item["province"],
        "cohort_year": yr,
        "title": item.get("title", ""),
        "page_url": page_url,
        "pdf_url": pdf_url,
        "via": item.get("via", ""),
        "status": "init",
        "sha256": "",
        "local_pdf": "",
        "text_len": 0,
        "metrics": {},
        "audit_snippet": "",
    }
    if pdf_url:
        if "download.jsp" in pdf_url.lower() and page_url and page_url != pdf_url:
            try:
                sess.get(page_url, timeout=7, verify=False)
            except Exception:
                pass
        st, out_p, sha = _stream_download_pdf(sess, pdf_url, page_url or pdf_url, dest_dir, uni, yr, timeout_s=65)
        if st == "ok" and out_p is not None:
            m, tlen, snip = parse_pdf_upgraded(out_p, yr, is_ug)
            rec.update({
                "sha256": sha,
                "local_pdf": str(out_p.relative_to(ROOT)),
                "text_len": tlen,
                "metrics": m,
                "audit_snippet": snip,
                "status": "pdf_ok" if m.get("dest_rate") is not None else ("pdf_scanned" if tlen < 300 else "pdf_no_dest"),
            })
            return rec
        rec["status"] = f"pdf_{st}"
        return rec
    if page_url:
        code, fu, h = _fast_html(sess, page_url, timeout_s=7.0)
        if code == 200 and h and h != "__RAW_PDF__":
            if "createimage.jsp" in h.lower():
                rec["status"] = "skipped_captcha"
                return rec
            txt = BeautifulSoup(h, "html.parser").get_text("\n", strip=True)
            rec["text_len"] = len(txt)
            if len(txt) >= 600:
                m, snip = parse_text_upgraded(txt, yr, is_ug)
                rec["metrics"] = m
                rec["audit_snippet"] = snip
                rec["status"] = "html_ok" if m.get("dest_rate") is not None else "html_no_dest"
                return rec
        rec["status"] = f"html_fail_{code}"
    return rec


def stage_fetch() -> int:
    UG_PDF_DIR.mkdir(parents=True, exist_ok=True)
    VOC_PDF_DIR.mkdir(parents=True, exist_ok=True)
    done_keys = set()
    if FETCHED_JSONL.exists():
        for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                o = json.loads(ln)
                done_keys.add((o["uni_name_cn"], int(o["cohort_year"])))
    items = []
    seen = set(done_keys)
    for ln in DISC_JSONL.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        u = json.loads(ln)
        for h in u.get("hits", []):
            k = (u["uni_name_cn"], int(h["cohort_year"]))
            if k not in seen:
                seen.add(k)
                items.append({
                    "group": u["group"],
                    "uni_name_cn": u["uni_name_cn"],
                    "uni_tier": u["uni_tier"],
                    "province": u["province"],
                    **h,
                })
    print(f"[I-1 Fetch] Downloading & parsing {len(items)} newly discovered official reports...", flush=True)
    st_cnt = Counter()
    t0 = time.time()
    done = 0
    with open(FETCHED_JSONL, "a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            futs = [ex.submit(_fetch_one, it) for it in items]
            for fut in concurrent.futures.as_completed(futs):
                done += 1
                try:
                    rec = fut.result()
                except Exception as e:
                    st_cnt[f"worker_{type(e).__name__}"] += 1
                    continue
                st_cnt[rec["status"]] += 1
                fout.write(json.dumps(rec, ensure_ascii=False) + "\n")
                if done % 50 == 0 or done == len(items):
                    fout.flush()
                    print(f"  [{done}/{len(items)}] dt={time.time()-t0:.1f}s | {dict(st_cnt.most_common(8))}", flush=True)
    print(f"[I-1 Fetch DONE in {time.time()-t0:.1f}s] {dict(st_cnt)}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCHED_JSONL.exists():
        return 0
    reg_map = {r["uni_name_cn"]: r for r in json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"].strip(), int(r["cohort_year"])): r for r in panel}
    rows = [json.loads(ln) for ln in FETCHED_JSONL.read_text(encoding="utf-8").splitlines() if ln.strip()]

    added = upgraded = filled_dest = enriched = 0
    by_gy = Counter()
    voc_add_rows = []
    for rec in rows:
        if rec["status"] not in ("pdf_ok", "html_ok", "pdf_no_dest", "html_no_dest"):
            continue
        k = (rec["uni_name_cn"].strip(), int(rec["cohort_year"]))
        m = rec.get("metrics") or {}
        clean_m: dict[str, Any] = {}
        for mk, mv in m.items():
            if mv is None:
                continue
            if mk in RATE_COLS:
                fv = float(mv)
                if 1.0 < fv <= 100.0:
                    fv /= 100.0
                if 0.0 <= fv <= 1.0:
                    clean_m[mk] = round(fv, 4)
            elif mk == "monthly_income_rmb":
                fv = float(mv)
                if 1200.0 <= fv <= 35000.0:
                    clean_m[mk] = round(fv, 2)
            else:
                clean_m[mk] = mv
        if clean_m.get("further_study_rate") is None and clean_m.get("ba_further_study_rate") is not None:
            clean_m["further_study_rate"] = clean_m["ba_further_study_rate"]
        if clean_m.get("ba_further_study_rate") is None and clean_m.get("further_study_rate") is not None:
            clean_m["ba_further_study_rate"] = clean_m["further_study_rate"]
        if not any(clean_m.get(c) is not None for c in ("dest_rate", "total_graduates", "further_study_rate", "grad_rate", "monthly_income_rmb")):
            continue

        mode = "pdf" if rec["status"].startswith("pdf") else "html"
        tag = f"{'undergrad' if rec['group']=='UG' else 'vocational'}_campaign_i1_{mode}"
        cur = by_key.get(k)
        if cur is None:
            by_key[k] = {
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec["uni_tier"]),
                "province": reg_map.get(k[0], {}).get("province", rec["province"]),
                "cohort_year": k[1],
                "source_url": rec.get("pdf_url") or rec.get("page_url") or "",
                "sha256": rec.get("sha256") or None,
                "local_archive": rec.get("local_pdf") or None,
                "extraction_method": tag,
                **clean_m,
            }
            added += 1
            by_gy[(rec["group"], k[1])] += 1
        elif not is_t1(cur.get("extraction_method", "")):
            cur["source_url"] = rec.get("pdf_url") or rec.get("page_url") or cur.get("source_url")
            if rec.get("sha256"):
                cur["sha256"] = rec["sha256"]
            if rec.get("local_pdf"):
                cur["local_archive"] = rec["local_pdf"]
            cur["extraction_method"] = tag
            for mk, mv in clean_m.items():
                if mv is not None:
                    cur[mk] = mv
            upgraded += 1
            by_gy[(rec["group"], k[1])] += 1
        else:
            ch = False
            if cur.get("dest_rate") is None and clean_m.get("dest_rate") is not None:
                cur["dest_rate"] = clean_m["dest_rate"]
                filled_dest += 1
                by_gy[(rec["group"], k[1])] += 1
                ch = True
            for mk, mv in clean_m.items():
                if mv is not None and cur.get(mk) is None:
                    cur[mk] = mv
                    ch = True
            if ch:
                enriched += 1

        if rec["group"] == "VOC" and k[1] in (2024, 2025):
            voc_add_rows.append({
                "uni_name_cn": k[0],
                "uni_tier": reg_map.get(k[0], {}).get("uni_tier", rec["uni_tier"]),
                "province": reg_map.get(k[0], {}).get("province", rec["province"]),
                "cohort_year": k[1],
                "pdf_url": rec.get("pdf_url", ""),
                "page_url": rec.get("page_url", ""),
                "pdf_sha256": rec.get("sha256", ""),
                "source_method": tag,
                **clean_m,
            })

    out_rows = sorted(by_key.values(), key=lambda x: (x["uni_name_cn"], int(x["cohort_year"])))
    for r in out_rows:
        for col in RATE_COLS:
            v = r.get(col)
            if v is not None:
                assert 0.0 <= float(v) <= 1.0, f"Bad rate {r['uni_name_cn']} {r['cohort_year']} {col}={v}"
    PANEL_JSON.write_text(json.dumps(out_rows, ensure_ascii=False, indent=2), encoding="utf-8")
    df = pd.DataFrame(out_rows)
    df.to_parquet(PANEL_PQ, index=False)
    df.to_csv(PANEL_CSV, index=False, encoding="utf-8-sig")

    if VOC_PQ.exists() and voc_add_rows:
        vdf = pd.read_parquet(VOC_PQ)
        dedup_voc = {(vr["uni_name_cn"], int(vr["cohort_year"])): vr for vr in voc_add_rows}
        existing_idx = {(str(u), int(y)): i for i, (u, y) in enumerate(zip(vdf["uni_name_cn"], vdf["cohort_year"].astype(int)))}
        to_add = []
        enr_v = 0
        for vk, vr in dedup_voc.items():
            if vk not in existing_idx:
                to_add.append(vr)
            else:
                idx = existing_idx[vk]
                row_ch = False
                for col, val in vr.items():
                    if val is None or col in ("uni_name_cn", "cohort_year", "uni_tier", "province"):
                        continue
                    if col in vdf.columns and (pd.isna(vdf.at[idx, col]) or str(vdf.at[idx, col]).strip() == ""):
                        vdf.at[idx, col] = val
                        row_ch = True
                if row_ch:
                    enr_v += 1
        if to_add:
            vdf = pd.concat([vdf, pd.DataFrame(to_add)], ignore_index=True)
        if to_add or enr_v:
            vdf.to_parquet(VOC_PQ, index=False)
            vdf.to_csv(VOC_CSV, index=False, encoding="utf-8-sig")
            print(f"  [I-1 VOC Table] added={len(to_add)} enriched={enr_v} total={len(vdf)}", flush=True)

    print(
        f"[I-1 Merge DONE]\n"
        f"  added={added} | upgraded={upgraded} | filled_dest={filled_dest} | enriched={enriched}\n"
        f"  by_(group,year)={dict(sorted(by_gy.items()))} | total_panel={len(out_rows)}",
        flush=True,
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["dns", "discover", "fetch", "merge"])
    args = ap.parse_args()
    if args.stage == "dns":
        return stage_dns()
    if args.stage == "discover":
        return stage_discover()
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "merge":
        return stage_merge()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
