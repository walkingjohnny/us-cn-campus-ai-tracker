#!/usr/bin/env python3
"""
Campaign L-1: Expanded 32-Subdomain DNS Discovery + LegacySSL Homepage Reachability & JS-Shell Audit
across ALL 2,638 MOE-eligible Chinese universities.

Discovers:
1. All live hosts across 32 high-yield quality/disclosure/employment subdomains never probed in K
   (dean, xxgkw, gongkai, xwgk, shpg, jw, jwgl, jyc, jyzd, zjc, zsjy, career, job, jiuye, xgb,
    xsc, pgzx, zlbz, ddpg, zlkz, gjs, zjs, fzc, ghb, bgs, xb, open, info, bkjx, jxpg, zpzx, zlbg).
2. Homepage (`www.<dom>` / `<dom>`) reachability using `LegacySSLAdapter` (`@SECLEVEL=0` +
   `OP_LEGACY_SERVER_CONNECT`) to unlock Ubuntu 24.04 OpenSSL 3.0 legacy campus servers.
3. Exact classification of every homepage: static_rich (ready for 4-hop L-2), js_shell (needs
   Playwright L-3), waf_or_blocked (strictly skipped), or dead_domain (needs domain correction).
"""
from __future__ import annotations

import concurrent.futures
import json
import pathlib
import socket
import ssl
import sys
import time
from collections import Counter, defaultdict
from typing import Any

import requests
import urllib3
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_k23_2024_2026_full_blitz import _clean_root_domain

REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
WILDCARD_JSON = ROOT / "data" / "campaign_i" / "i1" / "i1_wildcard_domains.json"
OUT_DIR = ROOT / "data" / "campaign_l" / "l1"
SUBS_JSON = OUT_DIR / "l1_live_subdomains.json"
HOME_JSONL = OUT_DIR / "l1_homepage_audit.jsonl"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"

EXTRA_SUBS = (
    "dean", "xxgkw", "gongkai", "xwgk", "shpg", "jw", "jwgl", "jyc", "jyzd",
    "zjc", "zsjy", "career", "job", "jiuye", "xgb", "xsc", "pgzx", "zlbz",
    "ddpg", "zlkz", "gjs", "zjs", "fzc", "ghb", "bgs", "xb", "open", "info",
    "bkjx", "jxpg", "zpzx", "zlbg", "zlnb", "site", "jxzljk", "jxzlpj",
)


class LegacySSLAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            ctx.set_ciphers("DEFAULT:@SECLEVEL=0")
        except Exception:
            pass
        ctx.options |= getattr(ssl, "OP_LEGACY_SERVER_CONNECT", 0x4)
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)


def make_legacy_session() -> requests.Session:
    s = requests.Session()
    adapter = LegacySSLAdapter(pool_connections=16, pool_maxsize=16)
    s.mount("https://", adapter)
    s.mount("http://", HTTPAdapter(pool_connections=16, pool_maxsize=16))
    s.headers.update({"User-Agent": UA})
    return s


def _dns_ok(host: str) -> bool:
    try:
        socket.getaddrinfo(host, 80, type=socket.SOCK_STREAM)
        return True
    except Exception:
        return False


def stage_dns() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    wildcards = set(json.loads(WILDCARD_JSON.read_text(encoding="utf-8"))) if WILDCARD_JSON.exists() else set()

    doms = sorted({
        _clean_root_domain(r.get("root_domain", ""))
        for r in reg
        if r["uni_name_cn"] not in inelig and _clean_root_domain(r.get("root_domain", ""))
    })
    cands = [(d, f"{s}.{d}") for d in doms if d not in wildcards for s in EXTRA_SUBS]
    print(f"[L-1 DNS] Probing {len(cands)} candidate hosts across {len(doms) - len(wildcards & set(doms))} non-wildcard domains...", flush=True)
    t0 = time.time()
    live_by_dom: dict[str, list[str]] = defaultdict(list)
    hits = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=180) as ex:
        futs = {ex.submit(_dns_ok, h): (d, h) for d, h in cands}
        for fut in concurrent.futures.as_completed(futs):
            d, h = futs[fut]
            try:
                if fut.result():
                    live_by_dom[d].append(h)
                    hits += 1
            except Exception:
                pass
    SUBS_JSON.write_text(json.dumps(dict(live_by_dom), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[L-1 DNS DONE in {time.time()-t0:.1f}s] live_hosts={hits} across {len(live_by_dom)} domains", flush=True)
    return 0


def _probe_home_one(r: dict[str, Any]) -> dict[str, Any]:
    uni = r["uni_name_cn"]
    dom = _clean_root_domain(r.get("root_domain", ""))
    s = make_legacy_session()
    rec = {
        "uni_name_cn": uni,
        "uni_tier": r.get("uni_tier", ""),
        "province": r.get("province", ""),
        "root_domain": dom,
        "status": "unreachable",
        "http_code": 0,
        "final_url": "",
        "bytes": 0,
        "link_count": 0,
    }
    if not dom:
        return rec
    urls = [f"https://www.{dom}/", f"http://www.{dom}/", f"https://{dom}/", f"http://{dom}/"]
    for u in urls:
        try:
            resp = s.get(u, timeout=(5, 10), verify=False, allow_redirects=True)
            rec["http_code"] = resp.status_code
            rec["final_url"] = resp.url
            raw = resp.content
            rec["bytes"] = len(raw)
            if resp.status_code in (202, 403, 412, 429, 521):
                rec["status"] = f"blocked_http_{resp.status_code}"
                continue
            if resp.status_code != 200 or len(raw) < 100:
                continue
            txt = ""
            for enc in ("utf-8", "gb18030", "gbk"):
                try:
                    txt = raw.decode(enc)
                    break
                except UnicodeDecodeError:
                    continue
            if not txt:
                txt = raw.decode("utf-8", "ignore")
            low = txt.lower()
            if "createimage.jsp" in low or "aliyun_waf" in low or (len(raw) in range(2150, 2350) and "webvpn" in low):
                rec["status"] = "waf_or_captcha"
                return rec
            soup = BeautifulSoup(txt, "html.parser")
            n_links = len(soup.find_all("a", href=True))
            rec["link_count"] = n_links
            if n_links >= 15:
                rec["status"] = "static_rich"
            else:
                rec["status"] = "js_shell_or_sparse"
            return rec
        except Exception:
            continue
    return rec


def stage_home() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    done = set()
    if HOME_JSONL.exists():
        for ln in HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                try:
                    done.add(json.loads(ln)["uni_name_cn"])
                except Exception:
                    pass
    todo = [r for r in reg if r["uni_name_cn"] not in inelig and r["uni_name_cn"] not in done]
    print(f"[L-1 HOME] Probing {len(todo)} university homepages with LegacySSL (64 threads)...", flush=True)
    t0 = time.time()
    counts = Counter()
    with HOME_JSONL.open("a", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=64) as ex:
            futs = [ex.submit(_probe_home_one, r) for r in todo]
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                res = fut.result()
                counts[res["status"]] += 1
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                if i % 400 == 0 or i == len(todo):
                    fout.flush()
                    print(f"  [L-1 HOME {i}/{len(todo)} in {time.time()-t0:.1f}s] {dict(counts.most_common(6))}", flush=True)
    return 0


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["dns", "home", "all"], default="all")
    args = ap.parse_args()
    if args.stage in ("dns", "all"):
        stage_dns()
    if args.stage in ("home", "all"):
        stage_home()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
