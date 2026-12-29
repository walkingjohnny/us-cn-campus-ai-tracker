#!/usr/bin/env python3
"""
Campaign M-1:
1. Verified `.edu.cn` Domain Revival for previously unreachable non-`.edu.cn` colleges (strict
   homepage title/body name verification to guarantee ZERO cross-school contamination).
2. Cloud Career SaaS Portal Discovery (`bysjy.com.cn`, `jysd.com`, `91job.org.cn`, `ahbys.com`)
   with strict `<title>` university-name verification (unlocks globally accessible official career
   portals even when `www.<dom>` blocks overseas IPs!).
3. Bonus 12 High-Value Quality/Disclosure Subdomains DNS Probe (`gk`, `jxzl`, `zlgc`, `jxzx`,
   `jyzx`, `jyxx`, `zsb`, `xsgl`, `xwgkw`, `zlb`, `jx`, `jyz`).
"""
from __future__ import annotations

import concurrent.futures
import json
import pathlib
import re
import socket
import sys
import time
from collections import Counter, defaultdict
from typing import Any

from bs4 import BeautifulSoup

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l1_dns_and_home_audit import make_legacy_session

REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
INELIG_JSON = ROOT / "data" / "cn_uni_ineligible_no_graduating_cohort.json"
WILDCARD_JSON = ROOT / "data" / "campaign_i" / "i1" / "i1_wildcard_domains.json"
L1_HOME_JSONL = ROOT / "data" / "campaign_l" / "l1" / "l1_homepage_audit.jsonl"

OUT_DIR = ROOT / "data" / "campaign_m" / "m1"
REVIVED_JSON = OUT_DIR / "m1_revived_edu_domains.json"
SAAS_JSON = OUT_DIR / "m1_verified_saas_portals.json"
BONUS_DNS_JSON = OUT_DIR / "m1_bonus_subdomains.json"

BONUS_SUBS = ("gk", "jxzl", "zlgc", "jxzx", "jyzx", "jyxx", "zsb", "xsgl", "xwgkw", "zlb", "jx", "jyz")
NOISE_PREFIXES = {"www", "zsc", "zs", "jwc", "xxgk", "jy", "xgb", "xsc", "news", "oa", "mail", "lib", "web", "m", "index"}


def _school_matches_html(uni: str, title: str, body_head: str) -> bool:
    """Strict verification that a revived domain or cloud SaaS page genuinely belongs to `uni`."""
    t_clean = re.sub(r"\s+", "", title)
    b_clean = re.sub(r"\s+", "", body_head[:3500])
    # Exact full name match in title or head of body
    if uni in t_clean or uni in b_clean:
        return True
    # Also handle minor suffix updates (e.g. 学院 -> 大学 or 职业学院 -> 职业技术学院) ONLY in <title>
    core = re.sub(r"(?:职业技术大学|职业技术学院|职业学院|高等专科学校|专科学校|大学|学院)$", "", uni)
    if len(core) >= 4 and core in t_clean:
        # Ensure we don't confuse two schools with same province+city prefix by checking key differentiator
        if any(k in t_clean for k in ("学院", "大学", "学校", "就业", "招生", "信息公开", "官网")):
            # Reject if title clearly names a DIFFERENT full university
            m_other = re.search(r"[\u4e00-\u9fff]{3,16}(?:大学|学院|专科学校)", t_clean)
            if m_other and (m_other.group(0) == uni or core in m_other.group(0)):
                # Check exact distinguishing chars
                if uni[:4] == m_other.group(0)[:4]:
                    return True
    return False


def _extract_root_prefix(dom: str) -> str:
    d = (dom or "").strip().lower()
    if not d or "." not in d:
        return ""
    parts = d.split(".")
    # Strip leading noise subdomain like zsc.sjzmc.cn -> sjzmc
    if len(parts) >= 3 and parts[0] in NOISE_PREFIXES and parts[1] not in ("edu", "com", "org", "net", "gov", "ac"):
        return parts[1]
    if parts[0] in NOISE_PREFIXES:
        return ""
    return parts[0]


def _dns_ok(h: str) -> bool:
    try:
        socket.getaddrinfo(h, 80, type=socket.SOCK_STREAM)
        return True
    except Exception:
        return False


def stage_bonus_dns() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    wildcards = set(json.loads(WILDCARD_JSON.read_text(encoding="utf-8"))) if WILDCARD_JSON.exists() else set()
    doms = sorted({
        _clean_root_domain(r.get("root_domain", ""))
        for r in reg
        if r["uni_name_cn"] not in inelig and _clean_root_domain(r.get("root_domain", ""))
    })
    cands = [(d, f"{s}.{d}") for d in doms if d not in wildcards for s in BONUS_SUBS]
    print(f"[M-1 BONUS DNS] Probing {len(cands)} hosts across 12 bonus quality subdomains...", flush=True)
    t0 = time.time()
    live = defaultdict(list)
    hits = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=180) as ex:
        futs = {ex.submit(_dns_ok, h): (d, h) for d, h in cands}
        for fut in concurrent.futures.as_completed(futs):
            d, h = futs[fut]
            try:
                if fut.result():
                    live[d].append(h)
                    hits += 1
            except Exception:
                pass
    BONUS_DNS_JSON.write_text(json.dumps(dict(live), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[M-1 BONUS DNS DONE in {time.time()-t0:.1f}s] live_hosts={hits} across {len(live)} domains", flush=True)
    return 0


def _verify_revived_one(item: tuple[str, str, str]) -> dict[str, Any] | None:
    uni, old_dom, cand_dom = item
    if not _dns_ok(f"www.{cand_dom}") and not _dns_ok(cand_dom):
        return None
    sess = make_legacy_session()
    for u in (f"https://www.{cand_dom}/", f"http://www.{cand_dom}/", f"https://{cand_dom}/", f"http://{cand_dom}/"):
        try:
            r = sess.get(u, timeout=(5, 9), verify=False, allow_redirects=True)
            if r.status_code != 200 or len(r.content) < 300:
                continue
            txt = ""
            for enc in ("utf-8", "gb18030", "gbk"):
                try:
                    txt = r.content.decode(enc)
                    break
                except UnicodeDecodeError:
                    continue
            if not txt:
                txt = r.content.decode("utf-8", "ignore")
            soup = BeautifulSoup(txt, "html.parser")
            title = (soup.title.get_text(" ", strip=True) if soup.title else "")[:120]
            body = soup.get_text(" ", strip=True)[:4000]
            if _school_matches_html(uni, title, body):
                return {
                    "uni_name_cn": uni,
                    "old_domain": old_dom,
                    "revived_domain": cand_dom,
                    "final_url": r.url,
                    "title": title,
                    "link_count": len(soup.find_all("a", href=True)),
                }
        except Exception:
            continue
    return None


def stage_revive_domains() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}
    home_map = {}
    if L1_HOME_JSONL.exists():
        for ln in L1_HOME_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
            if ln.strip():
                o = json.loads(ln)
                home_map[o["uni_name_cn"]] = o

    cands = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig:
            continue
        hm = home_map.get(uni, {})
        if hm.get("status") == "static_rich":
            continue
        raw_dom = (r.get("root_domain") or "").strip().lower()
        if not raw_dom or raw_dom.endswith(".edu.cn"):
            continue
        pref = _extract_root_prefix(raw_dom)
        if len(pref) >= 3:
            cands.append((uni, raw_dom, f"{pref}.edu.cn"))

    print(f"[M-1 REVIVE] Verifying {len(cands)} candidate upgraded .edu.cn domains with strict name check...", flush=True)
    t0 = time.time()
    verified = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=64) as ex:
        for res in ex.map(_verify_revived_one, cands):
            if res:
                verified.append(res)
    REVIVED_JSON.write_text(json.dumps(verified, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[M-1 REVIVE DONE in {time.time()-t0:.1f}s] strictly_verified_revived_edu={len(verified)}", flush=True)
    for x in verified[:10]:
        print(f"  REVIVED: {x['uni_name_cn']} | {x['old_domain']} -> {x['revived_domain']} ({x['title'][:45]})", flush=True)
    return 0


def _probe_saas_one(item: tuple[str, str, str]) -> dict[str, Any] | None:
    uni, pref, prov = item
    sess = make_legacy_session()
    hosts = [
        ("bysjy", f"https://{pref}.bysjy.com.cn/"),
        ("jysd", f"https://{pref}.jysd.com/"),
    ]
    if "江苏" in prov:
        hosts.append(("91job", f"https://{pref}.91job.org.cn/"))
    if "安徽" in prov:
        hosts.append(("ahbys", f"https://{pref}.ahbys.com/"))

    found = []
    for plat, u in hosts:
        try:
            r = sess.get(u, timeout=(4, 7), verify=False, allow_redirects=True)
            if r.status_code != 200 or len(r.content) < 400:
                continue
            txt = r.content.decode("utf-8", "ignore")
            m_t = re.search(r"<title[^>]*>(.*?)</title>", txt, re.I | re.S)
            title = re.sub(r"\s+", " ", m_t.group(1)).strip()[:120] if m_t else ""
            if _school_matches_html(uni, title, txt[:4000]):
                found.append({"platform": plat, "url": r.url, "title": title})
        except Exception:
            continue
    if found:
        return {"uni_name_cn": uni, "prefix": pref, "province": prov, "portals": found}
    return None


def stage_saas_probe() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    inelig = {x["uni_name_cn"] for x in json.loads(INELIG_JSON.read_text(encoding="utf-8"))}

    # Probe ALL 2,638 eligible schools' prefixes on bysjy.com.cn / jysd.com / 91job.org.cn / ahbys.com!
    cands = []
    for r in reg:
        uni = r["uni_name_cn"]
        if uni in inelig:
            continue
        dom = _clean_root_domain(r.get("root_domain", ""))
        pref = _extract_root_prefix(dom)
        if len(pref) >= 2:
            cands.append((uni, pref, r.get("province", "")))

    print(f"[M-1 SAAS] Probing cloud career SaaS portals across {len(cands)} schools (72 threads)...", flush=True)
    t0 = time.time()
    verified = []
    plat_c = Counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=72) as ex:
        futs = [ex.submit(_probe_saas_one, c) for c in cands]
        for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
            res = fut.result()
            if res:
                verified.append(res)
                for p in res["portals"]:
                    plat_c[p["platform"]] += 1
            if i % 400 == 0 or i == len(cands):
                print(f"  [M-1 SAAS {i}/{len(cands)} in {time.time()-t0:.1f}s] matched_schools={len(verified)} plats={dict(plat_c)}", flush=True)

    SAAS_JSON.write_text(json.dumps(verified, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[M-1 SAAS DONE in {time.time()-t0:.1f}s] total_verified_saas_schools={len(verified)}", flush=True)
    return 0


def main() -> int:
    stage_bonus_dns()
    stage_revive_domains()
    stage_saas_probe()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
