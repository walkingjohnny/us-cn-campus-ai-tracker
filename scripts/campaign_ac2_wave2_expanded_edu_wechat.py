#!/usr/bin/env python3
"""
campaign_ac2_wave2_expanded_edu_wechat.py
=========================================
Campaign AC2 Wave 2:
  1. Re-scans all reachable Elite-141 universities on `zs.` / `zsb.` / `admission.` / `xxgk.` / `jy.`
     with our upgraded broadened WeChat keyword filter (catching infographic-only articles like BUPT 2025)
     and tall-infographic auto-slicer for razor-sharp MinerU VLM OCR.
  2. Scans remaining proven `.edu.cn` UG & VOC portals (beyond the first 600 covered in Wave 1).
  3. Also checks for any outbound `mp.weixin.qq.com/s/...` links on `edu.cn` `zs`/`admission` Q&A pages!
"""

from __future__ import annotations

import concurrent.futures
import json
import pathlib
import sys
import threading
import time
from collections import Counter

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import campaign_ac2_edu_outbound_wechat_harvester as ac2

OUT_DIR = (ROOT / "data" / "campaign_ac" / "ac2_wave2").resolve()
WX_HTML_DIR = OUT_DIR / "wechat_html"
WX_PDF_DIR = OUT_DIR / "wechat_pdfs"
FETCH_JSONL = OUT_DIR / "ac2_wave2_wechat_fetched.jsonl"
DONE_UNIS_TXT = OUT_DIR / "ac2_wave2_done_unis.txt"

ac2.WX_HTML_DIR = WX_HTML_DIR
ac2.WX_PDF_DIR = WX_PDF_DIR


def main() -> None:
    t0 = time.time()
    for d in (OUT_DIR, WX_HTML_DIR, WX_PDF_DIR):
        d.mkdir(parents=True, exist_ok=True)

    panel = json.loads(ac2.PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {
        (r["uni_name_cn"], int(r["cohort_year"]))
        for r in panel
        if ac2.is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None
    }
    reg_map = {r["uni_name_cn"]: r for r in json.loads(ac2.REGISTRY_JSON.read_text(encoding="utf-8"))}

    # Load already-done unis from Wave 1 (for non-Elite) and Wave 2
    w1_done: set[str] = set()
    w1_file = ROOT / "data" / "campaign_ac" / "ac2" / "ac2_done_unis.txt"
    if w1_file.exists():
        w1_done = {ln.strip() for ln in w1_file.read_text(encoding="utf-8").splitlines() if ln.strip()}
    w2_done: set[str] = set()
    if DONE_UNIS_TXT.exists():
        w2_done = {ln.strip() for ln in DONE_UNIS_TXT.read_text(encoding="utf-8").splitlines() if ln.strip()}

    proven_urls: dict[str, list[str]] = {}
    for r in panel:
        u = r["uni_name_cn"]
        if u not in reg_map:
            continue
        if ac2.is_t1(r.get("extraction_method", "")):
            src = (r.get("source_url") or "").strip()
            if src.startswith("http") and "tech.net.cn" not in src.lower() and "mp.weixin.qq.com" not in src.lower():
                proven_urls.setdefault(u, []).append(src)

    tasks: list[tuple[int, str, str, dict, list[str], set[int]]] = []
    for u, rinfo in reg_map.items():
        if u in w2_done:
            continue
        dom = (rinfo.get("root_domain") or "").lower().strip()
        if any(sh in dom for sh in ac2.SKIP_HOSTS):
            continue
        grp = "UG" if rinfo.get("level") == "本科" else "VOC"
        miss = {y for y in range(2018, 2027) if (u, y) not in t1_dest}
        miss_recent = {y for y in (2024, 2025, 2026) if y in miss}
        if not miss_recent and len(miss) < 2:
            continue

        tags = str(rinfo.get("double_first_class_tags", ""))
        is_elite = any(k in tags for k in ("985", "211", "双一流"))

        if is_elite:
            # Wave 2 specifically adds admissions + news + xxgk subdomains for ALL Elite-141 missing 2024-2026!
            if not miss_recent:
                continue
            seeds = []
            if dom:
                for sub in (
                    f"https://zs.{dom}/",
                    f"https://zsb.{dom}/",
                    f"https://admission.{dom}/",
                    f"https://xxgk.{dom}/",
                    f"https://jy.{dom}/",
                ):
                    seeds.append(sub)
            for ps in ac2._derive_parent_seeds(proven_urls.get(u, [])):
                if ps not in seeds:
                    seeds.append(ps)
            if not seeds:
                continue
            tasks.append((0 - len(miss_recent), u, grp, rinfo, seeds[:6], miss))
        else:
            # Non-elite: cover universities NOT already scanned in Wave 1!
            if u in w1_done:
                continue
            seeds = ac2._derive_parent_seeds(proven_urls.get(u, []))
            if dom and miss_recent:
                for sub in (f"https://xxgk.{dom}/", f"https://jy.{dom}/", f"https://zs.{dom}/"):
                    if sub not in seeds:
                        seeds.append(sub)
            if not seeds:
                continue
            prio = (100 if grp == "UG" else 200) - len(miss_recent) * 10
            tasks.append((prio, u, grp, rinfo, seeds[:5], miss))

    tasks.sort(key=lambda x: x[0])
    # Cap at 850 portals (~135 Elite admissions/xxgk + ~715 remaining UG & VOC portals)
    tasks = tasks[:850]
    print(f"[AC2 WAVE 2] Scanning {len(tasks)} university portals (Elite admissions/xxgk + remaining UG/VOC)...", flush=True)

    lock = threading.Lock()
    stats: Counter[str] = Counter()
    done_cnt = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        futs = {ex.submit(ac2._crawl_uni_outbound_wx, u, grp, rinfo, seeds, miss, t1_dest): u for _, u, grp, rinfo, seeds, miss in tasks}
        for f in concurrent.futures.as_completed(futs):
            u = futs[f]
            try:
                recs = f.result()
            except Exception:
                recs = []
            with lock:
                done_cnt += 1
                with DONE_UNIS_TXT.open("a", encoding="utf-8") as fd:
                    fd.write(u + "\n")
                if recs:
                    with FETCH_JSONL.open("a", encoding="utf-8") as fj:
                        for r in recs:
                            fj.write(json.dumps(r, ensure_ascii=False) + "\n")
                            stats[r["status"]] += 1
                            print(
                                f"  [AC2W2-WX] {r['uni_name_cn']} ({r['group']}) {r['cohort_year']} | {r['status']} | "
                                f"dest={r['metrics'].get('dest_rate')} fs={r['metrics'].get('further_study_rate')} imgs={r['img_pages']} | "
                                f"{r['wechat_title'][:38]}",
                                flush=True,
                            )
                if done_cnt % 85 == 0 or done_cnt == len(tasks):
                    print(
                        f"  [AC2W2 PROG] {done_cnt}/{len(tasks)} | elapsed={time.time() - t0:.0f}s | "
                        f"stats={dict(stats)} | wx_blocked={ac2._WX_BLOCKED_STREAK}",
                        flush=True,
                    )

    print(f"[AC2 WAVE 2 COMPLETE in {time.time() - t0:.1f}s] stats={dict(stats)}", flush=True)


if __name__ == "__main__":
    main()
