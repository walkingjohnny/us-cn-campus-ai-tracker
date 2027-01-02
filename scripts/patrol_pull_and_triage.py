#!/usr/bin/env python3
"""
patrol_pull_and_triage.py
=========================
Given `data/offline_ingest/latest_drive_scan.json` (with `new_zips > 0`),
downloads all new ZIPs from Google Drive dropoff folder with rate-limit retry,
unpacks them into `data/offline_ingest/<tag>/`, updates `ingested_drive_ids.json`,
extracts text (`pdftotext`, `docx`, `antiword`, `BeautifulSoup`), runs
`parse_text_upgraded`, and writes:
  - `data/offline_ingest/<tag>_candidates.json`
  - `data/offline_ingest/<tag>_audit_parsed.txt`
  - `data/offline_ingest/<tag>_audit_manual.txt`
for 100% verbatim human/agent audit before any merge.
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
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict

from bs4 import BeautifulSoup

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_h2_historical_url_rescue import parse_text_upgraded
from finalize_campaign_f_audit import is_t1

INGEST_DIR = ROOT / "data" / "offline_ingest"
SCAN_JSON = INGEST_DIR / "latest_drive_scan.json"
INGESTED_JSON = INGEST_DIR / "ingested_drive_ids.json"
REG_JSON = ROOT / "data" / "cn_master_university_registry.json"
PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"


def gdrive_download_retry(fid: str, out_path: pathlib.Path, max_tries: int = 5) -> None:
    for attempt in range(1, max_tries + 1):
        p = subprocess.run(
            ["gdrive", "readonly", "download", fid, "--out", str(out_path)],
            capture_output=True,
            text=True,
        )
        if p.returncode == 0 and out_path.exists() and out_path.stat().st_size > 0:
            return
        err = (p.stderr or p.stdout or "").strip()
        if "RATE_LIMIT_EXCEEDED" in err or "403" in err or "429" in err:
            wait_s = 20 * attempt
            print(f"  [Retry {attempt}/{max_tries}] Drive rate limit on {fid}, sleeping {wait_s}s...", flush=True)
            time.sleep(wait_s)
            continue
        raise RuntimeError(f"download {fid} failed: {err[:300]}")
    raise RuntimeError(f"download {fid} failed after retries")


def extract_text(fp: pathlib.Path) -> tuple[str, int, str]:
    ext = fp.suffix.lower()
    try:
        if ext == ".pdf":
            raw = fp.read_bytes()
            if raw[:4] != b"%PDF":
                return "", 0, "not_pdf"
            p = subprocess.run(["pdftotext", str(fp), "-"], capture_output=True, text=True, timeout=60)
            pi = subprocess.run(["pdfinfo", str(fp)], capture_output=True, text=True, timeout=15)
            m = re.search(r"Pages:\s+(\d+)", pi.stdout or "")
            pages = int(m.group(1)) if m else 0
            return p.stdout or "", pages, ""
        if ext == ".docx":
            with zipfile.ZipFile(fp, "r") as zf:
                xml_bytes = zf.read("word/document.xml")
            root = ET.fromstring(xml_bytes)
            txt = "\n".join("".join(p.itertext()) for p in root.iter() if p.tag.endswith("}p"))
            return txt, 1, ""
        if ext == ".doc":
            p = subprocess.run(["antiword", str(fp)], capture_output=True, text=True, timeout=30)
            if p.returncode == 0 and len(p.stdout.strip()) > 50:
                return p.stdout, 1, ""
            return "", 0, "doc_antiword_empty"
        if ext in (".html", ".htm", ".txt", ".md"):
            raw = fp.read_bytes()
            for enc in ("utf-8", "gb18030", "gbk"):
                try:
                    s = raw.decode(enc)
                    break
                except Exception:
                    s = ""
            if ext in (".html", ".htm"):
                soup = BeautifulSoup(s, "html.parser")
                body = soup.find(id="js_content") or soup
                return body.get_text("\n", strip=True), 1, ""
            return s, 1, ""
        return "", 0, f"unsupported_{ext}"
    except Exception as e:
        return "", 0, f"err:{type(e).__name__}:{str(e)[:80]}"


def find_snippets(txt: str) -> list[str]:
    clean = re.sub(r"\s+", " ", txt)
    snips = []
    for m in re.finditer(r"(?:毕业去向落实率|初次就业率|年终就业率|总体就业率|总就业率|就业率|毕业生.{0,12}人|落实率|升学率|深造率)", clean):
        start = max(0, m.start() - 60)
        end = min(len(clean), m.end() + 140)
        seg = clean[start:end]
        if any(ch.isdigit() for ch in seg) and seg not in snips:
            snips.append(seg)
            if len(snips) >= 8:
                break
    return snips


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True, help="Campaign tag e.g. an_wave2b")
    ap.add_argument("--max-zips", type=int, default=0, help="Max new ZIPs to pull this run (0 = all)")
    args = ap.parse_args()
    tag = args.tag

    scan = json.loads(SCAN_JSON.read_text(encoding="utf-8"))
    new_zips = scan.get("new_zips", [])
    if args.max_zips > 0:
        new_zips = new_zips[: args.max_zips]
    if not new_zips:
        print("[NO NEW ZIPS] Nothing to pull.", flush=True)
        return 0

    drop_dir = INGEST_DIR / f"drop_{tag}"
    drop_dir.mkdir(parents=True, exist_ok=True)

    done_data = json.loads(INGESTED_JSON.read_text(encoding="utf-8"))
    done_ids = set(done_data["done_ids"] if isinstance(done_data, dict) else done_data)

    for z in new_zips:
        fid, name = z["id"], z["name"]
        u_dir = drop_dir / f"u_{fid[:10]}"
        if u_dir.exists() and any(u_dir.iterdir()):
            print(f"  [RESUME-SKIP] {name} already unpacked -> {u_dir.name}", flush=True)
            done_ids.add(fid)
            INGESTED_JSON.write_text(json.dumps({"done_ids": sorted(done_ids)}, ensure_ascii=False, indent=2), encoding="utf-8")
            continue
        zpath = drop_dir / f"{fid}.zip"
        print(f"  [PULL] {name} ({z.get('size','')}) -> {fid}", flush=True)
        gdrive_download_retry(fid, zpath)
        u_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zpath, "r") as zf:
            zf.extractall(u_dir)
        zpath.unlink()
        done_ids.add(fid)
        INGESTED_JSON.write_text(json.dumps({"done_ids": sorted(done_ids)}, ensure_ascii=False, indent=2), encoding="utf-8")
        time.sleep(5)

    # Build manifest url lookup & university registry
    reg = {r["uni_name_cn"]: r for r in json.loads(REG_JSON.read_text(encoding="utf-8"))}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}
    t1_any_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", ""))}
    t2_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if not is_t1(r.get("extraction_method", ""))}
    t1_dest_unis = {u for u, _ in t1_dest_keys}

    meta_by_file: dict[str, dict] = {}
    for mf in sorted(drop_dir.rglob("manifest.jsonl")):
        for ln in mf.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not ln.strip():
                continue
            try:
                rec = json.loads(ln)
                fn = rec.get("local_file") or rec.get("filename") or ""
                if fn:
                    meta_by_file[fn] = rec
            except Exception:
                pass

    all_files = [
        p for p in sorted(drop_dir.rglob("*"))
        if p.is_file() and p.name != "manifest.jsonl" and not p.name.startswith(".") and p.suffix.lower() in {".pdf", ".docx", ".doc", ".html", ".htm", ".txt"}
    ]

    buckets: dict[str, list[dict]] = defaultdict(list)
    seen_sha: set[str] = set()
    for fp in all_files:
        raw = fp.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        if sha in seen_sha:
            continue
        seen_sha.add(sha)

        meta = meta_by_file.get(fp.name, {})
        uni = meta.get("uni_name_cn", "")
        yr = int(meta.get("cohort_year") or 0)
        if not uni or not yr:
            m = re.match(r"^([^_]+)_(\d{4})_", fp.name)
            if m:
                uni = uni or m.group(1)
                yr = yr or int(m.group(2))
        if uni not in reg:
            buckets["unmatched"].append({"filename": fp.name, "path": str(fp), "uni_name_cn": uni, "cohort_year": yr, "sha256": sha})
            continue

        lvl = reg[uni].get("level", "专科")
        is_ug = (lvl == "本科")
        in_t1_dest = (uni, yr) in t1_dest_keys
        in_t1_any = (uni, yr) in t1_any_keys
        in_t2 = (uni, yr) in t2_keys
        is_z0 = uni not in t1_dest_unis

        item_base = {
            "tag": tag,
            "path": str(fp),
            "filename": fp.name,
            "size_kb": round(len(raw) / 1024, 1),
            "sha256": sha,
            "ext": fp.suffix.lower(),
            "uni_name_cn": uni,
            "cohort_year": yr,
            "source_url": meta.get("source_url", ""),
            "in_t1_with_dest": in_t1_dest,
            "in_t1_any": in_t1_any,
            "in_t2": in_t2,
            "is_zero_t1_uni": is_z0,
            "uni_level": lvl,
        }

        if in_t1_dest:
            buckets["already_t1"].append(item_base)
            continue

        txt, pages, err = extract_text(fp)
        cjk_len = len(re.findall(r"[\u4e00-\u9fff]", txt))
        item_base["pages"] = pages
        item_base["cjk_len"] = cjk_len
        item_base["err"] = err

        if cjk_len < 120 or "_img.pdf" in fp.name or "_wximgs.pdf" in fp.name:
            item_base["parsed"] = {}
            item_base["snippets"] = []
            buckets["scanned"].append(item_base)
            continue

        raw_p = parse_text_upgraded(txt, yr, is_ug)
        parsed = raw_p[0] if isinstance(raw_p, tuple) else (raw_p or {})
        item_base["parsed"] = parsed or {}
        item_base["snippets"] = find_snippets(txt)

        if parsed and parsed.get("dest_rate") is not None:
            buckets["parsed_hits"].append(item_base)
        else:
            buckets["manual_text"].append(item_base)

    out = {
        "total": len(seen_sha),
        "already_t1": buckets["already_t1"],
        "parsed_hits": buckets["parsed_hits"],
        "manual_text": buckets["manual_text"],
        "scanned": buckets["scanned"],
        "unmatched": buckets["unmatched"],
    }
    cands_p = INGEST_DIR / f"{tag}_candidates.json"
    cands_p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")

    # Write compact audit tables for immediate verbatim inspection
    with (INGEST_DIR / f"{tag}_audit_parsed.txt").open("w", encoding="utf-8") as fh:
        for i, x in enumerate(buckets["parsed_hits"], 1):
            p = x["parsed"]
            fs = p.get("further_study_rate") if p.get("further_study_rate") is not None else p.get("ba_further_study_rate")
            fh.write(f"=== {i}. {x['uni_name_cn']} {x['cohort_year']} | {x['uni_level']} | z0={x['is_zero_t1_uni']} | {x['filename']} ===\n")
            fh.write(f"  parsed: dest={p.get('dest_rate')} grads={p.get('total_graduates')} fs={fs} inc={p.get('monthly_income_rmb')}\n")
            for s in x["snippets"][:4]:
                fh.write(f"  >> {s[:220]}\n")

    with (INGEST_DIR / f"{tag}_audit_manual.txt").open("w", encoding="utf-8") as fh:
        for i, x in enumerate(buckets["manual_text"], 1):
            fh.write(f"=== {i}. {x['uni_name_cn']} {x['cohort_year']} | {x['uni_level']} | z0={x['is_zero_t1_uni']} | {x['filename']} (cjk={x['cjk_len']}) ===\n")
            for s in x["snippets"][:6]:
                fh.write(f"  >> {s[:220]}\n")

    print(
        f"[TRIAGE DONE tag={tag}] unique_files={len(seen_sha)} | already_t1={len(buckets['already_t1'])} | "
        f"parsed_hits={len(buckets['parsed_hits'])} | manual_text={len(buckets['manual_text'])} | "
        f"scanned={len(buckets['scanned'])} | unmatched={len(buckets['unmatched'])} -> {cands_p}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
