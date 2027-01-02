#!/usr/bin/env python3
"""
sync_to_feishu_miaoda.py
========================
Syncs ONLY `index.html` + slimmed pure-JSON `data/tracker-data.json` (ZERO raw PDFs/DOCs/ZIPs)
from `us_cn_campus_ai_tracker` into `/home/antigravity/workspace/miaoda_campus_ai_dashboard`,
commits, pushes to `origin sprint/default`, and triggers a Feishu Miaoda html release.
"""

from __future__ import annotations

import json
import pathlib
import re
import subprocess
import time

SRC_ROOT = pathlib.Path("/home/antigravity/workspace/us_cn_campus_ai_tracker")
DST_ROOT = pathlib.Path("/home/antigravity/workspace/miaoda_campus_ai_dashboard")
APP_ID = "app_17n0gpwkhkn"

USED_KEYS = {
    "ba_further_study_rate", "cohort_year", "dest_rate", "direct_emp_rate",
    "extraction_method", "flexible_emp_rate", "further_study_rate",
    "home_prov_emp_rate", "it_tech_ind_rate", "local_archive", "province",
    "public_sector_rate", "sha256", "soe_emp_rate", "source_url",
    "total_graduates", "uni_name_cn", "uni_tier",
}


def main() -> int:
    (DST_ROOT / "data").mkdir(parents=True, exist_ok=True)
    html = (SRC_ROOT / "index.html").read_text(encoding="utf-8")
    (DST_ROOT / "index.html").write_text(html, encoding="utf-8")

    d = json.loads((SRC_ROOT / "data" / "tracker-data.json").read_text(encoding="utf-8"))
    d["cn_uni_panel"] = [
        {k: v for k, v in r.items() if k in USED_KEYS and v is not None}
        for r in d["cn_uni_panel"]
    ]
    out_json = DST_ROOT / "data" / "tracker-data.json"
    out_json.write_text(json.dumps(d, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")

    st = subprocess.run(["git", "-C", str(DST_ROOT), "status", "--porcelain"], capture_output=True, text=True).stdout.strip()
    if not st:
        print("[MIAODA SYNC] No changes to publish.", flush=True)
        return 0

    n_rows = len(d["cn_uni_panel"])
    subprocess.run(["git", "-C", str(DST_ROOT), "add", "index.html", "data/tracker-data.json"], check=True)
    subprocess.run(["git", "-C", str(DST_ROOT), "commit", "-m", f"data: sync pure JSON snapshot ({n_rows} rows, zero attachments)"], check=True)
    p_push = subprocess.run(["git", "-C", str(DST_ROOT), "push", "origin", "sprint/default"], capture_output=True, text=True)
    if p_push.returncode != 0:
        subprocess.run(["lark-cli", "apps", "+git-credential-init", "--app-id", APP_ID, "--as", "user"], check=True)
        subprocess.run(["git", "-C", str(DST_ROOT), "push", "origin", "sprint/default"], check=True)

    rel_out = subprocess.run(
        ["lark-cli", "apps", "+release-create", "--app-id", APP_ID, "--branch", "sprint/default", "--as", "user"],
        capture_output=True, text=True, check=True,
    ).stdout
    rel_id = json.loads(rel_out)["data"]["release_id"]
    print(f"[MIAODA RELEASE CREATED] release_id={rel_id}", flush=True)
    for i in range(1, 16):
        time.sleep(15)
        g_out = subprocess.run(
            ["lark-cli", "apps", "+release-get", "--app-id", APP_ID, "--release-id", rel_id, "--as", "user"],
            capture_output=True, text=True,
        ).stdout
        gj = json.loads(g_out)
        rel = gj.get("data", {}).get("release") or gj.get("data") or {}
        status = rel.get("status", "")
        print(f"  [poll {i}] status={status} online_url={rel.get('online_url', '')}", flush=True)
        if status in ("finished", "failed"):
            break
        if (rel.get("current_node_info") or {}).get("current_status") == "PENDING":
            break
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
