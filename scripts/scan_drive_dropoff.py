#!/usr/bin/env python3
"""
scan_drive_dropoff.py
=====================
Polite, rate-limit-safe scanner for Google Drive folder `00_Offline_China_IP_Dropoff`
(`1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq`). Compares against
`data/offline_ingest/ingested_drive_ids.json` and reports any new uningested ZIPs
or other newly uploaded files (e.g., local Qichacha firm lookup CSVs).
"""

from __future__ import annotations

import datetime
import json
import pathlib
import re
import subprocess
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
DROPOFF_ID = "1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq"
INGESTED_JSON = ROOT / "data" / "offline_ingest" / "ingested_drive_ids.json"

# Known non-dropoff reference files living in the dropoff folder
KNOWN_REF_IDS = {
    "1WgoVlswOuUqEPzVBdLWbH7dSkBuo1yhH",  # offline_china_ip_gap_kit_v1.zip
    "1h9W-BlrRORpkr9adr1DtZWwX8Xyf3Vro",  # moe_24365_pending_4237_firms_for_local_lookup.csv
    "1bpkXQrIQpkTQBT26NHDpVca-47AL0z7Y",  # moe_24365_all_5417_firms_master.csv
}


def ls_dropoff_with_retry(max_tries: int = 5) -> str:
    for attempt in range(1, max_tries + 1):
        p = subprocess.run(
            ["gdrive", "readonly", "ls", DROPOFF_ID, "--max", "0"],
            capture_output=True,
            text=True,
        )
        if p.returncode == 0:
            return p.stdout
        err = (p.stderr or p.stdout or "").strip()
        if "RATE_LIMIT_EXCEEDED" in err or "403" in err or "429" in err:
            wait_s = 20 * attempt
            print(f"  [Retry {attempt}/{max_tries}] Drive rate limit, sleeping {wait_s}s...", flush=True)
            time.sleep(wait_s)
            continue
        raise RuntimeError(f"gdrive ls failed: {err[:300]}")
    raise RuntimeError("gdrive ls failed after retries")


def main() -> int:
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    now_bjt = now_utc + datetime.timedelta(hours=8)
    done_data = json.loads(INGESTED_JSON.read_text(encoding="utf-8"))
    done_ids = set(done_data["done_ids"] if isinstance(done_data, dict) else done_data)

    raw = ls_dropoff_with_retry()
    new_zips = []
    new_other = []
    total_rows = 0

    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("ID ") or line.startswith("--"):
            continue
        parts = re.split(r"\s{2,}", line)
        if len(parts) < 3:
            continue
        fid, name, mime = parts[0].strip(), parts[1].strip(), parts[2].strip()
        size = parts[3].strip() if len(parts) >= 4 else ""
        total_rows += 1
        if fid in done_ids or fid in KNOWN_REF_IDS:
            continue
        if "zip" in mime.lower() or name.endswith(".zip"):
            new_zips.append({"id": fid, "name": name, "mime": mime, "size": size})
        else:
            new_other.append({"id": fid, "name": name, "mime": mime, "size": size})

    print(
        f"[SCAN] UTC={now_utc.strftime('%Y-%m-%d %H:%M:%S')} | BJT={now_bjt.strftime('%H:%M:%S')} | "
        f"folder_items={total_rows} | tracked_done={len(done_ids)} | "
        f"NEW_ZIPS={len(new_zips)} | NEW_OTHER={len(new_other)}",
        flush=True,
    )
    for z in new_zips:
        print(f"  [NEW ZIP] {z['id']}  {z['name']}  ({z['size']})", flush=True)
    for o in new_other:
        print(f"  [NEW OTHER] {o['id']}  {o['name']}  ({o['mime']} | {o['size']})", flush=True)

    out = {
        "scan_utc": now_utc.isoformat(),
        "scan_bjt": now_bjt.strftime("%Y-%m-%d %H:%M:%S"),
        "new_zips": new_zips,
        "new_other": new_other,
    }
    (ROOT / "data" / "offline_ingest" / "latest_drive_scan.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
