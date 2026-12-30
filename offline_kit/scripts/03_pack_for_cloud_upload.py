#!/usr/bin/env python3
"""
03_pack_for_cloud_upload.py
===========================
将 `offline_output/` 下已采集/整理好的所有原件与 `manifest.jsonl` 无损打包（`ZIP_STORED`），
自动按 450 MB 分卷，生成可直接拖入 Google Drive `00_Offline_China_IP_Dropoff` 文件夹的 ZIP 包。
"""

from __future__ import annotations

import datetime
import json
import pathlib
import zipfile

KIT_ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_ROOT = KIT_ROOT / "offline_output"
DROP_DIR = KIT_ROOT / "ready_to_upload"
MAX_VOL_BYTES = 450 * 1024 * 1024  # 450 MB per volume


def main() -> int:
    if not OUT_ROOT.exists():
        print(f"[INFO] 尚无待打包文件，请先运行 01 或 02 脚本（目录不存在: {OUT_ROOT}）")
        return 0

    DROP_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.datetime.now().strftime("%Y%m%d_%H%M")

    # Merge all manifest.jsonl rows and collect all files deduplicated by sha256
    merged_rows: list[dict] = []
    seen_sha: set[str] = set()
    files_to_pack: list[tuple[pathlib.Path, str]] = []

    for mf in sorted(OUT_ROOT.rglob("manifest.jsonl")):
        base = mf.parent / "files"
        for ln in mf.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            r = json.loads(ln)
            sha = r.get("sha256", "")
            if sha and sha in seen_sha:
                continue
            if sha:
                seen_sha.add(sha)
            merged_rows.append(r)
            for key in ("local_file", "html_file"):
                fn = r.get(key)
                if fn:
                    fp = base / fn
                    if fp.exists():
                        files_to_pack.append((fp, f"files/{fn}"))

    if not merged_rows:
        print("[INFO] manifest.jsonl 为空，暂无可打包的原件。")
        return 0

    # Deduplicate archive paths
    dedup_files: list[tuple[pathlib.Path, str]] = []
    seen_arc: set[str] = set()
    for fp, arc in files_to_pack:
        if arc not in seen_arc:
            seen_arc.add(arc)
            dedup_files.append((fp, arc))

    manifest_bytes = ("\n".join(json.dumps(r, ensure_ascii=False) for r in merged_rows) + "\n").encode("utf-8")

    # Split into volumes <= 450 MB
    vols: list[list[tuple[pathlib.Path, str]]] = [[]]
    cur_sz = 0
    for fp, arc in dedup_files:
        sz = fp.stat().st_size
        if vols[-1] and cur_sz + sz > MAX_VOL_BYTES:
            vols.append([])
            cur_sz = 0
        vols[-1].append((fp, arc))
        cur_sz += sz

    created = []
    for vi, items in enumerate(vols, 1):
        zname = f"offline_dropoff_{ts}_vol{vi:02d}_{len(items)}files.zip"
        zpath = DROP_DIR / zname
        with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_STORED) as zf:
            if vi == 1:
                zf.writestr("manifest.jsonl", manifest_bytes)
            for fp, arc in items:
                zf.write(fp, arcname=arc)
        created.append((zpath, zpath.stat().st_size / (1024 * 1024)))

    print(f"[PACK DONE] 共汇总 {len(merged_rows)} 条记录 / {len(dedup_files)} 个原件文件：")
    for zp, mb in created:
        print(f"  -> {zp} ({mb:.1f} MB)")
    print("\n请将上述 ZIP 文件拖入 Google Drive 的 `00_Offline_China_IP_Dropoff` 文件夹，然后通知云端一键合并！")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
