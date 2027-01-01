#!/usr/bin/env python3
"""
04_auto_pack_and_upload_gdrive.py
=================================
支持在「其他 Agent 正在持续下载」的同时，安全、无冲突地进行【增量打包 + 自动上传 Google Drive】：
  1. 绝不移动/删除正在写入的 `manual_reports/` 和 `wechat_links.csv`；
  2. 自动跳过 `_skipped/` 目录及最近 30 秒内仍在修改的半成品文件；
  3. 用 `.auto_upload_state.json` 记录已成功上传的原件 SHA-256 与公众号 URL，每次只增量打包新文件；
  4. 自动检测两种上传通道（二选一）：
     - 通道 A（rclone，推荐纯终端）：直传至 `00_Offline_China_IP_Dropoff`（Folder ID: 1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq）
     - 通道 B（Google Drive 桌面版同步盘）：自动寻找 `~/Library/CloudStorage/GoogleDrive-*/.../00_Offline_China_IP_Dropoff` 并拷入
  5. 支持单次运行，也支持 `--watch 1800`（每 30 分钟自动检测并增量上传一次，无人值守）。

用法示例：
  # 单次立即打包并上传当前所有新增文件：
  python3 scripts/04_auto_pack_and_upload_gdrive.py

  # 后台挂机：每 30 分钟检查一次，攒够 10 个新文件就自动打包上传：
  python3 scripts/04_auto_pack_and_upload_gdrive.py --watch 1800 --min-files 10
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import importlib.util
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile

KIT_ROOT = pathlib.Path(__file__).resolve().parent.parent
MANUAL_DIR = KIT_ROOT / "manual_reports"
WECHAT_CSV = KIT_ROOT / "wechat_links.csv"
DROP_DIR = KIT_ROOT / "ready_to_upload"
STATE_FILE = KIT_ROOT / ".auto_upload_state.json"

GDRIVE_DROPOFF_FOLDER_ID = "1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq"
MAX_VOL_BYTES = 450 * 1024 * 1024
ALLOWED_EXTS = {"pdf", "docx", "doc", "html", "htm", "png", "jpg", "jpeg", "webp"}


def _load_normalizer():
    spec = importlib.util.spec_from_file_location(
        "wx_norm", KIT_ROOT / "scripts" / "02_wechat_article_fetcher_and_normalizer.py"
    )
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def _load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"uploaded_source_shas": [], "uploaded_urls": [], "uploaded_zips": []}


def _save_state(st: dict) -> None:
    STATE_FILE.write_text(json.dumps(st, ensure_ascii=False, indent=2), encoding="utf-8")


def _sha256_file(p: pathlib.Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _find_desktop_dropoff(explicit_dir: str | None) -> pathlib.Path | None:
    if explicit_dir:
        p = pathlib.Path(explicit_dir).expanduser()
        return p if p.is_dir() else None
    cloud = pathlib.Path.home() / "Library" / "CloudStorage"
    if not cloud.exists():
        return None
    for base in sorted(cloud.glob("GoogleDrive-*")):
        for hit in base.rglob("00_Offline_China_IP_Dropoff"):
            if hit.is_dir():
                return hit
    return None


def _find_rclone_remote(preferred: str | None) -> str | None:
    if not shutil.which("rclone"):
        return None
    try:
        out = subprocess.check_output(["rclone", "listremotes"], text=True, stderr=subprocess.DEVNULL)
    except Exception:
        return None
    remotes = [ln.strip().rstrip(":") for ln in out.splitlines() if ln.strip()]
    if not remotes:
        return None
    if preferred:
        return preferred if preferred in remotes else None
    for cand in ("gdrive", "google-drive", "googledrive", "drive"):
        for r in remotes:
            if r.lower() == cand:
                return r
    return remotes[0]


def _upload_zip(zip_path: pathlib.Path, rclone_remote: str | None, desktop_dir: pathlib.Path | None) -> bool:
    if rclone_remote:
        cmd = [
            "rclone", "copy", str(zip_path), f"{rclone_remote}:",
            f"--drive-root-folder-id={GDRIVE_DROPOFF_FOLDER_ID}",
            "--transfers=2", "--retries=5", "-P",
        ]
        print(f"  [UPLOAD via rclone:{rclone_remote}] {zip_path.name} -> 00_Offline_China_IP_Dropoff ...", flush=True)
        r = subprocess.run(cmd)
        if r.returncode == 0:
            print(f"  [UPLOAD OK] {zip_path.name}", flush=True)
            return True
        print(f"  [UPLOAD ERR] rclone exit={r.returncode}", flush=True)
        return False

    if desktop_dir:
        dst = desktop_dir / zip_path.name
        print(f"  [UPLOAD via Google Drive Desktop] {zip_path.name} -> {dst}", flush=True)
        shutil.copy2(zip_path, dst)
        print(f"  [COPY OK] Google Drive 桌面版将在后台自动同步 {zip_path.name}", flush=True)
        return True

    print("  [WARN] 未检测到 rclone 配置或 Google Drive 桌面版目录，ZIP 已保存在本地 ready_to_upload/。", flush=True)
    return False


def _scan_new_inputs(state: dict, settle_secs: int) -> tuple[list[tuple[pathlib.Path, str]], list[str]]:
    seen_shas = set(state.get("uploaded_source_shas", []))
    seen_urls = set(state.get("uploaded_urls", []))
    now = time.time()

    new_files: list[tuple[pathlib.Path, str]] = []
    if MANUAL_DIR.exists():
        for fp in sorted(MANUAL_DIR.rglob("*")):
            if not fp.is_file():
                continue
            if any(part.startswith("_") or part.startswith(".") for part in fp.relative_to(MANUAL_DIR).parts):
                continue
            ext = fp.suffix.lower().lstrip(".")
            if ext not in ALLOWED_EXTS:
                continue
            try:
                st = fp.stat()
            except OSError:
                continue
            if st.st_size < 2000 or (now - st.st_mtime) < settle_secs:
                continue
            sha = _sha256_file(fp)
            if sha not in seen_shas:
                seen_shas.add(sha)
                new_files.append((fp, sha))

    new_url_lines: list[str] = []
    if WECHAT_CSV.exists():
        try:
            lines = WECHAT_CSV.read_text(encoding="utf-8", errors="ignore").splitlines()
        except Exception:
            lines = []
        for ln in lines:
            s = ln.strip()
            if not s or s.startswith("#") or "mp.weixin.qq.com" not in s:
                continue
            url_part = s.split(",")[-1].strip()
            if url_part not in seen_urls:
                seen_urls.add(url_part)
                new_url_lines.append(s)

    return new_files, new_url_lines


def run_once(args: argparse.Namespace) -> int:
    rclone_remote = _find_rclone_remote(args.rclone_remote) if not args.gdrive_dir else None
    desktop_dir = _find_desktop_dropoff(args.gdrive_dir) if not rclone_remote else None

    if not rclone_remote and not desktop_dir and not args.dry_run:
        print(
            "[ERROR] 未检测到自动上传通道！请任选其一：\n"
            "  方案 A（纯终端推荐）：brew install rclone && rclone config  （新建名为 gdrive 的 Google Drive 远程）\n"
            "  方案 B（桌面同步盘）：打开 Google Drive 桌面版，或用 --gdrive-dir 指定本地同步目录",
            file=sys.stderr,
        )
        return 2

    state = _load_state()
    new_files, new_url_lines = _scan_new_inputs(state, args.settle_secs)
    total_new = len(new_files) + len(new_url_lines)
    ts_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(
        f"[{ts_str}] 扫描新增稳定文件: manual_reports={len(new_files)}, wechat_links={len(new_url_lines)} "
        f"(阈值 min_files={args.min_files})",
        flush=True,
    )
    if total_new < args.min_files:
        return 0

    if args.dry_run:
        for fp, _ in new_files[:20]:
            print(f"  [DRY-RUN FILE] {fp.name}")
        for ln in new_url_lines[:20]:
            print(f"  [DRY-RUN URL]  {ln[:100]}")
        return 0

    wx_norm = _load_normalizer()
    uni_list = wx_norm._load_known_unis()

    with tempfile.TemporaryDirectory(prefix="auto_sync_") as td:
        tmp_root = pathlib.Path(td)
        stage_in = tmp_root / "in_files"
        stage_out = tmp_root / "out"
        stage_files = stage_out / "files"
        stage_mf = stage_out / "manifest.jsonl"
        stage_in.mkdir(parents=True)
        stage_files.mkdir(parents=True)

        # Redirect normalizer output to isolated temp folder so we never collide with other runs
        wx_norm.OUT_DIR = stage_out
        wx_norm.FILES_DIR = stage_files
        wx_norm.MANIFEST_F = stage_mf

        if new_files:
            for idx, (fp, _) in enumerate(new_files):
                shutil.copy2(fp, stage_in / f"{idx:04d}_{fp.name}")
            wx_norm.import_local_dir(stage_in, uni_list)

        if new_url_lines:
            tmp_csv = tmp_root / "new_wechat.csv"
            tmp_csv.write_text("\n".join(new_url_lines) + "\n", encoding="utf-8")
            wx_norm.fetch_wechat_urls(tmp_csv, uni_list)

        if not stage_mf.exists():
            print("  [INFO] 标准化后无可打包记录，跳过本次上传。", flush=True)
            return 0

        merged_rows = [json.loads(ln) for ln in stage_mf.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if not merged_rows:
            return 0

        dedup_files: list[tuple[pathlib.Path, str]] = []
        seen_arc: set[str] = set()
        for r in merged_rows:
            for key in ("local_file", "html_file"):
                fn = r.get(key)
                if fn:
                    fp = stage_files / fn
                    arc = f"files/{fn}"
                    if fp.exists() and arc not in seen_arc:
                        seen_arc.add(arc)
                        dedup_files.append((fp, arc))

        manifest_bytes = ("\n".join(json.dumps(r, ensure_ascii=False) for r in merged_rows) + "\n").encode("utf-8")
        vols: list[list[tuple[pathlib.Path, str]]] = [[]]
        cur_sz = 0
        for fp, arc in dedup_files:
            sz = fp.stat().st_size
            if vols[-1] and cur_sz + sz > MAX_VOL_BYTES:
                vols.append([])
                cur_sz = 0
            vols[-1].append((fp, arc))
            cur_sz += sz

        DROP_DIR.mkdir(parents=True, exist_ok=True)
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M")
        zips_created: list[pathlib.Path] = []
        for vi, items in enumerate(vols, 1):
            zname = f"offline_dropoff_{ts}_autosync_vol{vi:02d}_{len(items)}files.zip"
            zpath = DROP_DIR / zname
            with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_STORED) as zf:
                if vi == 1:
                    zf.writestr("manifest.jsonl", manifest_bytes)
                for fp, arc in items:
                    zf.write(fp, arcname=arc)
            zips_created.append(zpath)
            print(f"  [PACKED] {zpath.name} ({zpath.stat().st_size/(1024*1024):.1f} MB)", flush=True)

    all_ok = True
    for zp in zips_created:
        if not _upload_zip(zp, rclone_remote, desktop_dir):
            all_ok = False
            break

    if all_ok:
        state["uploaded_source_shas"] = sorted(set(state.get("uploaded_source_shas", [])) | {sha for _, sha in new_files})
        state["uploaded_urls"] = sorted(
            set(state.get("uploaded_urls", [])) | {ln.split(",")[-1].strip() for ln in new_url_lines}
        )
        state.setdefault("uploaded_zips", []).extend([zp.name for zp in zips_created])
        _save_state(state)
        print(
            f"[AUTO-SYNC SUCCESS] 本次增量上传 {len(merged_rows)} 条记录 ({len(zips_created)} 卷 ZIP)，已记录状态防重。",
            flush=True,
        )
        return 0
    return 1


def main() -> int:
    ap = argparse.ArgumentParser(description="并发安全增量打包并自动上传到 Google Drive 00_Offline_China_IP_Dropoff")
    ap.add_argument("--watch", type=int, default=0, help="持续监控间隔秒数（如 1800 表示每30分钟自动检查上传一次；0=只跑一次）")
    ap.add_argument("--min-files", type=int, default=1, help="至少累计多少个新文件才打包上传（watch模式建议设 10 或 20）")
    ap.add_argument("--settle-secs", type=int, default=30, help="跳过最近 N 秒内仍在写入的文件（默认 30 秒，防打入半成品）")
    ap.add_argument("--rclone-remote", default=None, help="指定 rclone remote 名称（默认自动识别 gdrive）")
    ap.add_argument("--gdrive-dir", default=None, help="手动指定本地 Google Drive 桌面版 00_Offline_China_IP_Dropoff 路径")
    ap.add_argument("--dry-run", action="store_true", help="只预览将会上传哪些新增文件，不打包不上传")
    args = ap.parse_args()

    if args.watch > 0:
        print(f"[WATCH MODE] 启动后台自动增量同步：每 {args.watch}s 检查一次，阈值={args.min_files} 个新文件（Ctrl+C 停止）", flush=True)
        while True:
            try:
                run_once(args)
            except KeyboardInterrupt:
                print("\n[STOPPED] 已安全退出监控。")
                return 0
            except Exception as e:
                print(f"[WARN] 本轮异常将在下轮重试: {e}", flush=True)
            time.sleep(args.watch)
    else:
        return run_once(args)


if __name__ == "__main__":
    raise SystemExit(main())
