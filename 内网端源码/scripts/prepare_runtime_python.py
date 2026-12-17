from __future__ import annotations

import argparse
import json
import os
import re
import runpy
import shutil
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TARGET_ROOT = PROJECT_ROOT / "runtime" / "python"
RUNTIME_META_FILENAME = ".qjpt_runtime.json"


def _normalize_runtime_root(raw: Path) -> Path:
    path = raw.expanduser().resolve()
    if path.is_file():
        path = path.parent
    if path.name.lower() in {"scripts", "bin"} and (path.parent / "Lib").exists():
        return path.parent
    return path


def _looks_like_runtime_root(path: Path) -> bool:
    return (
        path.exists()
        and path.is_dir()
        and (path / "Lib").is_dir()
        and any((path / candidate).exists() for candidate in ("python.exe", "python"))
    )


def resolve_source_runtime_root(explicit: str | None = None) -> Path:
    candidates: list[Path] = []
    if explicit:
        candidates.append(_normalize_runtime_root(Path(explicit)))
    candidates.extend(
        [
            _normalize_runtime_root(Path(sys.base_prefix)),
            _normalize_runtime_root(Path(sys.executable)),
            _normalize_runtime_root(Path(sys.prefix)),
        ]
    )
    seen: set[Path] = set()
    for candidate in candidates:
        if candidate in seen:
            continue
        seen.add(candidate)
        if _looks_like_runtime_root(candidate):
            return candidate
    joined = ", ".join(str(path) for path in candidates if str(path))
    raise RuntimeError(f"未找到可复制的 Python 运行时目录。已尝试: {joined}")


def packages():
    specs = runpy.run_path(str(PROJECT_ROOT / "app/shared/runtime_dependency_spec.py"))
    required = specs["normalized_runtime_dependency_specs"]()
    rows = json.loads(
        (PROJECT_ROOT / "runtime_dependency_lock.json").read_text(encoding="utf-8-sig")
    )["packages"]
    versions = {}
    for row in rows:
        name, version = row["package"], row["version"]
        if (
            not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", name)
            or not re.fullmatch(r"[0-9][a-zA-Z0-9.]+", version)
            or name in versions
        ):
            raise ValueError(f"依赖锁条目重复或无效: {name}")
        versions[name] = version
    imports = {r["package"]: r["import_name"] for r in rows}
    if not required or any(
        imports.get(item["package"]) != item["import_name"] for item in required
    ):
        raise ValueError(
            "依赖锁与内网端要求不一致，请先核对 runtime_dependency_lock.json"
        )
    return rows


def copy_python(source, stage):
    for path in source.iterdir():
        if path.is_file() and (
            path.name.lower() in {"python.exe", "pythonw.exe", "license.txt"}
            or re.fullmatch(
                r"(python\d+|vcruntime[\d_]+)\.dll", path.name, re.IGNORECASE
            )
        ):
            shutil.copy2(path, stage / path.name)
    for name in ("Lib", "DLLs", "tcl"):
        if name == "tcl" and not (source / name).is_dir():
            continue
        shutil.copytree(
            source / name,
            stage / name,
            ignore=shutil.ignore_patterns(
                "site-packages",
                "test",
                "__pycache__",
                "*.pyc",
                "*.pyo",
                "sitecustomize.py",
                "usercustomize.py",
            ),
        )


def run(root, *args, offline=False):
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.upper().startswith(("PYTHON", "PIP_"))
    }
    env.update(
        PYTHONNOUSERSITE="1",
        PYTHONUTF8="1",
        PIP_CONFIG_FILE=os.devnull,
        PLAYWRIGHT_BROWSERS_PATH=str(root / "ms-playwright"),
        NODE_NO_WARNINGS="1",
    )
    if offline:
        env.update(PIP_NO_INDEX="1", PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD="1")
    subprocess.run(
        [str(root / "python.exe"), "-I", "-X", "utf8", "-B", *args],
        env=env,
        cwd=root,
        check=True,
        timeout=900,
    )


def prepare_browser(root):
    # Copy only the versions expected by this Playwright driver. Its installer
    # supplies missing executables without relying on a target user's cache.
    cache = Path(os.environ.get("LOCALAPPDATA", str(Path.home()))) / "ms-playwright"
    manifest = root / "Lib/site-packages/playwright/driver/package/browsers.json"
    for browser in json.loads(manifest.read_text(encoding="utf8"))["browsers"]:
        if browser["name"] not in {
            "chromium",
            "chromium-headless-shell",
            "ffmpeg",
            "winldd",
        }:
            continue
        name = browser["name"].replace("-", "_") + "-" + browser["revision"]
        if (cache / name / "INSTALLATION_COMPLETE").is_file():
            shutil.copytree(cache / name, root / "ms-playwright" / name)
    run(root, "-m", "playwright", "install", "chromium")


def check_offline():
    import encodings
    import importlib
    import importlib.metadata as md
    import sqlite3  # noqa: F401
    import ssl  # noqa: F401

    root = Path.cwd().resolve()
    project = PROJECT_ROOT
    if Path(sys.prefix).resolve() != root or not Path(
        encodings.__file__
    ).resolve().is_relative_to(root):
        raise RuntimeError("未使用随包标准库")
    rows = json.loads(
        (project / "runtime_dependency_lock.json").read_text(encoding="utf-8-sig")
    )["packages"]
    for row in rows:
        module = importlib.import_module(row["import_name"])
        if md.version(row["package"]) != row["version"] or not Path(
            module.__file__
        ).resolve().is_relative_to(root):
            raise RuntimeError("依赖版本或路径不符: " + row["package"])
    from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey  # noqa: F401
    from PIL import Image  # noqa: F401
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        if not Path(p.chromium.executable_path).is_file():
            raise RuntimeError("缺少 Chromium")
        browser = p.chromium.launch(
            headless=True, args=["--disable-background-networking"]
        )
        try:
            page = browser.new_page(offline=True)
            page.set_content("<title>offline</title>")
            if page.title() != "offline":
                raise RuntimeError("离线浏览器检查失败")
        finally:
            browser.close()
    sys.path.insert(0, str(project))
    from app.bootstrap.app_factory import create_app  # noqa: F401
    from app.bootstrap.container import _resolve_frontend_runtime
    from app.modules.internal_bridge_http.service import alarm_device  # noqa: F401
    from app.modules.updater.service.runtime_dependency_sync_service import (
        RuntimeDependencySyncService,
    )
    from main_internal import main  # noqa: F401
    from pipeline_utils import load_download_module

    _resolve_frontend_runtime()
    load_download_module(project / "下载动环表格.py")
    service = RuntimeDependencySyncService(
        app_dir=project, runtime_state_root=str(root / "check-temp")
    )

    def missing(*args, **kwargs):
        raise RuntimeError("离线启动仍需安装依赖")

    service._install_package = missing
    result = service.ensure_startup_dependencies()
    if result["installed"] or result["checked"] != len(rows):
        raise RuntimeError("启动依赖核对未通过")
    print("离线检查通过，已核对依赖", result["checked"], "项，临时安装 0 项。")


def prepare_offline_wheels(root, rows):
    import hashlib

    cache = root / "offline-wheels"
    requirements = [f"{row['package']}=={row['version']}" for row in rows]
    receipt = cache / "manifest.json"
    try:
        saved = json.loads(receipt.read_text(encoding="utf8"))
        files = {}
        for wheel in cache.glob("*.whl"):
            with wheel.open("rb") as stream:
                files[wheel.name] = hashlib.file_digest(stream, "sha256").hexdigest()
        if files and saved == {"requirements": requirements, "files": files}:
            return
    except (OSError, ValueError):
        pass
    print("[离线补齐] 正在准备可随运行时复制的依赖安装包", flush=True)
    with tempfile.TemporaryDirectory(dir=root, prefix="wheels-") as work:
        staged = Path(work) / "offline-wheels"
        staged.mkdir()
        run(root, "-m", "pip", "--isolated", "--disable-pip-version-check", "download",
            "--only-binary=:all:", "--index-url", "https://pypi.org/simple",
            "--dest", str(staged), *requirements)
        files = {}
        for wheel in staged.glob("*.whl"):
            with wheel.open("rb") as stream:
                files[wheel.name] = hashlib.file_digest(stream, "sha256").hexdigest()
        if not files:
            raise RuntimeError("未取得离线依赖安装包。")
        (staged / "manifest.json").write_text(
            json.dumps({"requirements": requirements, "files": files}), encoding="utf8"
        )
        old = Path(work) / "previous"
        if cache.exists():
            cache.rename(old)
        try:
            staged.rename(cache)
        except OSError:
            if old.exists():
                old.rename(cache)
            raise


def verify(root):
    run(root, "-m", "pip", "--disable-pip-version-check", "check", offline=True)
    run(root, str(Path(__file__).resolve()), "--verify-offline", offline=True)


def prepare_runtime_python(
    *,
    source_root: Path,
    target_root: Path,
    clear_target: bool = False,
    dry_run: bool = False,
    emit_log: Callable[[str], None] | None = None,
):
    log = emit_log or (lambda text: print(text, flush=True))
    source = _normalize_runtime_root(source_root)
    target = target_root.expanduser().resolve()
    if (
        not _looks_like_runtime_root(source)
        or source.is_relative_to(target)
        or target.is_relative_to(source)
        or PROJECT_ROOT.is_relative_to(target)
        or target_root.is_symlink()
        or getattr(target_root, "is_junction", lambda: False)()
    ):
        raise RuntimeError("源或目标运行时目录无效，禁止覆盖或嵌套。")
    for name in (
        "启动程序.bat",
        "_base_launcher.bat",
        "portable_launcher.py",
        "main_internal.py",
        "main.py",
        "下载动环表格.py",
    ):
        if not (PROJECT_ROOT / name).is_file():
            raise FileNotFoundError(f"缺少内网端启动文件: {name}")
    rows = packages()
    result = {
        "source_root": str(source),
        "target_root": str(target),
        "dry_run": dry_run,
        "packages": len(rows),
        "reused": False,
    }
    if dry_run:
        return result
    if target.exists():
        if not target.is_dir() or (
            any(target.iterdir()) and not (target / "python.exe").is_file()
        ):
            raise RuntimeError("目标目录不是可识别的运行时。")
        if (target / "python.exe").is_file():
            log("[检查] 正在验证现有运行时和当前依赖清单")
            try:
                verify(target)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                log(f"[检查] 现有运行时未通过校验，将准备替换环境：{exc}")
            else:
                prepare_offline_wheels(target, rows)
                log("[复用] 现有运行时已通过离线检查，直接使用。")
                return {**result, "reused": True}
        if not clear_target:
            raise RuntimeError("目标运行时需要修复，请使用 --clear 允许校验后替换。")
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent, prefix="qjpt-build-") as temp:
        stage = Path(temp) / "python"
        stage.mkdir()
        log("[1/4] 准备独立 Python 标准库")
        copy_python(source, stage)
        run(stage, "-m", "ensurepip", "--upgrade")
        log("[2/4] 准备离线安装包并安装全部依赖")
        prepare_offline_wheels(stage, rows)
        requirements = [r["package"] + "==" + r["version"] for r in rows]
        run(
            stage,
            "-m",
            "pip",
            "--isolated",
            "--disable-pip-version-check",
            "install",
            "--only-binary=:all:",
            "--no-compile",
            "--no-warn-script-location",
            "--no-index",
            "--find-links",
            str(stage / "offline-wheels"),
            *requirements,
        )
        log("[3/4] 准备随包 Chromium 浏览器")
        prepare_browser(stage)
        log("[4/4] 校验依赖、启动模块和离线浏览器")
        verify(stage)
        (stage / RUNTIME_META_FILENAME).write_text(
            json.dumps(
                {
                    "prepared_at": datetime.now()
                    .astimezone()
                    .isoformat(timespec="seconds"),
                    "packages": rows,
                    "offline_verified": True,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf8",
        )
        backup = None
        if target.exists():
            parent = (
                PROJECT_ROOT.parent / ".runtime"
                if target == DEFAULT_TARGET_ROOT
                else target.parent
            )
            parent.mkdir(parents=True, exist_ok=True)
            backup = parent / ("qjpt-runtime-backup-" + uuid.uuid4().hex)
            log("旧环境备份位置: " + str(backup))
            target.rename(backup)
        try:
            stage.rename(target)
            verify(target)
        except BaseException:
            if target.exists() and not stage.exists():
                target.rename(stage)
            if backup:
                backup.rename(target)
            raise
    return result


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="为源码直跑项目准备可随项目目录分发的 runtime/python 运行时"
    )
    parser.add_argument(
        "--source-root",
        default="",
        help="Python 运行时源目录；默认自动从当前 Python/base_prefix 推断",
    )
    parser.add_argument(
        "--target-root",
        default=str(DEFAULT_TARGET_ROOT),
        help="输出目录，默认写入项目根目录下的 runtime/python",
    )
    parser.add_argument(
        "--clear",
        action="store_true",
        help="现有环境校验失败时，允许在新环境通过校验后备份并替换",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="仅打印计划，不实际复制文件",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    source_root = resolve_source_runtime_root(args.source_root or None)
    target_root = Path(str(args.target_root or "").strip() or str(DEFAULT_TARGET_ROOT))
    print(f"[运行时准备] 源运行时目录: {source_root}", flush=True)
    print(f"[运行时准备] 目标目录: {target_root}", flush=True)
    result = prepare_runtime_python(
        source_root=source_root,
        target_root=target_root,
        clear_target=bool(args.clear),
        dry_run=bool(args.dry_run),
    )
    print(
        "[运行时准备] 完成: "
        f"packages={result['packages']}, dry_run={result['dry_run']}",
        flush=True,
    )
    if bool(args.dry_run):
        print("[运行时准备] 当前为 dry-run，未实际写入文件。", flush=True)
    else:
        print("[OK] 离线环境准备并校验通过。请连同上方目标目录一起复制。", flush=True)
    return 0


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["--verify-offline"]:
            check_offline()
        else:
            raise SystemExit(main())
    except (
        OSError,
        RuntimeError,
        ValueError,
        KeyError,
        subprocess.SubprocessError,
    ) as exc:
        print(
            f"[失败] {exc}\n请检查网络、磁盘空间和运行时文件是否被占用。请勿分发未通过校验的目录。",
            file=sys.stderr,
        )
        raise SystemExit(1)
