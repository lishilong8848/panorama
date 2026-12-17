"""Only temporary trees and fake installers; no package or browser downloads."""

import json
import os
import subprocess
from unittest.mock import Mock

import pytest

from scripts import prepare_runtime_python as prep


@pytest.fixture
def roots(tmp_path):
    src = tmp_path / "host"
    (src / "Lib" / "site-packages").mkdir(parents=True)
    (src / "Lib" / "site-packages" / "unrelated.py").touch()
    (src / "Lib" / "stdlib.py").touch()
    (src / "DLLs").mkdir()
    (src / "my_data").mkdir()
    (src / "python.exe").write_bytes(b"new")
    target = tmp_path / "runtime" / "python"
    target.mkdir(parents=True)
    (target / "python.exe").write_bytes(b"old")
    return src, target


def test_plan_no_write(roots):
    source, target = roots
    prep.prepare_runtime_python(
        source_root=source, target_root=target, clear_target=True, dry_run=True
    )
    assert (target / "python.exe").read_bytes() == b"old"
    assert not list(target.parent.glob("qjpt-*"))


@pytest.mark.parametrize("failure", ["install", "stage", "after-move", None])
def test_verified_replacement(roots, failure, monkeypatch):
    source, target = roots
    runner = Mock()
    monkeypatch.setattr(prep, "run", runner)
    monkeypatch.setattr(prep, "prepare_offline_wheels", Mock())

    def check(path):
        if (path / "python.exe").read_bytes() == b"old":
            raise RuntimeError("old runtime needs repair")
        assert (path / "Lib" / "stdlib.py").exists()
        assert not (path / "Lib" / "site-packages" / "unrelated.py").exists()
        assert not (path / "my_data").exists()
        if failure == ("after-move" if path == target else "stage"):
            raise RuntimeError("check failed")

    monkeypatch.setattr(prep, "verify", check)
    if failure == "install":
        runner.side_effect = RuntimeError("installation failed")

    def prepare():
        prep.prepare_runtime_python(
            source_root=source, target_root=target, clear_target=True
        )

    if failure:
        with pytest.raises(RuntimeError):
            prepare()
        assert (target / "python.exe").read_bytes() == b"old"
        assert not (target / prep.RUNTIME_META_FILENAME).exists()
    else:
        prepare()
        assert (target / "python.exe").read_bytes() == b"new"
        assert json.loads(
            (target / prep.RUNTIME_META_FILENAME).read_text(encoding="utf8")
        )["offline_verified"]
        assert (
            next(target.parent.glob("qjpt-runtime-backup-*/python.exe")).read_bytes()
            == b"old"
        )
        args = runner.call_args.args
        assert all(
            row["package"] + "==" + row["version"] in args for row in prep.packages()
        )
    assert not list(target.parent.glob("qjpt-build-*"))


def test_no_overlap_or_unrecognized_target(roots):
    src, target = roots
    (target / "python.exe").rename(target / "protected.txt")
    for dest in (src, src / "nested", src.parent, target):
        with pytest.raises(RuntimeError):
            prep.prepare_runtime_python(
                source_root=src, target_root=dest, clear_target=True
            )
    assert (target / "protected.txt").read_bytes() == b"old"


def test_healthy_runtime_is_verified_and_reused(roots, monkeypatch):
    source, target = roots
    verify = Mock()
    install = Mock(side_effect=AssertionError("no rebuild or package downloads"))
    monkeypatch.setattr(prep, "verify", verify)
    cache = Mock()
    monkeypatch.setattr(prep, "prepare_offline_wheels", cache)
    monkeypatch.setattr(prep, "copy_python", install)
    monkeypatch.setattr(prep, "run", install)

    for allow_replacement in (True, False):
        result = prep.prepare_runtime_python(
            source_root=source,
            target_root=target,
            clear_target=allow_replacement,
        )
        assert result["reused"]
    assert verify.call_count == cache.call_count == 2
    install.assert_not_called()
    assert (target / "python.exe").read_bytes() == b"old"
    assert list(target.parent.iterdir()) == [target]


def test_prepared_runtime_reinstalls_only_from_bundled_wheels(tmp_path):
    from app.modules.updater.service.runtime_dependency_sync_service import (
        RuntimeDependencySyncService,
    )

    root = tmp_path / "python"
    wheels = root / "offline-wheels"
    wheels.mkdir(parents=True)
    (root / ".qjpt_runtime.json").touch()
    service = RuntimeDependencySyncService(python_executable=str(root / "python.exe"))
    service._run_pip = Mock(return_value=(True, ""))

    with pytest.raises(RuntimeError, match="离线安装包未带齐"):
        service._install_package("cryptography", "45.0.3")
    service._run_pip.assert_not_called()

    (wheels / "manifest.json").touch()
    service._install_package("cryptography", "45.0.3")
    args = service._run_pip.call_args.args[0]
    assert "--no-index" in args and "--force-reinstall" in args
    assert args[args.index("--find-links") + 1] == str(wheels)
    assert args[-1] == "cryptography==45.0.3"


@pytest.mark.parametrize("repair_succeeds", [True, False])
def test_existing_runtime_only_rebuilds_if_dependency_repair_fails(
    roots, monkeypatch, repair_succeeds
):
    source, target = roots
    repair_calls = []
    verified_paths = []

    def probe(path):
        verified_paths.append(path)
        if (path / "python.exe").read_bytes() == b"old" and not repair_calls:
            raise subprocess.CalledProcessError(prep.DEPENDENCIES_NEED_REPAIR, "verify")

    def run(root, *args, offline=False):
        if "--repair-dependencies" in args:
            assert root == target
            assert offline
            repair_calls.append(args)
            if not repair_succeeds:
                raise subprocess.CalledProcessError(1, "repair")

    monkeypatch.setattr(prep, "verify", probe)
    monkeypatch.setattr(prep, "run", run)
    monkeypatch.setattr(prep, "prepare_offline_wheels", Mock())

    result = prep.prepare_runtime_python(
        source_root=source, target_root=target, clear_target=True
    )
    assert len(repair_calls) == 1
    assert verified_paths[0] == target
    assert result["reused"] == repair_succeeds
    if repair_succeeds:
        assert verified_paths == [target, target]
        assert list(target.parent.iterdir()) == [target]
        assert (target / "python.exe").read_bytes() == b"old"
    else:
        assert (target / "python.exe").read_bytes() == b"new"
        assert next(target.parent.glob("qjpt-runtime-backup-*/python.exe")).read_bytes() == b"old"


def test_compact_delivery_only_moves_known_legacy_dirs_and_removes_source_caches(tmp_path):
    project = tmp_path / "内网端源码"
    runtime = project / "runtime"
    target = runtime / "python"
    lib = target / "Lib"
    caches = lib / "__pycache__"
    caches.mkdir(parents=True)
    (lib / "standard.py").touch()
    removable = caches / "standard.cpython-313.pyc"
    removable.touch()
    sourceless = caches / "keep.cpython-313.pyc"
    sourceless.touch()
    chromium = target / "ms-playwright" / "chromium-1161"
    chromium.mkdir(parents=True)
    (chromium / "INSTALLATION_COMPLETE").touch()
    (chromium / "chrome.exe").touch()
    custom = chromium.with_name("chromium-custom")
    custom.mkdir()
    (custom / "preserve").touch()
    (target / "offline-wheels").mkdir()
    wheel = target / "offline-wheels" / "cryptography-45.0.3.whl"
    wheel.touch()
    setup = runtime / "qjpt-build-12ab34cd"
    (setup / "python").mkdir(parents=True)
    backup = runtime / ("qjpt-runtime-backup-" + "a" * 32)
    backup.mkdir()
    (backup / "python.exe").touch()
    unrelated = runtime / "qjpt-build-z9y8x7w6"
    unrelated.mkdir()
    (unrelated / "keep.txt").touch()
    archive = tmp_path / ".runtime" / "qjpt-portable-archive"

    prep.compact_delivery(target, archive, Mock())

    assert not chromium.exists() and (custom / "preserve").is_file()
    assert any((item / "chrome.exe").is_file() for item in archive.glob("playwright-chromium-1161-*"))
    assert not setup.exists() and (archive / setup.name / "python").is_dir()
    assert not backup.exists() and (archive / backup.name / "python.exe").is_file()
    assert (unrelated / "keep.txt").exists()
    assert not removable.exists() and sourceless.exists()
    assert (lib / "standard.py").exists() and wheel.exists()


def test_compact_delivery_rejects_archive_within_project(tmp_path):
    project = tmp_path / "内网端源码"
    target = project / "runtime" / "python"
    target.mkdir(parents=True)
    with pytest.raises(RuntimeError, match="归档目录"):
        prep.compact_delivery(target, project / "backup", Mock())

@pytest.mark.skipif(os.name != "nt", reason="Windows browser discovery")
def test_browser_fallback_uses_installed_edge_without_download(tmp_path, monkeypatch):
    from pipeline_utils import chromium_launch_options

    browser_root = tmp_path / "empty-browser-cache"
    chromium = browser_root / "chromium-1161" / "chrome-win" / "chrome.exe"
    edge = tmp_path / "programs" / "Microsoft" / "Edge" / "Application" / "msedge.exe"
    edge.parent.mkdir(parents=True)
    edge.touch()
    monkeypatch.setenv("ProgramFiles(x86)", str(tmp_path / "programs"))
    options = {"headless": True}
    assert chromium_launch_options(options, str(chromium)) == {
        **options, "executable_path": str(edge)
    }
    explicit = {"headless": True, "channel": "chrome"}
    assert chromium_launch_options(explicit, str(chromium)) == explicit
    chromium.parent.mkdir(parents=True)
    chromium.touch()
    assert chromium_launch_options(options, str(chromium)) == {**options, "channel": "chromium"}
    shell = browser_root / "chromium_headless_shell-1161" / "chrome-win" / "headless_shell.exe"
    shell.parent.mkdir(parents=True)
    shell.touch()
    assert chromium_launch_options(options, str(chromium)) is options
