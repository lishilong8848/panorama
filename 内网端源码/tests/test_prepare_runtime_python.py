"""Only temporary trees and fake installers; no package or browser downloads."""

import json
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
    monkeypatch.setattr(prep, "prepare_browser", Mock())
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
