from pathlib import Path
from subprocess import CompletedProcess

import pytest

from scripts import run_pytest


@pytest.mark.parametrize("fails", [False, True])
def test_runner_cleans_only_current_run_and_keeps_log(tmp_path, monkeypatch, fails):
    monkeypatch.setattr(
        run_pytest, "__file__", str(tmp_path / "scripts" / "run_pytest.py")
    )
    monkeypatch.setattr(run_pytest.sys, "argv", ["run_pytest.py"])
    old_run = tmp_path / ".pytest-runs" / "previous"
    old_run.mkdir(parents=True)
    (old_run / "keep.txt").write_text("keep", encoding="utf-8")
    created = []

    def fake_run(command, *, cwd, stdout, stderr, check):
        run_dir = Path(command[command.index("--basetemp") + 1])
        run_dir.mkdir()
        (run_dir / "temporary.txt").write_text("temporary", encoding="utf-8")
        created.append(run_dir)
        stdout.write(b"pytest output\n")
        if fails:
            raise OSError("simulated subprocess failure")
        return CompletedProcess(command, 3)

    monkeypatch.setattr(run_pytest.subprocess, "run", fake_run)
    if fails:
        with pytest.raises(OSError, match="simulated subprocess failure"):
            run_pytest.main()
    else:
        assert run_pytest.main() == 3

    assert not created[0].exists()
    assert (old_run / "keep.txt").read_text(encoding="utf-8") == "keep"
    assert (
        tmp_path / ".pytest-output" / "pytest.log"
    ).read_bytes() == b"pytest output\n"


def test_runner_refuses_to_remove_a_replaced_directory_link(tmp_path, monkeypatch):
    monkeypatch.setattr(
        run_pytest, "__file__", str(tmp_path / "scripts" / "run_pytest.py")
    )
    monkeypatch.setattr(run_pytest.sys, "argv", ["run_pytest.py"])
    outside = tmp_path / "unrelated"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep", encoding="utf-8")

    def fake_run(command, *, cwd, stdout, stderr, check):
        run_dir = Path(command[command.index("--basetemp") + 1])
        try:
            run_dir.symlink_to(outside, target_is_directory=True)
        except OSError:
            pytest.skip("directory symlinks are unavailable")
        return CompletedProcess(command, 0)

    monkeypatch.setattr(run_pytest.subprocess, "run", fake_run)

    with pytest.raises(ValueError, match="directory link"):
        run_pytest.main()

    assert (outside / "keep.txt").read_text(encoding="utf-8") == "keep"


def test_runner_refuses_a_detected_link_without_deleting_it(tmp_path, monkeypatch):
    monkeypatch.setattr(
        run_pytest, "__file__", str(tmp_path / "scripts" / "run_pytest.py")
    )
    monkeypatch.setattr(run_pytest.sys, "argv", ["run_pytest.py"])
    created = []
    real_is_symlink = Path.is_symlink

    def fake_run(command, *, cwd, stdout, stderr, check):
        run_dir = Path(command[command.index("--basetemp") + 1])
        run_dir.mkdir()
        (run_dir / "keep.txt").write_text("keep", encoding="utf-8")
        created.append(run_dir)
        return CompletedProcess(command, 0)

    def simulated_link(path):
        return bool(created and path == created[0]) or real_is_symlink(path)

    monkeypatch.setattr(run_pytest.subprocess, "run", fake_run)
    monkeypatch.setattr(Path, "is_symlink", simulated_link)

    with pytest.raises(ValueError, match="directory link"):
        run_pytest.main()

    assert (created[0] / "keep.txt").read_text(encoding="utf-8") == "keep"


@pytest.mark.parametrize("options", [["--basetemp", "other"], ["--basetemp=other"]])
def test_runner_rejects_overriding_its_temporary_directory(
    tmp_path, monkeypatch, options
):
    monkeypatch.setattr(
        run_pytest, "__file__", str(tmp_path / "scripts" / "run_pytest.py")
    )
    monkeypatch.setattr(run_pytest.sys, "argv", ["run_pytest.py", *options])
    monkeypatch.setattr(
        run_pytest.subprocess, "run", lambda *a, **kw: pytest.fail("pytest started")
    )

    with pytest.raises(ValueError, match="basetemp"):
        run_pytest.main()
