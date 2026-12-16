import subprocess
from pathlib import Path

import pytest

from scripts.check_python import main, violations


@pytest.mark.parametrize("comment", ["# note", "# noqa", "# type: ignore", "# pyright: ignore", "# fmt: off"])
def test_rejects_comments(comment: str) -> None:
    assert list(violations(f"x = 1  {comment}"))


def test_shebang_and_literal_hashes() -> None:
    assert not list(violations('#!/usr/bin/env python3\nx = "# not a comment"'))
    assert list(violations("x = 1\n#! misplaced"))
    assert list(violations("#!/usr/bin/env python3  # noqa"))


@pytest.fixture
def repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in subprocess.check_output(["git", "rev-parse", "--local-env-vars"], text=True).splitlines():
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    subprocess.run(["git", "init", "-q"], check=True)


def test_scans_tracked_and_new_python_files(repository: None, capsys: pytest.CaptureFixture[str]) -> None:
    Path("tracked.py").write_text("x = 1\n# comment")
    subprocess.run(["git", "add", "tracked.py"], check=True)
    Path("new file.pyi").write_text("# comment")
    Path(".gitignore").write_text("ignored.py\n")
    Path("ignored.py").write_text("# comment")
    assert main() == 1
    errors = capsys.readouterr().err
    assert "tracked.py:2:" in errors
    assert "new file.pyi:1:" in errors
    Path("tracked.py").unlink()
    Path("new file.pyi").unlink()
    assert main() == 0


def test_reports_invalid_source_and_continues(repository: None, capsys: pytest.CaptureFixture[str]) -> None:
    Path("broken.py").write_text("values = (\n")
    Path("other.py").write_text("# note")
    assert main() == 1
    errors = capsys.readouterr().err
    assert "broken.py:" in errors
    assert "other.py:1:" in errors
