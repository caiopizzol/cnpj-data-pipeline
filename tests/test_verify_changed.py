import json
import runpy
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.verify_changed import changed_paths, main, recipes

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "verify_changed.py"
JUNIT = "<testsuites><testsuite><testcase/></testsuite></testsuites>"


def commit(path: str) -> None:
    Path(path).write_text("content")
    subprocess.run(["git", "add", path], check=True)
    git = ["git", "-c", "user.name=Fixture", "-c", "user.email=test@example.org"]
    subprocess.run([*git, "-c", "core.hooksPath=/dev/null", "commit", "--no-gpg-sign", "-m", "test: add"], check=True)


def test_collects_every_change_even_when_working_tree_reverts_index(repository: Path) -> None:
    assert changed_paths("missing") is None
    commit("initial.sql")
    commit("config.py")
    Path("initial.sql").write_text("staged")
    subprocess.run(["git", "add", "initial.sql"], check=True)
    Path("initial.sql").write_text("content")
    Path("config.py").rename("new\nname.py")
    assert changed_paths("HEAD~1") == {"config.py", "initial.sql", "new\nname.py"}
    assert changed_paths("HEAD") == {"config.py", "initial.sql", "new\nname.py"}


def test_committed_changes_and_path_named_head(repository: Path) -> None:
    commit("README.md")
    commit("Dockerfile")
    Path("HEAD").touch()
    assert changed_paths("HEAD~1") == {"Dockerfile", "HEAD"}
    assert changed_paths("HEAD") == {"HEAD"}


@pytest.mark.parametrize(
    "paths,expected",
    [
        (None, ["verify"]),
        (set[str](), ["check-fast"]),
        ({"README.md", "tests/test_verify_changed.py", "scripts/check_python.py"}, ["check-fast"]),
        ({"config.py", "downloader.py"}, ["verify"]),
        ({"processor.py"}, ["verify"]),
        ({"initial.sql", "processor.py"}, ["verify"]),
        ({"tests/integration/test_report.py"}, ["verify"]),
        ({"tests/test_removed.py"}, ["verify"]),
        ({"tests/test_data_quality_report.py"}, ["verify"]),
        ({"Dockerfile", "main.py"}, ["verify", "verify-image"]),
        ({"scripts/verify-image.sh"}, ["verify", "verify-image"]),
    ],
)
def test_routes(paths: set[str] | None, expected: list[str]) -> None:
    assert recipes(paths) == expected


@pytest.mark.parametrize("status", [0, 7])
def test_changed_cli_reports_only_fresh_results(repository: Path, status: int, monkeypatch: pytest.MonkeyPatch) -> None:
    commit("initial.sql")
    fake = repository / "just"
    fake.write_text(
        '#!/bin/sh\ntest "$1" = verify || exit 9\n'
        'test -z "$PYTEST_ADDOPTS" || exit 8\n'
        f'echo "{JUNIT}" > .verification/check.xml\nexit {status}\n'
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PYTEST_ADDOPTS", "--collect-only")
    monkeypatch.setattr(sys, "argv", [str(SCRIPT), str(fake), "missing"])
    with pytest.raises(SystemExit) as result:
        runpy.run_path(str(SCRIPT), run_name="__main__")
    assert result.value.code == status
    assert json.loads(Path(".verification/changed.json").read_text()) == {
        "base": "missing",
        "changed": None,
        "recipes": ["verify"],
        "reports": ["check.xml"],
        "exit_code": status,
    }


def test_stale_report_cannot_make_an_empty_run_pass(repository: Path) -> None:
    commit("initial.sql")
    Path(".verification").mkdir()
    stale = Path(".verification/check.xml")
    stale.touch()
    assert main("true", "missing") == 1
    assert not stale.exists()


@pytest.mark.parametrize(
    "content", ["", '<testsuite tests="0"/>', "<testsuite><testcase><skipped/></testcase></testsuite>"]
)
def test_empty_or_skipped_run_cannot_pass(repository: Path, content: str) -> None:
    commit("README.md")
    fake = repository / "just"
    fake.write_text(f"#!/bin/sh\necho '{content}' > .verification/check.xml\n")
    fake.chmod(0o755)
    assert main(str(fake), "missing") == 1
    assert json.loads(Path(".verification/changed.json").read_text())["exit_code"] == 1


@pytest.mark.parametrize("base", ["HEAD", "missing"])
def test_local_image_change_requires_both_reports(repository: Path, base: str) -> None:
    commit("Dockerfile")
    Path("Dockerfile").write_text("changed")
    fake = repository / ".git" / "just"
    fake.write_text(
        f'#!/bin/sh\ntest "$*" = "verify verify-image" || exit 9\necho "{JUNIT}" > .verification/check.xml\n'
    )
    fake.chmod(0o755)
    assert main(str(fake), base) == 1
    assert json.loads(Path(".verification/changed.json").read_text()) == {
        "base": base,
        "changed": ["Dockerfile"] if base == "HEAD" else None,
        "recipes": ["verify", "verify-image"],
        "reports": ["check.xml"],
        "exit_code": 1,
    }


def test_every_pipeline_module_runs_the_full_suite() -> None:
    root = Path(__file__).resolve().parents[1]
    modules = {path.name for path in root.glob("*.py")}
    assert {"processor.py", "file_types.py", "downloader.py", "config.py", "parquet_writer.py"} <= modules
    for module in modules:
        assert recipes({module}) == ["verify"], module
        assert recipes({module, "README.md"}) == ["verify"], module
