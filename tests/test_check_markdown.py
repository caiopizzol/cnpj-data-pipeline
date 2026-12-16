import runpy
import subprocess
from pathlib import Path

import pytest

from scripts.check_markdown import problems

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/check_markdown.py"


@pytest.fixture
def docs(repository: Path) -> Path:
    (repository / "markdown-limits.txt").write_text("1 A guide.md\n")
    (repository / "A guide.md").write_text("one line")
    subprocess.run(["git", "add", "A guide.md"], cwd=repository, check=True)
    return repository


@pytest.mark.usefixtures("docs")
def test_cli_is_silent_on_success(capsys: pytest.CaptureFixture[str]) -> None:
    runpy.run_path(str(SCRIPT), run_name="__main__")
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == ""


def test_cli_reports_missing_list_and_exits_with_error(docs: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (docs / "markdown-limits.txt").unlink()
    with pytest.raises(SystemExit) as error:
        runpy.run_path(str(SCRIPT), run_name="__main__")
    assert error.value.code == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert "markdown-limits.txt is missing" in output.err
    assert "Only add files or raise limits for text a person requested." in output.err


def test_generated_changelog_is_exempt(docs: Path) -> None:
    (docs / "release-please-config.json").write_text('{"packages": {".": {}}}')
    (docs / "CHANGELOG.md").write_text("generated\n")
    assert not list(problems())


@pytest.mark.parametrize("name", ["new.md", "NEW.MDX", "CHANGELOG.md", 'new "guide".md'])
def test_new_document_fails(docs: Path, name: str) -> None:
    (docs / name).write_text("new")
    errors = "\n".join(problems())
    assert name in errors


def test_quoted_path_is_checked_against_its_limit(docs: Path) -> None:
    name = 'guide "v2".mdx'
    (docs / "markdown-limits.txt").write_text(f"1 A guide.md\n1 {name}")
    (docs / name).write_text("one")
    assert not list(problems())
    (docs / name).write_text("one\ntwo")
    errors = "\n".join(problems())
    assert f"{name} has 2 lines" in errors


def test_disabled_changelog_is_not_exempt(docs: Path) -> None:
    (docs / "release-please-config.json").write_text('{"packages": {".": {"skip-changelog": true}}}')
    (docs / "CHANGELOG.md").write_text("unexpected")
    assert "CHANGELOG.md is not in" in "\n".join(problems())


def test_custom_changelog_only_exempts_its_configured_path(docs: Path) -> None:
    (docs / "release-please-config.json").write_text('{"packages": {"docs": {"changelog-path": "changes.md"}}}')
    (docs / "docs").mkdir()
    (docs / "docs/changes.md").write_text("generated")
    (docs / "CHANGELOG.md").write_text("handwritten")
    errors = "\n".join(problems())
    assert "CHANGELOG.md is not in" in errors
    assert "docs/changes.md" not in errors


def test_ignored_files_are_skipped_unless_tracked(docs: Path) -> None:
    (docs / ".gitignore").write_text("*.md\n")
    (docs / "ignored.md").write_text("ignored")
    assert not list(problems())
    (docs / "A guide.md").write_text("one\ntwo")
    errors = "\n".join(problems())
    assert "A guide.md has 2 lines" in errors


@pytest.mark.parametrize(
    ("limits", "problem"),
    [
        ("bad A guide.md", "must start with a line count"),
        ("1 A guide.md\n1 missing.md", "doesn't exist"),
        ("1 A guide.md\n1 A guide.md", "more than once"),
    ],
)
def test_invalid_limits_without_final_newline_fail(docs: Path, limits: str, problem: str) -> None:
    (docs / "markdown-limits.txt").write_text(limits)
    errors = "\n".join(problems())
    assert problem in errors


def test_document_over_limit_fails_even_without_final_newline(docs: Path) -> None:
    (docs / "A guide.md").write_text("one\ntwo")
    errors = "\n".join(problems())
    assert "A guide.md has 2 lines" in errors
