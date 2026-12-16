import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/check-markdown.sh"


@pytest.fixture
def docs(repository: Path) -> Path:
    (repository / "markdown-limits.txt").write_text("1 A guide.md\n")
    (repository / "A guide.md").write_text("one line")
    subprocess.run(["git", "add", "A guide.md"], cwd=repository, check=True)
    return repository


def check(docs: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["sh", SCRIPT], cwd=docs, capture_output=True, text=True)


def test_generated_changelog_is_exempt(docs: Path) -> None:
    (docs / "release-please-config.json").write_text('{"packages": {".": {}}}')
    (docs / "CHANGELOG.md").write_text("generated\n")
    assert check(docs).returncode == 0


@pytest.mark.parametrize("name", ["new.md", "NEW.MDX", "CHANGELOG.md", 'new "guide".md'])
def test_new_document_fails(docs: Path, name: str) -> None:
    (docs / name).write_text("new")
    result = check(docs)
    assert result.returncode == 1
    assert name in result.stderr


def test_quoted_path_is_checked_against_its_limit(docs: Path) -> None:
    name = 'guide "v2".mdx'
    (docs / "markdown-limits.txt").write_text(f"1 A guide.md\n1 {name}")
    (docs / name).write_text("one")
    assert check(docs).returncode == 0
    (docs / name).write_text("one\ntwo")
    result = check(docs)
    assert result.returncode == 1
    assert f"{name} has 2 lines" in result.stderr


def test_custom_changelog_only_exempts_its_configured_path(docs: Path) -> None:
    (docs / "release-please-config.json").write_text('{"packages": {"docs": {"changelog-path": "changes.md"}}}')
    (docs / "docs").mkdir()
    (docs / "docs/changes.md").write_text("generated")
    (docs / "CHANGELOG.md").write_text("handwritten")
    result = check(docs)
    assert result.returncode == 1
    assert "CHANGELOG.md is not in" in result.stderr
    assert "docs/changes.md" not in result.stderr


def test_ignored_files_are_skipped_unless_tracked(docs: Path) -> None:
    (docs / ".gitignore").write_text("*.md\n")
    (docs / "ignored.md").write_text("ignored")
    assert check(docs).returncode == 0
    (docs / "A guide.md").write_text("one\ntwo")
    result = check(docs)
    assert result.returncode == 1
    assert "A guide.md has 2 lines" in result.stderr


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
    result = check(docs)
    assert result.returncode == 1
    assert problem in result.stderr


def test_document_over_limit_fails_even_without_final_newline(docs: Path) -> None:
    (docs / "A guide.md").write_text("one\ntwo")
    result = check(docs)
    assert result.returncode == 1
    assert "A guide.md has 2 lines" in result.stderr
