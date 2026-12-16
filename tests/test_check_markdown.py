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


@pytest.mark.parametrize("name", ["new.md", "NEW.MDX", "CHANGELOG.md"])
def test_new_document_fails(docs: Path, name: str) -> None:
    (docs / name).write_text("new")
    result = check(docs)
    assert result.returncode == 1
    assert name in result.stderr


def test_document_over_limit_fails_even_without_final_newline(docs: Path) -> None:
    (docs / "A guide.md").write_text("one\ntwo")
    result = check(docs)
    assert result.returncode == 1
    assert "A guide.md has 2 lines" in result.stderr
