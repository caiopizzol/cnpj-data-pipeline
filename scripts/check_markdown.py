import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import msgspec


class Package(msgspec.Struct, rename="kebab"):
    changelog_path: str | None = None
    skip_changelog: bool = False


class ReleaseConfig(msgspec.Struct, rename="kebab"):
    changelog_path: str = "CHANGELOG.md"
    packages: dict[str, Package] = msgspec.field(default_factory=dict[str, Package])


def changelogs() -> set[Path]:
    path = Path("release-please-config.json")
    if not path.is_file():
        return set()
    config = msgspec.json.decode(path.read_bytes(), type=ReleaseConfig)
    return {
        Path(directory) / (package.changelog_path or config.changelog_path)
        for directory, package in config.packages.items()
        if not package.skip_changelog
    }


def problems() -> Iterator[str]:
    listing = Path("markdown-limits.txt")
    if not listing.is_file():
        yield f"{listing} is missing. List each Markdown file as '<line limit> <path>'."
        return
    limits: dict[str, int] = {}
    for entry in listing.read_text(encoding="utf-8").splitlines():
        count, _, name = entry.partition(" ")
        if not count.isascii() or not count.isdecimal() or not name:
            yield f"{listing}: '{entry}' must start with a line count and a path."
        elif name in limits:
            yield f"{name} is in {listing} more than once."
        elif not Path(name).is_file():
            yield f"{name} is in {listing} but doesn't exist. Remove it from the list."
        else:
            limits[name] = int(count)

    generated = changelogs()
    files = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", ":(icase)*.md", ":(icase)*.mdx"]
    )
    for name in os.fsdecode(files).split("\0"):
        path = Path(name)
        if path in generated or not path.is_file():
            continue
        if name not in limits:
            yield f"{name} is not in {listing}."
            continue
        with path.open("rb") as document:
            lines = sum(1 for _ in document)
        if lines > limits[name]:
            yield f"{name} has {lines} lines. The limit is {limits[name]}."


if __name__ == "__main__":
    errors = list(problems())
    if errors:
        sys.stderr.write("\n".join(errors) + "\n")
        sys.stderr.write("Only add files or raise limits for text a person requested.\n")
        sys.exit(1)
