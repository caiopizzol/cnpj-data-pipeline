"""Choose executable checks from committed, staged, unstaged and new paths."""

import json
import os
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree

REPORTS = {
    "check-fast": "fast.xml",
    "verify-recovery": "recovery.xml",
    "verify-parity": "parity.xml",
    "verify": "check.xml",
    "verify-image": "image.xml",
}
IMAGE_INPUTS = {"Dockerfile", ".dockerignore", "scripts/verify-image.sh", "tests/test_docker_recovery.py"}


def changed_paths(base: str) -> set[str] | None:
    ancestor = subprocess.run(["git", "merge-base", "--", base, "HEAD"], capture_output=True, text=True)
    if ancestor.returncode:
        return None
    diff = ["git", "diff", "--no-renames", "--name-only", "-z"]
    paths: set[str] = set()
    for command in (
        [*diff, ancestor.stdout.strip(), "HEAD", "--"],
        [*diff, "--cached", "HEAD", "--"],
        diff,
        ["git", "ls-files", "--others", "--exclude-standard", "-z"],
    ):
        paths.update(os.fsdecode(name) for name in subprocess.check_output(command).split(b"\0") if name)
    return paths


def recipes(paths: set[str] | None) -> list[str]:
    if paths is None:
        return ["verify"]
    selected = {"check-fast"}
    for path in paths:
        if path in IMAGE_INPUTS:
            selected.update(("verify", "verify-image"))
        elif path in {"downloader.py", "config.py"}:
            selected.add("verify-recovery")
        elif path in {"processor.py", "file_types.py", "parquet_writer.py"}:
            selected.update(("verify-recovery", "verify-parity"))
        elif path in {"scripts/check_python.py", "scripts/check_markdown.py", "markdown-limits.txt"}:
            continue
        elif path.endswith((".md", ".mdx")):
            continue
        elif Path(path).parent == Path("tests") and Path(path).match("test_*.py") and Path(path).is_file():
            continue
        else:
            selected.add("verify")
    if "verify" in selected:
        selected.intersection_update({"verify", "verify-image"})
    return [name for name in REPORTS if name in selected]


def ran_tests(report: Path) -> bool:
    try:
        tree = ElementTree.parse(report)
    except ElementTree.ParseError:
        return False
    return any(case.find("skipped") is None for case in tree.iter("testcase"))


def main(just: str, base: str) -> int:
    directory = Path(".verification")
    directory.mkdir(exist_ok=True)
    summary = directory / "changed.json"
    summary.unlink(missing_ok=True)
    paths = changed_paths(base)
    commands = recipes(paths)
    if paths is None and IMAGE_INPUTS.intersection(changed_paths("HEAD") or ()):
        commands.append("verify-image")
    reports = [REPORTS[name] for name in commands]
    for name in reports:
        (directory / name).unlink(missing_ok=True)
    sys.stderr.write(f"Against {base}, running {', '.join(commands)}\n")
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    status = subprocess.run([just, *commands], env=env).returncode
    written = [name for name in reports if (directory / name).is_file()]
    if not status and (reports != written or not all(ran_tests(directory / name) for name in written)):
        sys.stderr.write("Missing or invalid verification report, or no tests ran\n")
        status = 1
    summary.write_text(
        json.dumps(
            {
                "base": base,
                "changed": sorted(paths) if paths is not None else None,
                "recipes": commands,
                "reports": written,
                "exit_code": status,
            },
            indent=2,
        )
    )
    return status


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
