#!/bin/sh
list=markdown-limits.txt
[ -f "$list" ] || { echo "$list is missing. List each Markdown file as '<line limit> <path>'." >&2; exit 1; }

found=$(python3 - "$list" <<'PYTHON'
import json
import os
import subprocess
import sys
from pathlib import Path

listing = Path(sys.argv[1])
limits = {}
with listing.open(encoding="utf-8") as entries:
    for entry in entries:
        count, _, name = entry.rstrip("\n").partition(" ")
        if not count.isascii() or not count.isdecimal() or not name:
            print(f"{listing}: '{entry.rstrip()}' must start with a line count and a path.")
        elif name in limits:
            print(f"{name} is in {listing} more than once.")
        elif not Path(name).is_file():
            print(f"{name} is in {listing} but doesn't exist. Remove it from the list.")
        else:
            limits[name] = int(count)

generated = set()
config_path = Path("release-please-config.json")
if config_path.is_file():
    config = json.loads(config_path.read_text(encoding="utf-8"))
    for directory, package in config.get("packages", {}).items():
        name = package.get("changelog-path", config.get("changelog-path", "CHANGELOG.md"))
        generated.add(Path(directory) / name)

files = subprocess.check_output(
    ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", ":(icase)*.md", ":(icase)*.mdx"]
)
for name in os.fsdecode(files).split("\0"):
    path = Path(name)
    if path in generated or not path.is_file():
        continue
    if name not in limits:
        print(f"{name} is not in {listing}.")
        continue
    with path.open("rb") as document:
        lines = sum(1 for line in document)
    if lines > limits[name]:
        print(f"{name} has {lines} lines; the limit is {limits[name]}.")
PYTHON
) || exit 1

[ -z "$found" ] && exit 0
printf '%s\n' "$found" >&2
echo "Markdown is guarded. Put rules in types, lint rules or tests, and keep docs to what a reader needs. Add a file or raise a limit in $list only when a person asked for that text. Changelogs that release-please writes are exempt." >&2
exit 1
