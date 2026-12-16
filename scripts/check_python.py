import os
import subprocess
import sys
import tokenize
from collections.abc import Iterator
from io import StringIO
from pathlib import Path


def violations(source: str) -> Iterator[tuple[int, str]]:
    for token in tokenize.generate_tokens(StringIO(source).readline):
        if token.type != tokenize.COMMENT:
            continue
        if token.start == (1, 0) and token.string.startswith("#!") and "#" not in token.string[2:]:
            continue
        yield token.start[0], "Remove this comment or suppression."


def main() -> int:
    files = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.py", "*.pyi"]
    )
    failed = False
    for name in os.fsdecode(files).split("\0"):
        path = Path(name)
        if not path.is_file():
            continue
        try:
            with tokenize.open(path) as file:
                for line, message in violations(file.read()):
                    sys.stderr.write(f"{path}:{line}: {message}\n")
                    failed = True
        except (SyntaxError, UnicodeError, tokenize.TokenError) as error:
            sys.stderr.write(f"{path}: {error}\n")
            failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
