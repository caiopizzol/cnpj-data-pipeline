import os
import subprocess
import sys
import tokenize
from collections.abc import Iterator
from io import BytesIO, StringIO
from pathlib import Path


def violations(source: str) -> Iterator[tuple[int, str]]:
    for token in tokenize.generate_tokens(StringIO(source).readline):
        if token.type != tokenize.COMMENT:
            continue
        if token.start == (1, 0) and token.string.startswith("#!") and "#" not in token.string[2:]:
            continue
        yield token.start[0], "Remove this comment or suppression."


def main(*, staged: bool = False) -> int:
    command = (
        ["diff", "--cached", "--name-only", "--diff-filter=ACMRT"]
        if staged
        else ["ls-files", "--cached", "--others", "--exclude-standard"]
    )
    files = subprocess.check_output(["git", *command, "-z", "--", "*.py", "*.pyi"])
    failed = False
    for name in os.fsdecode(files).split("\0")[:-1]:
        path = Path(name)
        try:
            if staged:
                blob = subprocess.check_output(["git", "show", f":{name}"])
                encoding, _ = tokenize.detect_encoding(BytesIO(blob).readline)
                source = blob.decode(encoding)
            elif path.is_file():
                with tokenize.open(path) as file:
                    source = file.read()
            else:
                continue
            for line, message in violations(source):
                sys.stderr.write(f"{path}:{line}: {message}\n")
                failed = True
        except (
            LookupError,
            OSError,
            subprocess.CalledProcessError,
            SyntaxError,
            UnicodeError,
            tokenize.TokenError,
        ) as error:
            sys.stderr.write(f"{path}: {error}\n")
            failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main(staged="--staged" in sys.argv))
