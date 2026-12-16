import ast
import os
import subprocess
import sys
import tokenize
from collections.abc import Iterator
from io import BytesIO, StringIO
from pathlib import Path


def written_text(node: ast.expr) -> str:
    match node:
        case ast.Constant(value=str() as text):
            return text
        case ast.Constant(value=bytes() as data):
            return data.decode("latin-1")
        case ast.JoinedStr(values=parts):
            return "".join(written_text(part) for part in parts)
        case ast.FormattedValue(value=value):
            return written_text(value)
        case ast.BinOp(left=left, op=ast.Add(), right=right):
            return written_text(left) + written_text(right)
        case ast.Call(func=ast.Attribute(value=separator, attr="join"), args=[ast.List() | ast.Tuple() as parts]):
            return written_text(separator).join(written_text(part) for part in parts.elts)
        case ast.Call(func=ast.Attribute(value=value, attr="strip" | "rstrip" | "lstrip")):
            return written_text(value)
        case _:
            return ""


def comparisons(node: ast.AST) -> Iterator[ast.expr]:
    if isinstance(node, ast.Assert):
        for test in ast.walk(node.test):
            if isinstance(test, ast.Compare) and any(
                isinstance(op, (ast.Eq, ast.NotEq, ast.In, ast.NotIn)) for op in test.ops
            ):
                yield test.left
                yield from test.comparators
    if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Attribute):
        if node.value.func.attr in {"assertEqual", "assertNotEqual", "assertIn", "assertNotIn", "assertMultiLineEqual"}:
            yield from node.value.args[:2]
            for keyword in node.value.keywords:
                if keyword.arg in {"first", "second", "member", "container"}:
                    yield keyword.value


def copied_output(tree: ast.AST) -> Iterator[tuple[int, str]]:
    values: dict[str, ast.expr] = {}
    for node in ast.iter_child_nodes(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    values[target.id] = node.value
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            values[node.target.id] = node.value
        for operand in comparisons(node):
            value = values.get(operand.id, operand) if isinstance(operand, ast.Name) else operand
            if sum(bool(line.strip()) for line in written_text(value).splitlines()) >= 4:
                yield operand.lineno, "Record expected output to a file instead of writing four or more lines by hand."
        yield from copied_output(node)


def violations(source: str) -> Iterator[tuple[int, str]]:
    for token in tokenize.generate_tokens(StringIO(source).readline):
        if token.type != tokenize.COMMENT:
            continue
        if token.start == (1, 0) and token.string.startswith("#!") and "#" not in token.string[2:]:
            continue
        yield token.start[0], "Remove this comment or suppression."

    yield from copied_output(ast.parse(source))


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
