import ast
import os
import subprocess
import sys
import tokenize
from collections.abc import Generator, Iterator
from io import BytesIO, StringIO
from pathlib import Path


def written_text(node: ast.expr, values: dict[str, str]) -> str:
    match node:
        case ast.Name(id=name):
            return values.get(name, "")
        case ast.Constant(value=str() as text):
            return text
        case ast.Constant(value=bytes() as data):
            return data.decode("latin-1")
        case ast.FormattedValue(value=ast.Constant(value=int() | float() | complex() | None as literal)):
            return str(literal)
        case ast.JoinedStr(values=parts):
            return "".join(written_text(part, values) for part in parts)
        case ast.FormattedValue(value=value):
            return written_text(value, values)
        case ast.BinOp(left=left, op=ast.Add(), right=right):
            return written_text(left, values) + written_text(right, values)
        case ast.Call(func=ast.Attribute(value=separator, attr="join"), args=[ast.List() | ast.Tuple() as parts]):
            return written_text(separator, values).join(written_text(part, values) for part in parts.elts)
        case ast.Call(func=ast.Attribute(value=value, attr="strip" | "rstrip" | "lstrip")):
            return written_text(value, values)
        case _:
            return ""


def assigned_text(target: ast.expr, value: ast.expr, values: dict[str, str]) -> Iterator[tuple[str, str]]:
    if isinstance(target, ast.Name):
        yield target.id, written_text(value, values)
        return
    if isinstance(target, (ast.Tuple, ast.List)) and isinstance(value, (ast.Tuple, ast.List)):
        targets, items = target.elts, value.elts
        star = next((i for i, part in enumerate(targets) if isinstance(part, ast.Starred)), None)
        extra = len(items) - len(targets)
        fits = extra == 0 if star is None else extra >= -1
        if fits and not any(isinstance(item, ast.Starred) for item in items):
            for index, part in enumerate(targets):
                if index == star:
                    for name in shadowed_names(part):
                        yield name, ""
                else:
                    offset = extra if star is not None and index > star else 0
                    yield from assigned_text(part, items[index + offset], values)
            return
    for name in shadowed_names(target):
        yield name, ""


def expressions(node: ast.AST, values: dict[str, str]) -> Iterator[tuple[ast.expr, dict[str, str]]]:
    if isinstance(node, (ast.GeneratorExp, ast.ListComp, ast.SetComp, ast.DictComp)):
        local = values.copy()
        for generator in node.generators:
            yield from expressions(generator.iter, local)
            for name in shadowed_names(generator.target):
                local.pop(name, None)
            for condition in generator.ifs:
                yield from expressions(condition, local)
        parts = (node.key, node.value) if isinstance(node, ast.DictComp) else (node.elt,)
        for part in parts:
            yield from expressions(part, local)
        return
    if isinstance(node, ast.expr):
        yield node, values
    for child in ast.iter_child_nodes(node):
        if not isinstance(child, ast.stmt):
            yield from expressions(child, values)


def comparisons(node: ast.AST, values: dict[str, str]) -> Iterator[tuple[ast.expr, dict[str, str]]]:
    if isinstance(node, ast.Assert):
        for test, local in expressions(node.test, values):
            if isinstance(test, ast.Compare) and any(
                isinstance(op, (ast.Eq, ast.NotEq, ast.In, ast.NotIn)) for op in test.ops
            ):
                yield test.left, local
                for operand in test.comparators:
                    yield operand, local
    if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Attribute):
        if node.value.func.attr in {"assertEqual", "assertNotEqual", "assertIn", "assertNotIn", "assertMultiLineEqual"}:
            for operand in node.value.args[:2]:
                yield operand, values
            for keyword in node.value.keywords:
                if keyword.arg in {"first", "second", "member", "container"}:
                    yield keyword.value, values


def context_assignments(node: ast.AST) -> Iterator[ast.NamedExpr]:
    if isinstance(node, ast.Lambda):
        yield from context_assignments(node.args)
        return
    for child in ast.iter_child_nodes(node):
        yield from context_assignments(child)
    if isinstance(node, ast.NamedExpr):
        yield node


def shadowed_names(node: ast.AST) -> Iterator[str]:
    match node:
        case ast.arg(arg=name) | ast.Name(id=name, ctx=ast.Store()):
            yield name
        case ast.ExceptHandler() | ast.MatchAs() | ast.MatchStar():
            if node.name:
                yield node.name
        case ast.MatchMapping(rest=str() as name):
            yield name
        case _:
            pass
    for child in ast.iter_child_nodes(node):
        if not isinstance(child, (ast.stmt, ast.excepthandler, ast.match_case)):
            yield from shadowed_names(child)


def blocks(tree: ast.stmt) -> Iterator[tuple[ast.AST, list[ast.stmt]]]:
    match tree:
        case ast.FunctionDef() | ast.AsyncFunctionDef() | ast.ClassDef() | ast.With() | ast.AsyncWith():
            yield tree, tree.body
        case ast.If() | ast.While() | ast.For() | ast.AsyncFor():
            yield tree, tree.body
            yield tree, tree.orelse
        case ast.Match():
            for branch in tree.cases:
                yield branch, branch.body
        case _:
            return


def check_try(
    node: ast.Try | ast.TryStar, values: dict[str, str], aliases: dict[str, str]
) -> Iterator[tuple[int, str]]:
    paths: list[tuple[ast.AST, list[ast.stmt]]] = [(node, node.body + node.orelse)]
    paths.extend((handler, handler.body) for handler in node.handlers)
    common: dict[str, str] | None = None
    cleanup: dict[frozenset[tuple[str, str]], dict[str, str]] = {}
    for scope, body in paths:
        bindings = yield from check_block(scope, body, values, aliases)
        if node.finalbody:
            key = frozenset(bindings.items())
            if key not in cleanup:
                cleanup[key] = yield from check_block(node, node.finalbody, values, bindings)
            bindings = cleanup[key]
        if any(isinstance(stmt, (ast.Raise, ast.Return, ast.Break, ast.Continue)) for stmt in body):
            continue
        common = bindings if common is None else dict(common.items() & bindings.items())
    if common is not None:
        aliases.clear()
        aliases.update(common)


def check_block(
    scope: ast.AST, body: list[ast.stmt], inherited: dict[str, str], inherited_aliases: dict[str, str]
) -> Generator[tuple[int, str], None, dict[str, str]]:
    if isinstance(scope, (ast.With, ast.AsyncWith)):
        values, aliases = inherited, inherited_aliases
        for item in scope.items:
            for assignment in context_assignments(item.context_expr):
                for name, text in assigned_text(assignment.target, assignment.value, values):
                    values[name] = text
                    aliases.pop(name, None)
            if item.optional_vars is not None:
                for name in shadowed_names(item.optional_vars):
                    values.pop(name, None)
                    aliases.pop(name, None)
    else:
        values, aliases = inherited.copy(), inherited_aliases.copy()
        for name in shadowed_names(scope):
            values.pop(name, None)
            aliases.pop(name, None)
    for node in body:
        yield from unchecked_calls(node, aliases)
        if isinstance(node, ast.Assign):
            assigned = dict(pair for target in node.targets for pair in assigned_text(target, node.value, values))
            values.update(assigned)
            for name in assigned:
                aliases.pop(name, None)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            values[node.target.id] = written_text(node.value, values)
            aliases.pop(node.target.id, None)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                name = alias.asname or alias.name.partition(".")[0]
                values.pop(name, None)
                if isinstance(node, ast.Import):
                    aliases[name] = alias.name if alias.asname else name
                else:
                    aliases[name] = f"{node.module}.{alias.name}"
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            aliases.pop(node.name, None)
            values.pop(node.name, None)
        elif isinstance(node, (ast.Try, ast.TryStar)):
            yield from check_try(node, values, aliases)
        for operand, local in comparisons(node, values):
            if sum(bool(line.strip()) for line in written_text(operand, local).splitlines()) >= 4:
                yield operand.lineno, "Record expected output to a file instead of writing four or more lines by hand."
        for child, block in blocks(node):
            method = isinstance(scope, ast.ClassDef) and isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
            yield from check_block(
                child, block, inherited if method else values, inherited_aliases if method else aliases
            )
    return aliases


def unchecked_calls(node: ast.stmt, aliases: dict[str, str]) -> Iterator[tuple[int, str]]:
    for call, local in expressions(node, aliases):
        if not isinstance(call, ast.Call):
            continue
        target = call.func
        while isinstance(target, ast.Subscript):
            target = target.value
        if not isinstance(target, ast.Call):
            continue
        match target.func:
            case ast.Name(id=name) if local.get(name) in {"getattr", "eval", "json.load", "json.loads"}:
                pass
            case ast.Attribute(value=ast.Name(id=module), attr="load" | "loads") if local.get(module) == "json":
                pass
            case _:
                continue
        yield call.lineno, "Validate the dynamic value before calling it."


def violations(source: str) -> Iterator[tuple[int, str]]:
    for token in tokenize.generate_tokens(StringIO(source).readline):
        if token.type != tokenize.COMMENT:
            continue
        if token.start == (1, 0) and token.string.startswith("#!") and "#" not in token.string[2:]:
            continue
        yield token.start[0], "Remove this comment or suppression."

    tree = ast.parse(source)
    yield from dict.fromkeys(check_block(tree, tree.body, {}, {"getattr": "getattr", "eval": "eval"}))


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
