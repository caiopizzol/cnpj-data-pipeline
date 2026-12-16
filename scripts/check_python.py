import ast
import os
import subprocess
import sys
import tokenize
from collections.abc import Callable, Generator, Iterator
from enum import Enum, auto
from functools import cache, reduce
from io import BytesIO, StringIO
from pathlib import Path
from typing import NamedTuple

OUTPUT_LINE_LIMIT = 4
MAX_STATES_PER_EXIT = 64


class Dynamic(Enum):
    JSON_MODULE = auto()
    FUNCTION = auto()


Bindings = dict[str, str | Dynamic]
BindingKey = frozenset[tuple[str, str | Dynamic]]


class Exit(Enum):
    NORMAL = auto()
    RAISE = auto()
    RETURN = auto()
    LOOP = auto()


Exits = dict[tuple[Exit, BindingKey], Bindings]


def written_text(node: ast.expr, values: Bindings) -> str:
    match node:
        case ast.Name(id=name):
            bound = values.get(name)
            return bound if isinstance(bound, str) else ""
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
        case ast.Call(func=ast.Attribute(value=value, attr=("strip" | "rstrip" | "lstrip") as method), args=args):
            text = written_text(value, values)
            match args:
                case [] | [ast.Constant(value=None)]:
                    chars = None
                case [ast.Constant(value=str() | bytes()) as literal]:
                    chars = written_text(literal, values)
                case _:
                    return text
            trim = {"strip": str.strip, "lstrip": str.lstrip, "rstrip": str.rstrip}
            return trim[method](text, chars)
        case _:
            return ""


def fixed_width(parts: list[ast.expr]) -> int:
    return next((i for i, part in enumerate(parts) if isinstance(part, ast.Starred)), len(parts))


def assigned_text(target: ast.expr, value: ast.expr, values: Bindings) -> Iterator[tuple[str, str]]:
    if isinstance(target, ast.Name):
        yield target.id, written_text(value, values)
        return
    if isinstance(target, (ast.Tuple, ast.List)) and isinstance(value, (ast.Tuple, ast.List)):
        targets, items = target.elts, value.elts
        has_rest = any(isinstance(part, ast.Starred) for part in targets)
        fixed_items = sum(not isinstance(item, ast.Starred) for item in items)
        enough = fixed_items >= len(targets) - int(has_rest) or fixed_items < len(items)
        if enough and (has_rest or fixed_items <= len(targets)):
            prefix = min(fixed_width(targets), fixed_width(items))
            suffix = min(fixed_width(targets[::-1]), fixed_width(items[::-1]))
            for index, part in enumerate(targets):
                if index < prefix:
                    yield from assigned_text(part, items[index], values)
                elif len(targets) - index <= suffix:
                    yield from assigned_text(part, items[index - len(targets)], values)
                else:
                    for name in shadowed_names(part):
                        yield name, ""
            return
    for name in shadowed_names(target):
        yield name, ""


def expressions(node: ast.AST, values: Bindings) -> Iterator[tuple[ast.expr, Bindings]]:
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


def comparisons(node: ast.AST, values: Bindings) -> Iterator[tuple[ast.expr, Bindings]]:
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


def apply_assignments(node: ast.AST, values: Bindings) -> None:
    if isinstance(node, ast.GeneratorExp):
        apply_assignments(node.generators[0].iter, values)
        return
    if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp)):
        local = values.copy()
        for generator in node.generators:
            for name in shadowed_names(generator.target):
                local.pop(name, None)
            for condition in generator.ifs:
                apply_assignments(condition, local)
        parts = (node.key, node.value) if isinstance(node, ast.DictComp) else (node.elt,)
        for part in parts:
            apply_assignments(part, local)
        values.update(local)
        return
    if isinstance(node, ast.Lambda):
        apply_assignments(node.args, values)
        return
    for child in ast.iter_child_nodes(node):
        apply_assignments(child, values)
    if isinstance(node, ast.NamedExpr):
        values.update(assigned_text(node.target, node.value, values))


def shadowed_names(node: ast.AST) -> Iterator[str]:
    match node:
        case ast.If():
            return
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
        case ast.FunctionDef() | ast.AsyncFunctionDef() | ast.ClassDef():
            yield tree, tree.body
        case ast.While() | ast.For() | ast.AsyncFor():
            yield tree, tree.body
            yield tree, tree.orelse
        case ast.Match():
            for branch in tree.cases:
                yield branch, branch.body
        case _:
            return


def nonblank_lines(text: str) -> int:
    return sum(bool(line.strip()) for line in text.splitlines())


def equivalent_bindings(left: str | Dynamic, right: str | Dynamic) -> bool:
    if left == right:
        return True
    if not isinstance(left, str) or not isinstance(right, str):
        return False
    left_count, right_count = nonblank_lines(left), nonblank_lines(right)
    if min(left_count, right_count) >= OUTPUT_LINE_LIMIT:
        return True
    return left_count == right_count and line_boundaries(left) == line_boundaries(right)


def line_boundaries(text: str) -> tuple[bool, bool, bool]:
    lines = f" {text} ".splitlines()
    return len(lines) > 1, bool(lines[0].strip()), bool(lines[-1].strip())


def shared_bindings(left: Bindings, right: Bindings) -> Bindings:
    return {name: left[name] for name in left.keys() & right.keys() if equivalent_bindings(left[name], right[name])}


def scope_reads(tree: ast.AST) -> Callable[[], set[str]]:
    @cache
    def read_names() -> set[str]:
        return {node.id for node in ast.walk(tree) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}

    return read_names


class Scan(NamedTuple):
    read_names: Callable[[], set[str]]
    limit: int = MAX_STATES_PER_EXIT

    def divide(self, count: int) -> "Scan":
        return Scan(self.read_names, max(1, self.limit // count))


def bounded_exits(paths: Exits, scan: Scan) -> Exits:
    if len(paths) <= scan.limit:
        return paths
    used = scan.read_names()
    groups: dict[Exit, dict[BindingKey, Bindings]] = {}
    for (reason, _), bindings in paths.items():
        state = {name: value for name, value in bindings.items() if name in used}
        groups.setdefault(reason, {})[frozenset(state.items())] = state
    bounded: Exits = {}
    for reason, states in groups.items():
        if len(states) > scan.limit:
            common = reduce(shared_bindings, states.values())
            bounded[reason, frozenset(common.items())] = common
        else:
            for key, state in states.items():
                bounded[reason, key] = state
    return bounded


def condition_bindings(test: ast.expr, inherited: Bindings) -> tuple[Bindings, Bindings]:
    if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
        positive, negative = condition_bindings(test.operand, inherited)
        return negative, positive
    if isinstance(test, ast.BoolOp):
        positive, negative = condition_bindings(test.values[0], inherited)
        for operand in test.values[1:]:
            if isinstance(test.op, ast.And):
                positive, failed = condition_bindings(operand, positive)
                negative = shared_bindings(negative, failed)
            else:
                passed, negative = condition_bindings(operand, negative)
                positive = shared_bindings(positive, passed)
        return positive, negative
    values = inherited.copy()
    apply_assignments(test, values)
    if isinstance(test, (ast.ListComp, ast.SetComp, ast.DictComp)):
        return values, shared_bindings(inherited, values)
    return values, values


def merge_paths(paths: list[Bindings | None]) -> Bindings | None:
    common: Bindings | None = None
    for bindings in paths:
        if bindings is not None:
            common = bindings if common is None else shared_bindings(common, bindings)
    return common


def catches_exceptions(node: ast.With | ast.AsyncWith) -> bool:
    for item in node.items:
        match item.context_expr:
            case ast.Call(func=ast.Name(id=name) | ast.Attribute(attr=name)):
                if name in {"raises", "suppress", "assertRaises", "assertRaisesRegex"}:
                    return True
            case _:
                pass
    return False


def check_branches(
    node: ast.If | ast.Try | ast.TryStar | ast.With | ast.AsyncWith,
    values: Bindings,
    scan: Scan,
    exits: Exits | None,
) -> Generator[tuple[int, str], None, Bindings | None]:
    if isinstance(node, ast.If):
        positive, negative = condition_bindings(node.test, values)
        passed = yield from check_block(node, node.body, positive, scan, exits)
        failed = yield from check_block(node, node.orelse, negative, scan, exits)
        return merge_paths([passed, failed])

    pending: Exits = {}
    normal = yield from check_block(node, node.body, values, scan, pending)
    if isinstance(node, (ast.With, ast.AsyncWith)):
        paths = [normal]
        suppress = catches_exceptions(node)
        for key, bindings in pending.items():
            if suppress and key[0] is Exit.RAISE:
                paths.append(bindings)
            elif exits is not None:
                exits[key] = bindings
        return merge_paths(paths)

    pending = bounded_exits(pending, scan)
    caught = [bindings for (reason, _), bindings in pending.items() if reason is Exit.RAISE]
    if any(handler.type is None for handler in node.handlers):
        pending = {key: bindings for key, bindings in pending.items() if key[0] is not Exit.RAISE}
    if normal is not None and node.orelse:
        normal = yield from check_block(node, node.orelse, normal, scan, pending)
    paths = [normal]
    incoming_states = caught or [values]
    handler_scan = scan.divide(len(incoming_states))
    for handler in node.handlers:
        for incoming in incoming_states:
            paths.append((yield from check_block(handler, handler.body, incoming, handler_scan, pending)))
    if not node.finalbody:
        if exits is not None:
            exits.update(pending)
        return merge_paths(paths)

    cleanup: dict[BindingKey, Bindings | None] = {}
    continuing: list[Bindings | None] = []
    for path in paths:
        if path is not None:
            pending[Exit.NORMAL, frozenset(path.items())] = path
    pending = bounded_exits(pending, scan)
    if scan.limit == 1 and len(pending) > 1:
        common = reduce(shared_bindings, pending.values())
        pending = {(reason, frozenset(common.items())): common for reason, _ in pending}
    cleanup_scan = scan.divide(len({key for _, key in pending}))
    for (reason, key), bindings in pending.items():
        if key not in cleanup:
            cleanup[key] = yield from check_block(node, node.finalbody, bindings, cleanup_scan, exits)
        final = cleanup[key]
        if reason is Exit.NORMAL:
            continuing.append(final)
        elif final is not None and exits is not None:
            exits[reason, frozenset(final.items())] = final.copy()
    return merge_paths(continuing)


def check_block(
    scope: ast.AST,
    body: list[ast.stmt],
    inherited: Bindings,
    scan: Scan,
    exits: Exits | None = None,
) -> Generator[tuple[int, str], None, Bindings | None]:
    values = inherited.copy()
    if isinstance(scope, (ast.With, ast.AsyncWith)):
        for item in scope.items:
            apply_assignments(item.context_expr, values)
            if item.optional_vars is not None:
                for name in shadowed_names(item.optional_vars):
                    values.pop(name, None)
    else:
        for name in shadowed_names(scope):
            values.pop(name, None)
    for node in body:
        if exits is not None and (
            isinstance(node, (ast.Raise, ast.Assert))
            or any(
                isinstance(expr, (ast.Call, ast.Await, ast.BinOp, ast.Subscript, ast.Attribute))
                for expr, _ in expressions(node, values)
            )
        ):
            exits[Exit.RAISE, frozenset(values.items())] = values.copy()
        yield from unchecked_calls(node, values)
        if isinstance(node, ast.Raise):
            return None
        if isinstance(node, (ast.Return, ast.Break, ast.Continue)):
            if exits is not None:
                reason = Exit.RETURN if isinstance(node, ast.Return) else Exit.LOOP
                exits[reason, frozenset(values.items())] = values
            return None
        if isinstance(node, ast.Assign):
            assigned = dict(pair for target in node.targets for pair in assigned_text(target, node.value, values))
            values.update(assigned)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            values[node.target.id] = written_text(node.value, values)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                name = alias.asname or alias.name.partition(".")[0]
                values.pop(name, None)
                if isinstance(node, ast.Import):
                    if (alias.name if alias.asname else name) == "json":
                        values[name] = Dynamic.JSON_MODULE
                elif node.level == 0 and node.module == "json" and alias.name in {"load", "loads"}:
                    values[name] = Dynamic.FUNCTION
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            values.pop(node.name, None)
        elif isinstance(node, (ast.If, ast.Try, ast.TryStar, ast.With, ast.AsyncWith)):
            outcome = yield from check_branches(node, values, scan, exits)
            if outcome is None:
                return None
            values = outcome
        for operand, local in comparisons(node, values):
            if nonblank_lines(written_text(operand, local)) >= OUTPUT_LINE_LIMIT:
                yield operand.lineno, "Record expected output to a file instead of writing four or more lines by hand."
        for child, block in blocks(node):
            method = isinstance(scope, ast.ClassDef) and isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
            if isinstance(child, ast.match_case):
                yield from check_block(child, block, values, scan, exits)
            elif exits is not None and isinstance(child, (ast.While, ast.For, ast.AsyncFor)):
                nested: Exits = {}
                yield from check_block(child, block, values, scan, nested)
                exits.update((key, bindings) for key, bindings in nested.items() if key[0] is not Exit.LOOP)
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                yield from check_block(
                    child, block, inherited if method else values, Scan(scope_reads(child), scan.limit)
                )
            else:
                yield from check_block(child, block, values, scan)
    return values


def unchecked_calls(node: ast.stmt, values: Bindings) -> Iterator[tuple[int, str]]:
    for call, local in expressions(node, values):
        if not isinstance(call, ast.Call):
            continue
        target = call.func
        while isinstance(target, ast.Subscript):
            target = target.value
        if not isinstance(target, ast.Call):
            continue
        match target.func:
            case ast.Name(id=name) if local.get(name) is Dynamic.FUNCTION:
                pass
            case ast.Attribute(value=ast.Name(id=module), attr="load" | "loads") if (
                local.get(module) is Dynamic.JSON_MODULE
            ):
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

    builtins: Bindings = {"getattr": Dynamic.FUNCTION, "eval": Dynamic.FUNCTION}
    yield from dict.fromkeys(check_block(tree, tree.body, builtins, Scan(scope_reads(tree))))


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
