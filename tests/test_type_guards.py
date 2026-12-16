import subprocess
import sys
from pathlib import Path

import pytest

from scripts.check_python import violations


@pytest.mark.parametrize("module", ["typing", "typing_extensions"])
def test_ruff_rejects_qualified_any_and_cast(module: str) -> None:
    source = f"import {module} as t\n\nvalues: list[t.Any] = []\nvalue = t.cast(int, values[0])\n"
    result = subprocess.run(
        [sys.executable, "-m", "ruff", "check", "--stdin-filename", "example.py", "-"],
        cwd=Path(__file__).resolve().parents[1],
        input=source,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1, result.stderr
    assert f"TID251 `{module}.Any`" in result.stdout
    assert f"TID251 `{module}.cast`" in result.stdout


@pytest.mark.parametrize(
    "source",
    [
        "import json\njson.loads(data)()",
        'import json as j\nj.load(file)["callback"]()',
        "from json import loads as decode\ndecode(data)()",
        "getattr(handler, name)()",
        "eval(expression)()",
    ],
)
def test_rejects_calls_on_unchecked_dynamic_results(source: str) -> None:
    assert list(violations(source))


@pytest.mark.parametrize("handler", ["raise", "return", "import json"])
def test_json_import_survives_all_continuing_paths(handler: str) -> None:
    source = f"""def parse():
    try:
        import json
    except ImportError:
        {handler}
    json.loads(data)()
"""
    assert [line for line, _ in violations(source)] == [6]


@pytest.mark.parametrize("prefix", ["", "import json as decoder"])
def test_ambiguous_fallback_invalidates_decoder_alias(prefix: str) -> None:
    source = f"""{prefix}
try:
    import other as decoder
except ImportError:
    import json as decoder
decoder.loads(data)()
"""
    assert not list(violations(source))


def test_try_else_and_finally_follow_their_execution_order() -> None:
    source = """try:
    from json import loads as decode
except ImportError:
    raise
else:
    decode(data)()
finally:
    decode = typed_factory
decode(data)()
"""
    assert [line for line, _ in violations(source)] == [6]


def test_json_imports_respect_function_scopes_and_local_bindings() -> None:
    source = """import json as decoder
from json import load as read
def parse():
    from json import loads as factory
    factory(data)()
    decoder.loads(data)()
def run(factory, decoder, read):
    factory()()
    decoder.loads(data)()
    read(file)()
def other():
    factory()()
    read = typed_factory
    read()()
read(file)()
"""
    assert [line for line, _ in violations(source)] == [5, 6, 15]


def test_allows_typed_factories_and_checked_members() -> None:
    assert not list(violations("factory()()"))
    assert not list(violations("member = getattr(handler, name, None)\nif callable(member): member()"))


@pytest.mark.parametrize("call, exit_code", [("member()", 1), ("if callable(member): member()", 0)])
def test_basedpyright_requires_a_guard_for_optional_members(tmp_path: Path, call: str, exit_code: int) -> None:
    source = tmp_path / "member.py"
    source.write_text(
        f"def invoke(handler: object, name: str) -> None:\n    member = getattr(handler, name, None)\n    {call}\n"
    )
    result = subprocess.run(
        [sys.executable, "-m", "basedpyright", "--warnings", "--project", "basedpyrightconfig.json", str(source)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
    )
    assert result.returncode == exit_code, result.stdout + result.stderr
    if exit_code:
        assert "reportOptionalCall" in result.stdout


def test_dotted_import_binds_only_the_imported_name() -> None:
    source = """import json.decoder as decoder
decoder.loads(data)()
json.loads(data)()
import json.decoder
json.loads(data)()
import other.json as json
json.loads(data)()
"""
    assert [line for line, _ in violations(source)] == [5]


@pytest.mark.parametrize("exit_stmt", ["return", "raise RuntimeError"])
def test_finally_checks_exiting_bindings_without_leaking_them(exit_stmt: str) -> None:
    source = f"""def parse():
    try:
        from json import loads as decode
        {exit_stmt}
    except ImportError:
        decode = typed_factory
    finally:
        decode(data)()
    decode(data)()
"""
    assert [line for line, _ in violations(source)] == [8]


def test_finally_reports_shared_calls_once_and_propagates_rebindings() -> None:
    source = """try:
    import json
except ImportError:
    import json
finally:
    json.loads(data)()
    json = typed_factory
json.loads(data)()
"""
    assert [line for line, _ in violations(source)] == [6]


@pytest.mark.parametrize("exit_stmt", ["return", "raise RuntimeError"])
def test_finally_runs_when_the_only_path_exits(exit_stmt: str) -> None:
    source = f"""def parse():
    try:
        from json import loads as decode
        {exit_stmt}
    finally:
        decode(data)()
"""
    assert [line for line, _ in violations(source)] == [6]


def test_finally_reports_one_call_for_multiple_alias_paths() -> None:
    source = """try:
    from json import load as decode
except ImportError:
    from json import loads as decode
finally:
    decode(data)()
"""
    assert [line for line, _ in violations(source)] == [6]


def test_relative_json_import_shadows_standard_decoder() -> None:
    source = """from json import loads
loads(data)()
from .json import loads
loads(data)()
from ..json import load as decode
decode(file)()
"""
    assert [line for line, _ in violations(source)] == [2]


@pytest.mark.parametrize("failure", ["raise ValueError", "parse_input()"])
def test_handler_sees_decoder_bound_before_failure(failure: str) -> None:
    source = f"""try:
    from json import loads as decode
    {failure}
    decode = typed_factory
except ValueError:
    decode(data)()
    decode = typed_factory
decode(data)()
"""
    assert [line for line, _ in violations(source)] == [6]


def test_caught_raise_keeps_the_binding_after_the_handler() -> None:
    source = """try:
    import json as decoder
    raise ValueError
except ValueError:
    decoder.loads(data)()
decoder.loads(data)()
"""
    assert [line for line, _ in violations(source)] == [5, 6]


def test_handler_cannot_see_a_later_or_else_only_import() -> None:
    source = """try:
    parse_input()
    import json as decoder
except ValueError:
    decoder.loads(data)()
    loads(data)()
else:
    from json import loads
"""
    assert not list(violations(source))


def test_conditional_rebinding_does_not_treat_a_typed_factory_as_a_decoder() -> None:
    source = """from json import loads as factory
if custom:
    factory = typed_factory
else:
    factory(data)()
factory(data)()
"""
    assert [line for line, _ in violations(source)] == [5]
