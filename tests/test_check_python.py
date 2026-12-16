import runpy
import subprocess
import sys
from pathlib import Path
from textwrap import indent
from unittest.mock import patch

import pytest

from scripts.check_python import MAX_STATES_PER_EXIT, check_block, main, violations

CHECK = Path(__file__).resolve().parents[1] / "scripts/check_python.py"


def test_guard_checks_staged_stub(repository: None, monkeypatch: pytest.MonkeyPatch) -> None:
    stub = Path("partial file.pyi")
    stub.write_text("x: int  # hidden")
    subprocess.run(["git", "add", stub], check=True)
    stub.write_text("x: int")
    assert main() == 0
    monkeypatch.setattr(sys, "argv", [str(CHECK), "--staged"])
    with pytest.raises(SystemExit) as error:
        runpy.run_path(str(CHECK), run_name="__main__")
    assert error.value.code == 1
    subprocess.run(["git", "add", stub], check=True)
    stub.write_text("# unstaged")
    assert main(staged=True) == 0


def test_failed_staged_read_does_not_stop_the_scan(capsys: pytest.CaptureFixture[str]) -> None:
    failure = subprocess.CalledProcessError(128, ["git", "show", ":missing.py"])
    with patch("subprocess.check_output", side_effect=[b"missing.py\0next.pyi\0", failure, b"# comment"]):
        assert main(staged=True) == 1
    errors = capsys.readouterr().err
    assert "missing.py: " in errors
    assert "next.pyi:1: Remove this comment" in errors


def test_unreadable_files_do_not_stop_the_scan(repository: None, capsys: pytest.CaptureFixture[str]) -> None:
    Path("denied.py").touch()
    Path("other.py").touch()
    with patch("tokenize.open", side_effect=[PermissionError("unreadable"), LookupError("encoding")]):
        assert main() == 1
    errors = capsys.readouterr().err
    assert "denied.py: unreadable" in errors
    assert "other.py: encoding" in errors


@pytest.mark.parametrize("comment", ["# note", "# noqa", "# type: ignore", "# pyright: ignore", "# fmt: off"])
def test_rejects_comments(comment: str) -> None:
    assert list(violations(f"x = 1  {comment}"))


def test_shebang_and_literal_hashes() -> None:
    assert not list(violations('#!/usr/bin/env python3\nx = "# not a comment"'))
    assert list(violations("x = 1\n#! misplaced"))
    assert list(violations("#!/usr/bin/env python3  # noqa"))


def test_scans_tracked_and_new_python_files(repository: Path, capsys: pytest.CaptureFixture[str]) -> None:
    Path("tracked.py").write_text("x = 1\n# comment")
    subprocess.run(["git", "add", "tracked.py"], check=True)
    Path("new file.pyi").write_text("# comment")
    Path(".gitignore").write_text("ignored.py\n")
    Path("ignored.py").write_text("# comment")
    assert main() == 1
    errors = capsys.readouterr().err
    assert "tracked.py:2:" in errors
    assert "new file.pyi:1:" in errors
    Path("tracked.py").unlink()
    Path("new file.pyi").unlink()
    assert main() == 0


def test_reports_invalid_source_and_continues(repository: Path, capsys: pytest.CaptureFixture[str]) -> None:
    Path("broken.py").write_text("values = (\n")
    Path("other.py").write_text("# note")
    assert main() == 1
    errors = capsys.readouterr().err
    assert "broken.py:" in errors
    assert "other.py:1:" in errors


@pytest.mark.parametrize(
    "source",
    [
        r'assert output == "a\nb\nc\nd"',
        r'assert b"a\nb\nc\nd" != output',
        r'assert "a\nb\n" + "c\nd" in output',
        r'assert output == f"a\n{version}\nb\nc\nd"',
        r'assert output == f"a\nb\nc\n{42}"',
        r'assert output == "\n".join(["a", "b", "c", "d"])',
        r'assert "\n".join(("a", "b", "c", "d")) not in output',
        r'self.assertEqual(output, "a\nb\nc\nd".strip())',
        r'assert output == "x" + "\na\nb\nc".rstrip()',
        r'assert output == "a\nb\nc\n".lstrip() + "x"',
        r'assert output == "x" + "\na\nb\nc".strip(" ")',
        r'assert output == "a\nb\nc\nd".strip(chars)',
        r'self.assertIn(member="a\nb\nc\nd", container=output)',
        'expected = """one\ntwo\nthree\nfour"""\nassert result == expected',
        'expected = """one\ntwo\nthree\nfour"""\nself.assertEqual(result, expected)',
        'expected: str = """one\ntwo\nthree\nfour"""\nassert expected == result',
        'EXPECTED = "a\\nb\\nc\\nd"\ndef test_output():\n    assert result == EXPECTED',
        'EXPECTED = "a\\nb\\nc\\nd"\nclass Test:\n    EXPECTED = "ok"\n    def test(self): assert result == EXPECTED',
        'expected = "a\\nb\\nc\\nd"\nwith context:\n    assert result == expected',
        'expected = "a\\nb\\nc\\nd"\nassert result == expected.strip()',
        'text = "a\\nb\\nc\\nd"\nexpected = text\ntext = "ok"\nassert result == expected',
        'text = "a\\nb\\nc\\nd"\ncopy = text\nexpected = copy\ntext = copy = "ok"\nassert result == expected',
        'header = "a\\nb\\n"\nexpected: str = header + "c\\nd"\nheader = ""\nassert result == expected',
    ],
)
def test_rejects_handwritten_output(source: str) -> None:
    assert list(violations(source))


@pytest.mark.parametrize(
    "source",
    [
        r'assert output == "one line"',
        r'assert output == "one\n\ntwo\n  \nthree\n"',
        r'assert output == "x" + "\na\nb\nc".strip()',
        r'assert output == "x" + "\na\nb\nc".lstrip()',
        r'assert output == "a\nb\nc\n".rstrip() + "x"',
        r'assert output == "x" + "\na\nb\nc".strip("\n")',
        r'assert output == f"a\nb\nc\n{version}"',
        r"assert output == recorded.read_text()",
        r'assert process("a\nb\nc\nd") == "ok"',
        r'assert output == actual, "a\nb\nc\nd"',
        r'self.assertEqual(output, actual, "a\nb\nc\nd")',
        r'self.assertEqual(output, actual, msg="a\nb\nc\nd")',
        r'logger.info("a\nb\nc\nd")',
        'expected = """one\ntwo\nthree\nfour"""\nexpected = "ok"\nassert result == expected',
        'expected = "ok"\nif case:\n    expected = "a\\nb\\nc\\nd"\nelse:\n    assert result == expected',
        'expected = "a\\nb\\nc\\nd"\ndef test_output(expected):\n    assert result == expected',
        'expected = "a\\nb\\nc\\nd"\nfor expected in ["ok"]:\n    assert result == expected',
        'expected = "a\\nb\\nc\\nd"\nwith ctx as expected:\n    assert result == expected',
        'expected = "a\\nb\\nc\\nd"\ntry: run()\nexcept Error as expected:\n    assert result == expected',
        'text = "ok"\nexpected = text\ntext = "a\\nb\\nc\\nd"\nassert result == expected',
    ],
)
def test_allows_short_output_inputs_and_messages(source: str) -> None:
    assert not list(violations(source))


@pytest.mark.parametrize("statement", ["with", "async with"])
def test_only_context_manager_targets_shadow_outer_bindings(statement: str) -> None:
    source = rf"""async def test_output():
    expected = "a\nb\nc\nd"
    {statement} context([expected for expected in items]): pass
    assert result == expected
    {statement} context as expected: pass
    assert result == expected
"""
    assert [line for line, _ in violations(source)] == [4]


@pytest.mark.parametrize("statement", ["with", "async with"])
def test_context_manager_assignments_remain_visible(statement: str) -> None:
    source = rf"""async def test_output():
    {statement} context:
        expected = "a\nb\nc\nd"
    assert result == expected
    expected = "one\ntwo\nthree\nfour"
    {statement} context as file:
        expected = file.read()
    assert result == expected
"""
    assert [line for line, _ in violations(source)] == [4]


@pytest.mark.parametrize("scope", ["def helper()", "async def helper()", "class Helper"])
def test_context_manager_assignments_stay_in_their_scope(scope: str) -> None:
    source = rf"""{scope}:
    with context:
        expected = "a\nb\nc\nd"
assert result == expected
"""
    assert not list(violations(source))


def test_comprehension_targets_only_shadow_names_after_the_iterable() -> None:
    source = r"""expected = "a\nb\nc\nd"
assert all(output == expected for expected in ["ok"])
assert [output for expected in ["ok"] if output == expected]
assert {expected: output == expected for expected in ["ok"]}
assert {output == expected for expected in [output == expected]}
assert all(output == expected for item in items)
assert output == expected
"""
    assert [line for line, _ in violations(source)] == [5, 6, 7]


def test_reports_only_the_assertion_using_copied_output() -> None:
    source = r"""expected = "a\nb\nc\nd"
match response:
    case {"text": expected}:
        assert result == expected
    case {"key": key, **expected}:
        assert result == expected
    case _:
        assert result == expected
"""
    assert [line for line, _ in violations(source)] == [8]


def test_unpacking_records_text_before_rebinding_names() -> None:
    source = r"""short, expected = "ok", "a\nb\nc\nd"
assert output == expected
short, expected = expected, short
assert output == expected
assert output == short
[expected, (label, nested)] = [short, ("ok", short)]
assert output == nested
assert output == label
expected, nested = recorded()
assert output == expected
assert output == nested
"""
    assert [line for line, _ in violations(source)] == [2, 5, 7]


def test_starred_unpacking_tracks_fixed_positions_only() -> None:
    source = r"""first, *rest, last = "a\nb\nc\nd", "x", "y", "w\nx\ny\nz"
assert output == first
assert output == last
assert output == rest
first, last = (*recorded(), "ok")
assert output == first
"""
    assert [line for line, _ in violations(source)] == [2, 3]


def test_mismatched_unpacking_does_not_crash_or_invent_a_binding() -> None:
    source = r"""try:
    expected, other = ("a\nb\nc\nd",)
    assert output == expected
except ValueError:
    pass
"""
    assert not list(violations(source))


@pytest.mark.parametrize("statement", ["with", "async with"])
def test_context_assignment_expressions_update_enclosing_names(statement: str) -> None:
    source = rf"""async def test_result():
    expected = "a\nb\nc\nd"
    {statement} context(expected := path.read_text()): pass
    assert output == expected
    {statement} context(expected := "a\nb\nc\nd"): pass
    {statement} context(lambda: (expected := path.read_text())): pass
    assert output == expected
    {statement} context(expected := "a\nb\nc\nd") as expected: pass
    assert output == expected
"""
    assert [line for line, _ in violations(source)] == [7]


def test_unpacking_starred_sources_keeps_only_fixed_positions() -> None:
    source = r"""expected, *rest = ("a\nb\nc\nd", *items)
assert result == expected
*rest, expected = [*items, "a\nb\nc\nd"]
assert result == expected
first, expected, last = ("a\nb\nc\nd", *items, "w\nx\ny\nz")
assert result == first
assert result == expected
assert result == last
"""
    assert [line for line, _ in violations(source)] == [2, 4, 6, 8]


def test_impossible_starred_unpacking_does_not_invent_bindings() -> None:
    source = r"""first, second, *rest = ("a\nb\nc\nd",)
assert result == first
first, second = ("a\nb\nc\nd", *items, 1, 2)
assert result == first
"""
    assert not list(violations(source))


def test_try_propagates_shared_text_and_finally_reassignments() -> None:
    source = r"""try:
    expected = "a\nb\nc\nd"
except ValueError:
    raise
assert result == expected
try:
    expected = "a\nb\nc\nd"
except ValueError:
    expected = path.read_text()
finally:
    assert result == expected
assert result == expected
try:
    expected = "a\nb\nc\nd"
finally:
    expected = path.read_text()
assert result == expected
try:
    run()
finally:
    expected = "a\nb\nc\nd"
assert result == expected
"""
    assert [line for line, _ in violations(source)] == [5, 11, 22]


def test_context_generator_body_is_deferred() -> None:
    source = r"""expected = "a\nb\nc\nd"
with nullcontext((expected := str(x)) for x in range(3)): pass
assert result == expected
"""
    assert [line for line, _ in violations(source)] == [3]


def test_if_replaces_prior_text_and_keeps_only_definite_expectations() -> None:
    source = r"""expected = "a\nb\nc\nd"
if use_cache:
    expected = cache.read_text()
else:
    expected = recorded.read_text()
assert result == expected
if first:
    expected = "a\nb\nc\nd"
elif second:
    expected = "1\n2\n3\n4"
else:
    expected = "w\nx\ny\nz"
assert result == expected
if use_cache:
    expected = cache.read_text()
assert result == expected
"""
    assert [line for line, _ in violations(source)] == [13]


def test_try_keeps_different_expectations_only_when_all_paths_reach_the_cutoff() -> None:
    source = r"""try:
    run()
    expected = "a\nb\nc\nd"
except ValueError:
    expected = "1\n2\n3\n4"
assert result == expected
try:
    run()
    expected = "a\nb\nc\nd"
except ValueError:
    expected = "1\n2\n\n3"
assert result == expected
"""
    assert [line for line, _ in violations(source)] == [6]


def test_exiting_if_branch_does_not_discard_the_continuing_binding() -> None:
    source = r"""if invalid:
    raise ValueError
else:
    expected = "one\ntwo\nthree\nfour"
assert result == expected
"""
    assert [line for line, _ in violations(source)] == [5]


def test_if_condition_comprehension_does_not_clear_the_outer_binding() -> None:
    source = r"""expected = "a\nb\nc\nd"
if any(expected for expected in items):
    assert result == expected
assert result == expected
"""
    assert [line for line, _ in violations(source)] == [3, 4]


def test_assignment_in_if_condition_can_replace_a_literal() -> None:
    source = r"""expected = "a\nb\nc\nd"
if expected := path.read_text():
    assert result == expected
assert result == expected
"""
    assert not list(violations(source))


@pytest.mark.parametrize("exit_stmt", ["return", "raise ValueError", "break", "continue"])
def test_terminating_finally_stops_only_its_enclosing_block(exit_stmt: str) -> None:
    source = rf"""def test_output():
    for item in items:
        try:
            expected = "a\nb\nc\nd"
        finally:
            assert output == expected
            {exit_stmt}
        assert output == expected
        assert output == "a\nb\nc\nd"
    assert result == "a\nb\nc\nd"
"""
    assert [line for line, _ in violations(source)] == [6, 10]


def test_finally_that_exits_on_both_branches_stops_the_scan_of_that_path() -> None:
    source = r"""def test_output():
    try:
        expected = "a\nb\nc\nd"
    finally:
        if invalid:
            raise ValueError
        else:
            raise RuntimeError
    assert output == expected
"""
    assert not list(violations(source))


def test_exit_from_finally_propagates_through_context_manager() -> None:
    source = r"""def test_output():
    with context():
        try:
            run()
        finally:
            raise RuntimeError
    assert output == "a\nb\nc\nd"
"""
    assert not list(violations(source))


@pytest.mark.parametrize("exit_stmt", ["return", "raise LookupError"])
def test_nested_exits_leave_one_continuing_expectation(exit_stmt: str) -> None:
    source = rf"""def test_result():
    if valid:
        expected = "a\nb\nc\nd"
    elif missing:
        {exit_stmt}
    else:
        raise ValueError
    assert output == expected
"""
    assert [line for line, _ in violations(source)] == [8]


@pytest.mark.parametrize(
    "left, right, prefix, suffix, flagged",
    [
        ("a\nb\nc", "1\n2\n3", "", "\nd", True),
        ("a\n\nb\nc", "1\n2\n3", "start\n", "", True),
        ("a\nb\nc\n", "1\n2\n3\n", "", "end", True),
        ("\na\nb\nc", "\n1\n2\n3", "start", "", True),
        ("a\nb\nc\n", "1\n2\n3", "", "end", False),
        ("\na\nb\nc", "1\n2\n3", "start", "", False),
        ("a\nb\nc", "1\n2\n3", "", "end", False),
    ],
)
def test_branch_fragments_preserve_line_boundaries(
    left: str, right: str, prefix: str, suffix: str, flagged: bool
) -> None:
    source = f"""if first:
    expected = {left!r}
else:
    expected = {right!r}
assert output == {prefix!r} + expected + {suffix!r}
"""
    assert bool(list(violations(source))) is flagged


def test_condition_assignment_records_the_value_before_checking_the_branch() -> None:
    source = r"""if expected := "a\nb\nc\nd":
    assert result == expected
assert result == expected
if (expected := path.read_text()) is not None:
    assert result == expected
"""
    assert [line for line, _ in violations(source)] == [2, 3]


def test_condition_assignment_ignores_deferred_bodies_and_comprehension_targets() -> None:
    source = r"""if (expected := "a\nb\nc\nd") and any(expected for expected in items):
    assert result == expected
if (expected := path.read_text()) and (lambda: (expected := "a\nb\nc\nd")):
    assert result == expected
if ((expected := "a\nb\nc\nd") for item in items):
    assert result == expected
"""
    assert [line for line, _ in violations(source)] == [2]


def test_short_circuit_assignment_is_definite_only_on_the_evaluated_path() -> None:
    source = r"""expected = path.read_text()
if enabled and (expected := "a\nb\nc\nd"):
    assert result == expected
else:
    assert result == expected
assert result == expected
if enabled or (expected := "a\nb\nc\nd"):
    assert result == expected
"""
    assert [line for line, _ in violations(source)] == [3]


def test_negated_condition_reverses_the_short_circuit_paths() -> None:
    source = r"""if not (enabled and (expected := "a\nb\nc\nd")):
    pass
else:
    assert result == expected
"""
    assert [line for line, _ in violations(source)] == [4]


def test_condition_assignment_reads_comprehension_targets_in_their_own_scope() -> None:
    source = r"""item = "a\nb\nc\nd"
if [(expected := item) for item in items if item]:
    assert result == expected
    assert result == item
if {item: (expected := "1\n2\n3\n4") for item in items}:
    assert result == expected
else:
    assert result == expected
"""
    assert [line for line, _ in violations(source)] == [4, 6]


@pytest.mark.parametrize("manager", ["pytest.raises", "raises", "contextlib.suppress", "self.assertRaises"])
def test_exception_manager_can_resume_after_a_raise(manager: str) -> None:
    source = rf"""with {manager}(ValueError):
    expected = "a\nb\nc\nd"
    raise ValueError
    assert output == expected
assert output == expected
"""
    assert [line for line, _ in violations(source)] == [5]


@pytest.mark.parametrize("exit_stmt", ["return", "break", "continue"])
def test_exception_manager_cannot_suppress_control_transfers(exit_stmt: str) -> None:
    source = rf"""def test_result():
    for item in items:
        with pytest.raises(ValueError):
            {exit_stmt}
        assert output == "a\nb\nc\nd"
"""
    assert not list(violations(source))


@pytest.mark.parametrize("exit_stmt", ["return", "raise ValueError", "run()", "break", "continue"])
def test_finally_sees_nested_exits_without_changing_normal_bindings(exit_stmt: str) -> None:
    source = rf"""def test_result():
    for item in items:
        try:
            if invalid:
                expected = "a\nb\nc\nd"
                {exit_stmt}
            expected = path.read_text()
        finally:
            assert output == expected
        assert output == expected
"""
    assert [line for line, _ in violations(source)] == [9]


@pytest.mark.parametrize("exit_stmt", ["return None", "raise ValueError"])
def test_outer_cleanup_sees_bindings_after_inner_cleanup(exit_stmt: str) -> None:
    source = rf"""def test_result():
    try:
        try:
            if invalid:
                {exit_stmt}
        finally:
            expected = "a\nb\nc\nd"
        expected = recorded
    finally:
        assert output == expected
    assert output == expected
"""
    assert [line for line, _ in violations(source)] == [10]


def test_catch_all_handler_replaces_the_failed_binding_before_cleanup() -> None:
    source = r"""try:
    expected = "a\nb\nc\nd"
    raise ValueError
except:
    expected = recorded
finally:
    assert output == expected
assert output == expected
"""
    assert not list(violations(source))


@pytest.mark.parametrize("exit_stmt, flagged", [("return", True), ("break", False), ("continue", False)])
def test_outer_cleanup_only_sees_exits_that_leave_the_loop(exit_stmt: str, flagged: bool) -> None:
    source = rf"""def test_result():
    try:
        for item in items:
            with context():
                try:
                    expected = "a\nb\nc\nd"
                    {exit_stmt}
                except ValueError:
                    pass
        expected = recorded
    finally:
        assert output == expected
"""
    assert bool(list(violations(source))) is flagged


def test_nested_cleanup_bounds_repeated_scans_and_keeps_exit_kinds_separate() -> None:
    source = r"""expected = "a\nb\nc\nd"
if invalid:
    return expected
run()
expected = recorded
"""
    depth = 5
    for level in range(depth):
        cleanup = "".join(f'    value_{level}_{i} = "{i}"\n    run(value_{level}_{i})\n' for i in range(5))
        source = "try:\n" + indent(source, "    ") + "finally:\n" + cleanup
    source += "    assert output == expected\nassert output == expected\n"
    source = "def test_result():\n" + indent(source, "    ")
    with patch("scripts.check_python.check_block", wraps=check_block) as scan:
        assert [line for line, _ in violations(source)] == [len(source.splitlines()) - 1]
    assert scan.call_count <= depth * (MAX_STATES_PER_EXIT + 3) + 4


@pytest.mark.parametrize(
    ("before", "after"),
    [("try:", "except ValueError:"), ("try:\n    raise ValueError\nexcept:", "finally:")],
)
def test_many_failure_sites_bound_scans_and_preserve_shared_expectations(before: str, after: str) -> None:
    body = "".join(f'    value = "{i}"\n    run(value)\n' for i in range(MAX_STATES_PER_EXIT + 3))
    source = rf"""expected = "a\nb\nc\nd"
{before}
{body}{after}
    assert output == expected
"""
    with patch("scripts.check_python.check_block", wraps=check_block) as scan:
        assert [line for line, _ in violations(source)] == [len(source.splitlines())]
    assert scan.call_count <= MAX_STATES_PER_EXIT + 4


@pytest.mark.parametrize("branch", ["except ValueError", "finally"])
def test_unused_assignments_do_not_hide_earlier_failure_bindings(branch: str) -> None:
    body = "".join(f"    value_{i} = run()\n" for i in range(MAX_STATES_PER_EXIT))
    source = rf"""expected = "a\nb\nc\nd"
from json import loads as decode
try:
    run()
    expected = recorded
    decode = typed_factory
{body}{branch}:
    assert output == expected
    decode(data)()
assert output == expected
decode(data)()
"""
    last = len(source.splitlines())
    assert [line for line, _ in violations(source)] == [last - 3, last - 2]


@pytest.mark.parametrize("branch", ["except ValueError", "finally"])
def test_unrelated_functions_do_not_affect_the_exit_limit(branch: str) -> None:
    body = "".join(f'        value = "{i}"\n        run()\n' for i in range(MAX_STATES_PER_EXIT))
    source = rf"""def other(value):
    return value

def test_result():
    expected = "a\nb\nc\nd"
    try:
        run()
        expected = recorded
{body}    {branch}:
        assert result == expected
"""
    assert [line for line, _ in violations(source)] == [len(source.splitlines())]


@pytest.mark.parametrize(("branch", "depth", "width"), [("finally", 5, 5), ("except ValueError", 3, 12)])
def test_nested_handlers_and_cleanup_share_the_scan_limit(branch: str, depth: int, width: int) -> None:
    source = "assert result == expected\n"
    for level in range(depth):
        body = "".join(f'    value_{level} = "{i}"\n    run(value_{level})\n' for i in range(width))
        source = f"try:\n{body}{branch}:\n" + indent(source, "    ")
    source = r'expected = "a\nb\nc\nd"' + "\n" + source
    with patch("scripts.check_python.check_block", wraps=check_block) as scan:
        assert [line for line, _ in violations(source)] == [len(source.splitlines())]
    assert scan.call_count <= 1 + 2 * depth * MAX_STATES_PER_EXIT
