import subprocess
import sys
from pathlib import Path

import pytest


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
