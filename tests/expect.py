"""Text recordings for pytest. Run a selected test with --record-expects, then review its diff."""

import json
from collections.abc import Callable
from importlib.metadata import version
from pathlib import Path

import msgspec

Expect = Callable[[str, str], None]


def transcript(command: str, status: int, stdout: str, stderr: str) -> str:
    return f"$ {command}\nexit {status}\n--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}\n--- end ---\n"


def pretty(value: object) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True) + "\n"


def report_text(path: Path, sources: dict[str, dict[str, str]], *, monthly: bool = False) -> str:
    report = msgspec.json.decode(path.read_bytes(), type=dict[str, object])
    if monthly:
        assert report["pipeline"] == version("cnpj-data-pipeline")
        report["pipeline"] = "<installed version>"
    return "Source files\n" + pretty(sources) + "Report\n" + pretty(report)
