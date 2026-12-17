"""Text recordings for pytest. Run a selected test with --record-expects, then review its diff."""

import json
import re
from collections.abc import Callable
from importlib.metadata import version
from pathlib import Path
from zipfile import ZipInfo

import msgspec
import polars as pl

Expect = Callable[[str, str], None]


def archive_member(name: str) -> ZipInfo:
    """Use Unix ZIP metadata on every platform to keep recorded hashes stable."""
    member = ZipInfo(name)
    member.create_system = 3
    return member


def transcript(command: str, status: int, stdout: str, stderr: str) -> str:
    return f"$ {command}\nexit {status}\n--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}\n--- end ---\n"


def pretty(value: object) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True) + "\n"


def quality_text(report: str) -> str:
    report = re.sub(r"(?m)^Generated: `\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00`", "Generated: `<UTC>`", report)
    return report.replace("  \n", "<two spaces>\n")


def report_text(path: Path, sources: dict[str, dict[str, str]], *, monthly: bool = False) -> str:
    report = msgspec.json.decode(path.read_bytes(), type=dict[str, object])
    if monthly:
        assert report["pipeline"] == version("cnpj-data-pipeline")
        report["pipeline"] = "<installed version>"
    return "Source files\n" + pretty(sources) + "Report\n" + pretty(report)


def frame_text(frame: pl.DataFrame) -> str:
    return "".join(
        f"{column.name} ({column.dtype}) = {json.dumps(column.to_list(), ensure_ascii=False, default=str)}\n"
        for column in frame
    )


def csv_text(source: Path, frame: pl.DataFrame, typed: bool, *, encoding: str = "latin1") -> str:
    mode = "typed" if typed else "strings"
    return f"{source.name} ({encoding})\n{source.read_text(encoding=encoding)}\n{mode}\n{frame_text(frame)}"
