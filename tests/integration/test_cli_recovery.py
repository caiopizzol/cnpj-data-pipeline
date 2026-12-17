"""Prove the packaged entry point can resume an interrupted offline export."""

import os
import re
import shlex
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path
from threading import Event
from typing import TypedDict

import msgspec
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from parquet_writer import Manifest
from tests.expect import Expect, pretty, transcript


class MonthlyReport(TypedDict):
    pipeline: str


@pytest.fixture(scope="module")
def cli(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("installed")
    dist, venv = root / "dist", root / "venv"
    subprocess.run(["uv", "build", "--wheel", "--out-dir", str(dist)], check=True)
    wheel = next(dist.glob("*.whl"))
    subprocess.run(
        ["uv", "sync", "--frozen", "--no-dev", "--no-install-project", "--python", sys.executable],
        env={**os.environ, "UV_PROJECT_ENVIRONMENT": str(venv)},
        check=True,
    )
    subprocess.run(["uv", "pip", "install", "--python", venv / "bin/python", "--no-deps", wheel], check=True)

    return venv / "bin/cnpj-pipeline"


@pytest.mark.parametrize(
    "source_files", [{"entidades-lucro-real.zip": {}, "entidades-imunes-e-isentas.zip": {}, "other.zip": {}}]
)
@pytest.mark.parametrize(
    "name,args,status",
    [
        ("months", ["--list"], 0),
        ("ecf", ["--ecf", "--list"], 0),
        ("invalid-month", ["--ecf", "--month", "2024-01"], 1),
    ],
)
def test_cli_without_database(
    cli: Path,
    source_server: tuple[str, Event, list[str]],
    source_files: dict[str, dict[str, str]],
    tmp_path: Path,
    expect: Expect,
    name: str,
    args: list[str],
    status: int,
) -> None:
    url, _, downloads = source_server
    base = url + "/2024-01" if "--ecf" in args else url
    result = subprocess.run(
        [cli, *args],
        cwd=tmp_path,
        env={
            "PATH": os.environ["PATH"],
            "PYTHON_DOTENV_DISABLED": "1",
            "BASE_URL": base,
            "SHARE_TOKEN": "test",
            "ECF_SHARE_TOKEN": "test",
        },
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == status
    assert not downloads
    listing = sorted(source_files) if "--ecf" in args else ["2024-01"]
    expect(
        f"cli/{name}",
        pretty(listing)
        + transcript(shlex.join(["cnpj-pipeline", *args]), result.returncode, result.stdout, stable_log(result.stderr)),
    )


def stable_log(stderr: str) -> str:
    return re.sub(r"(?m)^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} - ", "<time> - ", stderr)


def test_installed_cli_recovers_then_skips_complete_tables(
    cli: Path,
    expect: Expect,
    source_files: dict[str, dict[str, str]],
    tmp_path: Path,
    source_server: tuple[str, Event, list[str]],
) -> None:
    url, failure, downloads = source_server

    def run(name: str, output: Path, status: int = 0, *options: str) -> None:
        args = ["--month", "2024-01", *options]
        result = subprocess.run(
            [cli, *args],
            cwd=tmp_path,
            env={
                "PATH": os.environ["PATH"],
                "TQDM_DISABLE": "1",
                "TMPDIR": str(tmp_path),
                "POLARS_MAX_THREADS": "2",
                "PYTHON_DOTENV_DISABLED": "1",
                "BASE_URL": url,
                "SHARE_TOKEN": "test",
                "OUTPUT_FORMAT": "parquet",
                "PARQUET_TYPED_OUTPUT": "true",
                "PARQUET_OUTPUT_DIR": str(output),
                "TEMP_DIR": str(output.with_suffix(".downloads")),
                "DOWNLOAD_WORKERS": "1",
                "PROCESS_WORKERS": "1",
                "RETRY_ATTEMPTS": "1",
                "RETRY_DELAY": "0",
            },
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == status, result.stderr
        command = shlex.join(["cnpj-pipeline", *args]).replace(str(tmp_path), "<tmp>")
        stderr = result.stderr.replace(str(tmp_path), "<tmp>").replace(url, "<server>")
        expect(
            f"cli/{name}",
            pretty(source_files) + transcript(command, result.returncode, result.stdout, stable_log(stderr)),
        )

    clean, retry = tmp_path / "clean", tmp_path / "retry"
    run("clean", clean)
    failure.set()
    run("interrupted", retry, 1)
    assert (retry / "empresas.parquet.partial").exists()
    assert not (retry / "empresas.parquet").exists()
    assert not (retry / "manifest.json").exists()
    failure.clear()
    downloads.clear()
    run("resume", retry)
    assert sorted(downloads) == ["/2024-01/Empresas0.zip", "/2024-01/Empresas1.zip"]
    manifest = msgspec.json.decode((retry / "manifest.json").read_bytes(), type=Manifest)
    assert manifest["totals"]["rows"] == 3
    assert manifest["totals"]["files"] == 2
    assert not list(retry.glob("*.partial"))
    downloads.clear()
    run("skip", retry)
    assert downloads == []
    skipped = msgspec.json.decode((retry / "manifest.json").read_bytes(), type=Manifest)
    assert skipped["tables"] == manifest["tables"]
    assert skipped["totals"] == manifest["totals"]
    for table in ("cnaes.parquet", "empresas.parquet"):
        assert_frame_equal(pl.read_parquet(clean / table), pl.read_parquet(retry / table))

    report = tmp_path / "monthly.json"
    run("audit", tmp_path / "audited", 0, "--monthly-report", str(report))
    observed = msgspec.json.decode(report.read_bytes(), type=MonthlyReport)
    assert observed["pipeline"] == version("cnpj-data-pipeline")
