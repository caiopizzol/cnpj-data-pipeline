"""Prove the packaged entry point can resume an interrupted offline export."""

import os
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path
from threading import Event
from typing import TypedDict

import msgspec
import polars as pl
from polars.testing import assert_frame_equal

from parquet_writer import Manifest


class MonthlyReport(TypedDict):
    pipeline: str


def test_installed_cli_recovers_then_skips_complete_tables(
    tmp_path: Path, source_server: tuple[str, Event, list[str]]
) -> None:
    url, failure, downloads = source_server
    dist, venv = tmp_path / "dist", tmp_path / "venv"
    subprocess.run(["uv", "build", "--wheel", "--out-dir", str(dist)], check=True)
    wheel = next(dist.glob("*.whl"))
    subprocess.run(
        ["uv", "sync", "--frozen", "--no-dev", "--no-install-project", "--python", sys.executable],
        env={**os.environ, "UV_PROJECT_ENVIRONMENT": str(venv)},
        check=True,
    )
    subprocess.run(["uv", "pip", "install", "--python", venv / "bin/python", "--no-deps", wheel], check=True)

    def run(output: Path, status: int = 0, *options: str) -> None:
        result = subprocess.run(
            [venv / "bin/cnpj-pipeline", "--month", "2024-01", *options],
            cwd=tmp_path,
            env={
                "PATH": os.environ["PATH"],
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

    clean, retry = tmp_path / "clean", tmp_path / "retry"
    run(clean)
    failure.set()
    run(retry, 1)
    assert (retry / "empresas.parquet.partial").exists()
    assert not (retry / "empresas.parquet").exists()
    assert not (retry / "manifest.json").exists()
    failure.clear()
    downloads.clear()
    run(retry)
    assert sorted(downloads) == ["/2024-01/Empresas0.zip", "/2024-01/Empresas1.zip"]
    manifest = msgspec.json.decode((retry / "manifest.json").read_bytes(), type=Manifest)
    assert manifest["totals"]["rows"] == 3
    assert manifest["totals"]["files"] == 2
    assert not list(retry.glob("*.partial"))
    downloads.clear()
    run(retry)
    assert downloads == []
    skipped = msgspec.json.decode((retry / "manifest.json").read_bytes(), type=Manifest)
    assert skipped["tables"] == manifest["tables"]
    assert skipped["totals"] == manifest["totals"]
    for table in ("cnaes.parquet", "empresas.parquet"):
        assert_frame_equal(pl.read_parquet(clean / table), pl.read_parquet(retry / table))

    report = tmp_path / "monthly.json"
    run(tmp_path / "audited", 0, "--monthly-report", str(report))
    observed = msgspec.json.decode(report.read_bytes(), type=MonthlyReport)
    assert observed["pipeline"] == version("cnpj-data-pipeline")
