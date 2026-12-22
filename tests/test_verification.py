import os
import socket
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree

import msgspec
import pytest


@pytest.mark.skipif(os.name != "posix", reason="Requires a POSIX shell and SIGTERM")
def test_interrupted_postgres_start_removes_the_container(tmp_path: Path) -> None:
    docker = tmp_path / "docker"
    docker.write_text(
        """#!/bin/sh
case "$1" in
    run) echo test-container; kill -TERM "$WRAPPER_PID" ;;
    rm) echo "$@" > "$CLEANUP" ;;
    *) exit 2 ;;
esac
"""
    )
    docker.chmod(0o700)
    cleanup = tmp_path / "cleanup"
    result = subprocess.run(
        ["/bin/sh", "-c", "export WRAPPER_PID=$$; exec /bin/sh scripts/with-postgres.sh true"],
        cwd=Path(__file__).resolve().parents[1],
        env={"PATH": str(tmp_path), "CLEANUP": str(cleanup)},
        timeout=10,
    )
    assert result.returncode != 0
    assert cleanup.read_text().strip() == "rm -fv test-container"


def test_missing_postgres_fails_instead_of_skipping_ingestion(tmp_path: Path) -> None:
    report = tmp_path / "check.xml"
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "tests/integration/test_ingest.py", f"--junitxml={report}"],
            cwd=Path(__file__).resolve().parents[1],
            env={
                **os.environ,
                "CNPJ_TEST_PG_PORT": str(msgspec.convert(reserved.getsockname(), type=tuple[str, int])[1]),
                "PGHOSTADDR": "127.0.0.1",
                "PYTEST_ADDOPTS": "",
            },
            capture_output=True,
            text=True,
            timeout=30,
        )
    assert result.returncode == 1
    assert "PostgreSQL required" in result.stdout + result.stderr
    errors = ElementTree.parse(report).findall(".//testcase/error")
    assert len(errors) == 1
    assert "PostgreSQL required" in errors[0].get("message", "")


@pytest.mark.skipif(os.name != "posix", reason="Requires a POSIX shell")
def test_disposable_postgres_ignores_inherited_connection_and_session_settings(tmp_path: Path) -> None:
    docker = tmp_path / "docker"
    docker.write_text(
        """#!/bin/sh
case "$1" in
    run) echo test-container ;;
    port) echo 127.0.0.1:54321 ;;
    exec|rm) exit 0 ;;
    *) exit 2 ;;
esac
"""
    )
    docker.chmod(0o700)
    inherited = {
        "PGSSLMODE": "require",
        "PGOPTIONS": "-c search_path=pg_catalog",
        "PGSERVICE": "other",
        "PGHOSTADDR": "192.0.2.1",
        "PGCLIENTENCODING": "LATIN1",
        "PGTARGETSESSIONATTRS": "read-only",
        "PGREQUIREAUTH": "cert",
        "PGCONNECT_TIMEOUT": "invalid",
    }
    result = subprocess.run(
        ["/bin/sh", "scripts/with-postgres.sh", "env"],
        cwd=Path(__file__).resolve().parents[1],
        env={**inherited, "PATH": f"{tmp_path}:{os.defpath}", "CNPJ_TEST_PG_PORT": "1", "OTHER": "kept"},
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    child = dict(entry.split("=", 1) for entry in result.stdout.splitlines())
    assert not inherited.keys() & child.keys()
    assert child["CNPJ_TEST_PG_PORT"] == "54321"
    assert child["CNPJ_TEST_PG_CONTAINER"] == "test-container"
    assert child["OTHER"] == "kept"
