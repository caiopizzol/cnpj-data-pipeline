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
    assert cleanup.read_text().strip() == "rm -f test-container"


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
