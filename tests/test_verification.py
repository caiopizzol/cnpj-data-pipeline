import os
import socket
import subprocess
import sys
from pathlib import Path

import msgspec


def test_missing_postgres_fails_instead_of_skipping_ingestion() -> None:
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "tests/integration/test_ingest.py"],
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
