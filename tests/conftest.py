"""Tiny local source shared by end-to-end pipeline tests."""

import os
import subprocess
from collections.abc import Iterator
from difflib import unified_diff
from http.server import BaseHTTPRequestHandler, HTTPServer
from io import BytesIO
from pathlib import Path
from threading import Event, Thread
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from tests.expect import Expect, archive_member


@pytest.fixture
def source_files() -> dict[str, dict[str, str]]:
    return {
        "Cnaes.zip": {"CNAECSV.csv": '"0111301";"Cultivo de café"\n'},
        "Empresas0.zip": {"0.EMPRECSV.csv": '"00000001";"Café Brasil";"2062";"49";"1.234,56";"01";""\n'},
        "Empresas1.zip": {"1.EMPRECSV.csv": '"00000002";"Ação Comércio";"2062";"49";"50,00";"03";""\n'},
    }


@pytest.fixture
def source_compression() -> int:
    """Tests recording archive hashes use ZIP_STORED to avoid differences between zlib versions."""
    return ZIP_DEFLATED


@pytest.fixture
def source_server(
    source_files: dict[str, dict[str, str]], source_compression: int
) -> Iterator[tuple[str, Event, list[str]]]:
    archives = {f"/2024-01/{filename}": members for filename, members in source_files.items()}

    fail_second_shard = Event()
    downloads: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def respond(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_PROPFIND(self) -> None:
            if self.path == "/":
                paths = ["/2024-01/"]
            else:
                assert self.path == "/2024-01/"
                paths = list(archives)
            responses = "".join(f"<d:response><d:href>{path}</d:href></d:response>" for path in paths)
            body = f'<d:multistatus xmlns:d="DAV:">{responses}</d:multistatus>'.encode()
            self.respond(207, body, "application/xml")

        def do_GET(self) -> None:
            downloads.append(self.path)
            if self.path == "/2024-01/Empresas1.zip" and fail_second_shard.is_set():
                self.send_error(503, "Second shard unavailable")
            else:
                buffer = BytesIO()
                with ZipFile(buffer, "w") as archive:
                    for member, csv in archives[self.path].items():
                        archive.writestr(
                            archive_member(member), csv.encode("iso-8859-1"), compress_type=source_compression
                        )
                self.respond(200, buffer.getvalue(), "application/zip")

        def log_message(self, format: str, *args: object) -> None:
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", fail_second_shard, downloads
        finally:
            server.shutdown()
            thread.join(timeout=5)


@pytest.fixture
def repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for name in subprocess.check_output(["git", "rev-parse", "--local-env-vars"], text=True).splitlines():
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    subprocess.run(["git", "init", "-q"], check=True)
    return tmp_path


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--record-expects", action="store_true", help="Write expected output locally for review")


@pytest.fixture(scope="session")
def expect(pytestconfig: pytest.Config) -> Expect:
    record = pytestconfig.getoption("record_expects") is True
    if record and os.environ.get("CI"):
        raise pytest.UsageError("Cannot record expected output in CI")
    directory = Path(__file__).parent / "expected"
    written: set[Path] = set()

    def compare(name: str, actual: str) -> None:
        path = directory / f"{name}.txt"
        if record and path not in written:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(actual, encoding="utf-8")
            written.add(path)
        if not path.is_file():
            pytest.fail(f"Missing {path.name}. Run locally with --record-expects and review the recording.")
        expected = path.read_text(encoding="utf-8")
        if actual != expected:
            diff = unified_diff(expected.splitlines(True), actual.splitlines(True), fromfile=path.name, tofile="actual")
            pytest.fail("".join(diff), pytrace=False)

    return compare
