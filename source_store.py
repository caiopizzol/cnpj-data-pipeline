"""Private, content-addressed copies of source ZIPs and logical CSV record locators."""

import gzip
import hashlib
import json
import os
import re
import stat
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile, mkdtemp
from threading import Lock
from types import TracebackType
from typing import Self

import polars as pl


def private_directory(root: Path, work: Path, parquet: Path | None, report: Path | None) -> None:
    """Do not let publication, cleanup, or report replacement touch retained sources."""
    source = root.resolve()
    for path in (work, parquet):
        if path and (source.is_relative_to(path.resolve()) or path.resolve().is_relative_to(source)):
            raise ValueError("Source directory must be separate from temporary and output directories")
    if report and report.resolve().is_relative_to(source):
        raise ValueError("Report path must be outside the source directory")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.geteuid():
        raise ValueError("Use a private source directory owned by the current user (mode 0700)")


class SourceStore:
    """One append-only attempt, including failed loads. ZIPs can be shared across attempts."""

    def __init__(self, root: Path, work: Path, release: str, output: str, version: str) -> None:
        self.root = root
        self.work = work
        self.directory = Path(mkdtemp(dir=root, prefix="run-"))
        self.lock = Lock()
        self.archives: dict[str, str] = {}
        self.members: dict[tuple[str, Path], str] = {}
        self.metadata = {"version": 1, "release": release, "output": output, "pipeline": version}
        self._publish("started")

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self._publish("failed" if exc_type else "completed")

    def _publish(self, status: str) -> None:
        with NamedTemporaryFile(mode="w", encoding="utf8", dir=self.directory, delete=False) as stream:
            json.dump(dict(self.metadata, status=status, archives=self.archives), stream, sort_keys=True)
        Path(stream.name).replace(self.directory / "manifest.json")

    def retain(self, name: str, path: Path) -> str:
        """Publish without overwriting a protected source, even after another invocation."""
        sha = hashlib.sha256()
        with NamedTemporaryFile(dir=self.root, delete=False) as output:
            pending = Path(output.name)
            try:
                with path.open("rb") as source:
                    while block := source.read(1024 * 1024):
                        sha.update(block)
                        output.write(block)
                output.flush()
                os.fsync(output.fileno())
                pending.chmod(0o400)
                digest = sha.hexdigest()
                target = self.root / f"{digest}.zip"
                try:
                    os.link(pending, target)
                except FileExistsError:
                    info = target.lstat()
                    if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o377 or info.st_uid != os.geteuid():
                        raise ValueError("Expected a private read-only regular source ZIP") from None
                    with target.open("rb") as existing:
                        if hashlib.file_digest(existing, "sha256").hexdigest() != digest:
                            raise ValueError("Retained source ZIP failed checksum verification") from None
            finally:
                pending.unlink(missing_ok=True)
        with self.lock:
            self.archives[name] = digest
            self._publish("started")
        return digest

    @contextmanager
    def duplicates(self) -> Generator[Callable[[str, int, int, str, str, int], None], None, None]:
        """Group and variant IDs are local to the table and attempt, independent of winner selection."""
        path = self.directory / "duplicate-keys.jsonl.gz"
        with gzip.open(path, "xt", encoding="utf8", compresslevel=1) as output:
            path.chmod(0o600)

            def emit(table: str, group: int, variant: int, archive: str, member: str, record: int) -> None:
                entry = {
                    "table": table,
                    "group": group,
                    "variant": variant,
                    "archive": archive,
                    "member": member,
                    "record": record,
                }
                output.write(json.dumps(entry, separators=(",", ":")) + "\n")

            yield emit

    def member_name(self, archive: str, path: Path) -> str:
        """ZIP lookups require the original name, including ./ or repeated separators."""
        return self.members.get((archive, path), path.relative_to(self.work).as_posix())

    @contextmanager
    def member(self, archive: str, path: Path) -> Generator[Callable[[int, str, pl.Series], None], None, None]:
        """Use 1-based logical CSV records including any header, never physical line numbers."""
        with (
            NamedTemporaryFile(dir=self.directory, prefix="member-", suffix=".jsonl.gz", delete=False) as stream,
            gzip.open(stream, "wt", encoding="utf8", compresslevel=1) as output,
        ):
            source = self.member_name(archive, path)
            output.write(json.dumps({"archive": archive, "member": source, "sha256": self.archives[archive]}) + "\n")

            def record(first: int, rule: str, mask: pl.Series) -> None:
                count = int(mask.sum())
                if not count:
                    return
                if count == len(mask):
                    event = {"rule": rule, "first": first, "last": first + count - 1}
                else:
                    event = {"rule": rule, "records": (mask.arg_true() + first).to_list()}
                output.write(json.dumps(event, separators=(",", ":")) + "\n")

            try:
                yield record
            except ValueError as exc:
                location = re.search(r", record (\d+)", str(exc))
                output.write(
                    json.dumps({"rejected": type(exc).__name__, "record": int(location[1]) if location else None})
                    + "\n"
                )
                raise
