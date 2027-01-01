#!/usr/bin/env python3
"""
CNPJ Data Pipeline - Download and process Brazilian company data from Receita Federal.

Usage:
    python main.py                    # Process latest month once
    python main.py --list             # List available months
    python main.py --month 2024-11    # Process specific month
    python main.py --month 2024-11 --force   # Force PostgreSQL re-processing
    python main.py --ecf              # Process ECF tax regime files
    python main.py --ecf --list       # List available ECF files
    docker compose up                 # Run once with Docker
"""

import argparse
import calendar
import hashlib
import json
import logging
import re
import shlex
import subprocess
import sys
from collections import Counter
from collections.abc import Callable, Generator, Iterable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import date
from functools import partial
from itertools import zip_longest
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from typing import TYPE_CHECKING, TextIO

from tqdm import tqdm

from config import Config, ParquetOutput, PostgresOutput
from downloader import Downloader, RemoteFile
from file_types import ECF_ZIP_PREFIXES, FILE_MAPPINGS, OUTPUT_COLUMNS, REFERENCE_FILES, get_zip_file_type
from file_types import get_file_priority as get_file_priority
from file_types import group_files_by_dependency as group_files_by_dependency
from processor import process_file
from source_store import SourceStore, private_directory

if TYPE_CHECKING:
    import polars as pl

    from database import Database, Load
    from monthly_keys import MonthlyKeys
    from parquet_writer import ParquetWriter


logger = logging.getLogger(__name__)

ECF_DIRECTORY = "regimes-tributarios"
ECF_FILE_TYPE = "REGIMETRIBUTARIOCSV"
ECF_MANIFEST_FILENAME = "manifest-ecf.json"


def ecf_tracking_directory(remote_files: list[RemoteFile]) -> str:
    """Include every filename even when the server omits version metadata."""
    versions = sorted((rf.name, rf.version_token) for rf in remote_files)
    payload = json.dumps(versions, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(b"snapshot-v1:" + payload).hexdigest()[:12]
    return f"{ECF_DIRECTORY}@{digest}"


def _should_refresh_ecf_table(parquet: "ParquetWriter", table: str, force: bool) -> bool:
    """Return True when an existing ECF Parquet table should be refreshed in place."""
    if force:
        return True
    stored = parquet.table_provenance(table)
    stored_source = stored.get("cnpj.sourceMonth", "")
    expected_source = parquet.provenance["cnpj.sourceMonth"]
    return (
        bool(expected_source)
        and stored_source != expected_source
        and (stored_source == ECF_DIRECTORY or stored_source.startswith(f"{ECF_DIRECTORY}@"))
    )


class Arguments(argparse.Namespace):
    list: bool
    month: str | None
    force: bool
    accept_layout_change: bool
    ecf: bool
    ecf_report: Path | None
    monthly_report: Path | None
    source_dir: Path | None


def parse_args() -> Arguments:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(description="CNPJ Data Pipeline - Download and process Brazilian company data")
    parser.add_argument(
        "--list",
        "-l",
        action="store_true",
        help="List available months or ECF files without processing",
    )
    parser.add_argument("--month", "-m", type=str, help="Specific month to process (format: YYYY-MM, e.g., 2024-11)")
    parser.add_argument(
        "--force",
        "-f",
        action="store_true",
        help="Force re-processing even if already processed (PostgreSQL, and ECF Parquet refresh)",
    )
    parser.add_argument(
        "--accept-layout-change",
        action="store_true",
        help="Allow missing monthly archives after independently verifying a changed source layout",
    )
    parser.add_argument(
        "--ecf",
        action="store_true",
        help="Process ECF tax regime files instead of monthly cadastral files",
    )
    parser.add_argument(
        "--ecf-report",
        type=Path,
        metavar="PATH",
        help="Write a JSON report for this PostgreSQL --ecf run",
    )
    parser.add_argument(
        "--monthly-report",
        type=Path,
        metavar="PATH",
        help="Audit this monthly run including cross-file duplicates (uses temporary disk space)",
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        metavar="PATH",
        help="Retain original ZIPs and logical record locators in a private directory (0700)",
    )
    return parser.parse_args(namespace=Arguments())


@dataclass(frozen=True)
class SourceArchive:
    filename: str
    first: Path
    remaining: tuple[Path, ...]

    @classmethod
    def from_paths(cls, filename: str, paths: list[Path]) -> "SourceArchive":
        if not paths:
            raise ValueError(f"No recognized source files in {filename}")
        return cls(filename, paths[0], tuple(paths[1:]))

    @property
    def paths(self) -> tuple[Path, ...]:
        return (self.first, *self.remaining)


class InputRun:
    """Collect source evidence only for files actually processed by this invocation."""

    def __init__(self, month: str | None, keys: "MonthlyKeys | None", sources: SourceStore | None = None) -> None:
        self.cutoff = None
        if month:
            first = date.fromisoformat(month + "-01")
            self.cutoff = first.replace(day=calendar.monthrange(first.year, first.month)[1])
        self.versions: dict[str, str] = {}
        self.sources = sources
        self.keys = keys
        self.members: dict[str, dict[str, object]] = {}
        self.lock = Lock()

    def batches(
        self, archive: str, path: Path, cfg: PostgresOutput | ParquetOutput, ecf_years: Counter[str] | None = None
    ) -> Generator[tuple["pl.DataFrame", str, list[str]], None, None]:
        changes: Counter[str] | None = Counter() if self.keys and self.cutoff else None
        member = self.sources.member_name(archive, path) if self.sources else path.name
        filing_keys = (
            partial(self.keys.observe, "regimes_tributarios", archive=archive, member=member)
            if self.keys and self.cutoff is None
            else None
        )
        count = 0
        typed = isinstance(cfg, ParquetOutput) and cfg.parquet_typed_output
        with self.sources.member(archive, path) if self.sources else nullcontext(None) as trace:
            for batch, table, columns in process_file(
                path,
                cfg.batch_size,
                typed=typed,
                as_of=self.cutoff,
                changes=changes,
                trace=trace,
                ecf_years=ecf_years,
                filing_keys=filing_keys,
            ):
                if self.keys and self.cutoff:
                    self.keys.observe(table, batch, count + 1, archive=archive, member=member)
                    count += len(batch)
                yield batch, table, columns
        if self.keys and self.cutoff:
            with self.lock:
                members = self.members.setdefault(archive, {})
                members[path.name] = {"rows": count, "changes": changes}

    def finish(
        self, report: dict[str, object] | None, hashes: dict[str, str], files: list[str], *, published: bool = False
    ) -> None:
        counts = self.keys.summary() if self.keys else {}
        if report is None:
            return
        report.update(
            status="loaded" if self.members or published else "unchanged",
            archives={name: {"sha256": hashes[name], "members": members} for name, members in self.members.items()},
            skipped=sorted(name for name in files if name not in self.members and get_zip_file_type(name) is not None),
            keys=counts,
        )


def pg_worker(
    zip_filename: str,
    directory: str,
    downloader: Downloader,
    cfg: PostgresOutput,
    tracking_directory: str | None = None,
    monthly: InputRun | None = None,
    stage_table: str | None = None,
    earlier_writes: Sequence[Future[None]] = (),
) -> None:
    """Worker: download, process, and load one file to PostgreSQL."""
    from database import Database

    state_directory = directory if tracking_directory is None else tracking_directory
    db = Database(cfg.database_url, retry_attempts=cfg.retry_attempts)
    try:
        for write in earlier_writes:
            if write.done():
                write.result()
        paths = downloader.download_file(directory, zip_filename)
        for write in earlier_writes:
            write.result()
        load_postgres_archive(
            SourceArchive.from_paths(zip_filename, paths),
            state_directory,
            db,
            cfg,
            monthly=monthly,
            stage_table=stage_table,
        )
    except Exception as e:
        logger.error(f"Error processing {zip_filename}: {e}")
        raise
    finally:
        db.disconnect()


def parquet_worker(
    zip_filename: str,
    directory: str,
    downloader: Downloader,
    parquet: "ParquetWriter",
    cfg: ParquetOutput,
    monthly: InputRun | None = None,
) -> None:
    """Worker: download, process, and write one file to Parquet."""
    try:
        write_parquet_archive(zip_filename, downloader.download_file(directory, zip_filename), parquet, cfg, monthly)
    except Exception as exc:
        logger.error("Error processing %s: %s", zip_filename, exc)
        raise


def write_parquet_archive(
    filename: str,
    paths: Iterable[Path],
    parquet: "ParquetWriter",
    cfg: ParquetOutput,
    monthly: InputRun | None = None,
) -> None:
    count = 0
    for csv_path in paths:
        count += 1
        try:
            write_parquet_csv(csv_path, parquet, cfg, filename, monthly)
        except Exception as e:
            logger.error(f"Error: {csv_path.name}: {e}")
            raise
    if not count:
        raise ValueError(f"No recognized source files in {filename}")


def load_postgres_archive(
    archive: SourceArchive,
    directory: str,
    db: "Database",
    cfg: PostgresOutput,
    progress: Callable[[int], None] | None = None,
    monthly: InputRun | None = None,
    stage_table: str | None = None,
) -> None:
    """Load every member. Staged archives count as processed only when their table is published."""
    loader = db.staged_archive(stage_table, directory, archive.filename) if stage_table else nullcontext(db.bulk_upsert)
    with loader as load:
        for path in archive.paths:
            load_postgres_csv(path, load, cfg, archive.filename, monthly or InputRun(directory, None), progress)
    if stage_table is None:
        if monthly and archive.filename in monthly.versions:
            db.mark_processed(directory, archive.filename, monthly.versions[archive.filename])
        else:
            db.mark_processed(directory, archive.filename)
    if not cfg.keep_files:
        for path in archive.paths:
            path.unlink(missing_ok=True)


def load_postgres_csv(
    csv_path: Path,
    load: "Load",
    cfg: PostgresOutput,
    filename: str,
    monthly: InputRun,
    progress: Callable[[int], None] | None = None,
) -> None:
    rows = 0
    for batch, table_name, columns in monthly.batches(filename, csv_path, cfg):
        load(batch, table_name, columns)
        rows += len(batch)
        if progress is not None:
            progress(rows)

    if rows == 0:
        raise ValueError(f"Empty source: {csv_path.name}")

    logger.info(f"  {csv_path.name}: {rows:,} rows")


def write_parquet_csv(
    csv_path: Path, parquet: "ParquetWriter", cfg: ParquetOutput, filename: str, monthly: InputRun | None
) -> None:
    rows = 0
    batches = (
        monthly.batches(filename, csv_path, cfg)
        if monthly
        else process_file(csv_path, cfg.batch_size, typed=cfg.parquet_typed_output)
    )
    for batch, table_name, _columns in batches:
        parquet.write_batch(batch, table_name)
        rows += len(batch)
        if rows % 1_000_000 == 0:
            logger.info(f"  {csv_path.name}: {rows:,} rows")

    if rows == 0:
        raise ValueError(f"Empty source: {csv_path.name}")

    logger.info(f"  {csv_path.name}: {rows:,} rows")

    if csv_path.exists() and not cfg.keep_files:
        csv_path.unlink()


def wait_for_workers(
    futures: dict[Future[None], str], failure_message: str, done: Callable[[str], None] | None = None
) -> None:
    failed = False
    with tqdm(total=len(futures), desc="Processing", unit="file") as pbar:
        for future in as_completed(futures):
            pbar.set_postfix_str(futures[future][:30])
            try:
                future.result()
            except Exception:
                failed = True
            else:
                if done is not None:
                    done(futures[future])
            pbar.update(1)
    if failed:
        raise RuntimeError(failure_message)


def run_post_file_command(path: Path, command: list[str]) -> None:
    """Run an idempotent hook; resuming an export can repeat it."""
    if command:
        logger.info(f"  Running post-file command for {path.name}")
        subprocess.run([*command, str(path)], check=True)


def run_parquet(
    pending_files: list[str],
    directory: str,
    downloader: Downloader,
    parquet: "ParquetWriter",
    config: ParquetOutput,
    *,
    monthly: InputRun | None = None,
    is_ecf: bool = False,
    force: bool = False,
) -> None:
    command = shlex.split(config.post_file_command)
    output_dir = Path(config.parquet_output_dir)
    existing_tables: set[str] = set()
    sources: dict[str, dict[str, str]] = {}
    versions = dict(downloader.listed_versions(directory))
    for filename in pending_files:
        if kind := get_zip_file_type(filename):
            archives = sources.setdefault(FILE_MAPPINGS[kind], {})
            if filename in archives:
                raise ValueError(f"Duplicate archive in listing: {filename}")
            archives[filename] = versions.get(filename, "")

    if not sources:
        raise ValueError("No recognized archives in listing")
    if not is_ecf:
        for kind, table in FILE_MAPPINGS.items():
            if kind != ECF_FILE_TYPE and table not in sources and (output_dir / f"{table}.parquet").exists():
                raise ValueError(
                    f"Incomplete listing: no archives for {table}.parquet. "
                    "Retry when the listing is complete. If the source changed, use a fresh output directory."
                )

    for table, archives in sources.items():
        if not is_ecf:
            parquet.set_sources(table, archives)
        if not (output_dir / f"{table}.parquet").exists():
            continue
        if is_ecf and _should_refresh_ecf_table(parquet, table, force):
            logger.info(f"Refreshing {table}.parquet (ECF source updated or --force requested)")
        elif parquet.include_existing_table(table):
            existing_tables.add(table)
        else:
            logger.info(f"Refreshing {table}.parquet (monthly archives changed or unknown)")

    for table in sorted(existing_tables):
        run_post_file_command(output_dir / f"{table}.parquet", command)

    file_groups = group_files_by_dependency(pending_files)
    workers = config.process_workers

    for group_files in file_groups:
        if not group_files:
            continue

        files_to_process: list[str] = []
        tables_in_group: set[str] = set()
        skipped_tables: set[str] = set()
        for f in group_files:
            ft = get_zip_file_type(f)
            if not ft or ft not in FILE_MAPPINGS:
                continue
            table_name = FILE_MAPPINGS[ft]
            if table_name in existing_tables:
                if table_name not in skipped_tables:
                    logger.info(f"Skipping {table_name} (already exported)")
                    skipped_tables.add(table_name)
                continue
            files_to_process.append(f)
            tables_in_group.add(table_name)

        if not files_to_process:
            continue

        logger.info(f"Processing {len(files_to_process)} files ({', '.join(sorted(tables_in_group))})...")

        if workers > 1:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = {
                    executor.submit(parquet_worker, f, directory, downloader, parquet, config, monthly): f
                    for f in files_to_process
                }
                wait_for_workers(futures, "One or more workers failed, aborting to prevent incomplete export")
        else:
            for zip_filename in files_to_process:
                with closing(downloader.download_files(directory, [zip_filename])) as csv_files:
                    write_parquet_archive(zip_filename, (path for path, _ in csv_files), parquet, config, monthly)

        for table_name in tables_in_group:
            parquet_path = parquet.flush_table(table_name)
            if parquet_path:
                logger.info(f"  {table_name}: flushed → {parquet_path.name}")
                run_post_file_command(parquet_path, command)


@contextmanager
def run_report(path: Path | None, lock_path: Path) -> Generator[dict[str, object] | None]:
    """Replace the report atomically only after the transaction and cleanup succeed."""
    if path is None:
        yield None
        return
    if path.exists() and path.samefile(lock_path):
        logger.error("Report cannot replace the active TEMP_DIR lock")
        sys.exit(1)
    path.unlink(missing_ok=True)
    report: dict[str, object] = {"version": 1}
    output = NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
    pending = Path(output.name)
    try:
        with output:
            yield report
            json.dump(report, output, sort_keys=True)
        pending.replace(path)
    finally:
        pending.unlink(missing_ok=True)


def run_ecf_postgres(
    files: list[str],
    directory: str,
    downloader: Downloader,
    db: "Database",
    config: PostgresOutput,
    inputs: InputRun,
    report: dict[str, object] | None = None,
) -> None:
    hashes: dict[str, str] = {}
    if report is not None:
        downloader.archive_sha256 = hashes
    copy_lock = Lock()

    def stage_archive(archive: SourceArchive) -> dict[str, object]:
        members: dict[str, object] = {}
        for path in archive.paths:
            years: Counter[str] | None = Counter() if report is not None else None
            rows = 0
            for batch, _, columns in inputs.batches(archive.filename, path, config, years):
                with copy_lock:
                    db.stage_ecf_batch(batch, columns)
                rows += len(batch)
            if not rows:
                raise ValueError(f"Empty source: {path.name}")
            if years is not None:
                members[path.name] = {"years": years, "staged_rows": rows}
            logger.info(f"  {path.name}: {rows:,} rows")
            if not config.keep_files:
                path.unlink(missing_ok=True)
        return members

    evidence: dict[str, object] = {}
    with (
        db.ecf_snapshot(
            ECF_DIRECTORY, directory, files, replace=config.loading_strategy == "replace", report=report is not None
        ) as totals,
        closing(downloader.download_archives("", files)) as archives,
        ThreadPoolExecutor(max_workers=config.process_workers) as executor,
    ):
        staged = {
            executor.submit(stage_archive, SourceArchive.from_paths(name, paths)): name for paths, name in archives
        }
        for future, name in staged.items():
            members = future.result()
            if report is not None:
                evidence[name] = {"sha256": hashes[name], "members": members}
        if sorted(staged.values()) != sorted(files):
            raise ValueError("Incomplete ECF download")
        if inputs.keys:
            inputs.keys.summary()
    if report is not None:
        report.update(status="loaded", release=directory, archives=evidence, **totals)


class Replacement:
    """Stage every pending archive of a table, then publish them together."""

    def __init__(
        self,
        db: "Database",
        directory: str,
        kind: str,
        archives: list[str],
        obsolete: list[str],
        versions: dict[str, str],
        track_versions: bool,
    ) -> None:
        self.db = db
        self.directory = directory
        self.table = FILE_MAPPINGS[kind]
        self.columns = OUTPUT_COLUMNS[kind]
        self.archives = archives
        self.obsolete = obsolete
        self.versions = versions if track_versions else None
        self.stage_directory = directory
        if versions and any(versions[name] for name in archives):
            inventory = sorted((name, versions[name]) for name in archives)
            payload = json.dumps([directory, inventory], separators=(",", ":")).encode()
            self.stage_directory = hashlib.sha256(payload).hexdigest()[:20]
        self.missing: set[str] = set()

    def prepare(self, *, discard: bool) -> None:
        self.missing = set(self.archives) - self.db.prepare_stage(self.table, self.stage_directory, discard=discard)

    def staged(self, archive: str) -> None:
        self.missing.discard(archive)
        self.publish_if_complete()

    def publish_if_complete(self) -> None:
        """Reconnect first. While workers stage on their own connections, this one can sit idle for hours."""
        if not self.missing:
            logger.info(f"Publishing {self.table}; readers wait until it finishes")
            self.db.disconnect()
            self.db.publish_stage(
                self.table,
                self.directory,
                self.columns,
                self.archives,
                self.obsolete,
                stage_directory=self.stage_directory,
                versions=self.versions,
            )


def validate_monthly_listing(
    files: list[str], directory: str, *, official: bool, previous: set[str], loaded: set[str], accept_change: bool
) -> None:
    """Check the official inventory on first use and guard custom mirrors against shrinking listings.

    A month can add one-off corrections such as Socios0-RF0819000032530.zip, so other months need not list them.
    """
    listed = {name for name in files if get_zip_file_type(name)}
    if not listed:
        raise ValueError("No recognized monthly archives in listing")
    if len(files) != len(set(files)):
        raise ValueError("Duplicate archive in monthly listing")
    if accept_change:
        return

    recurring = {name for name in previous if not re.search(r"-RF\d+\.zip$", name, re.IGNORECASE)}
    expected = {name for name in recurring | loaded if get_zip_file_type(name)}
    if official:
        expected.update(REFERENCE_FILES)
        expected.add("Simples.zip")
        expected.update(f"{family}{i}.zip" for family in ("Empresas", "Estabelecimentos", "Socios") for i in range(10))
    if missing := expected - listed:
        message = "missing monthly archives"
        if missing & loaded:
            message = f"missing archives already loaded for {directory}"
        raise ValueError(
            f"Incomplete listing, {message}: {', '.join(sorted(missing))}. "
            "Retry when complete. Use --accept-layout-change only after verifying the new inventory."
        )


def plan_replacements(
    db: "Database",
    directory: str,
    files: list[str],
    previous: set[str],
    loaded: set[str],
    changed: set[str],
    versions: dict[str, str],
    *,
    track_versions: bool,
    force: bool,
) -> tuple[set[str], list[Replacement]]:
    """A changed source or mixed-month history requires publishing the whole table together."""
    archives: dict[str, list[str]] = {}
    for name in files:
        if kind := get_zip_file_type(name):
            archives.setdefault(kind, []).append(name)

    completed: set[str] = set()
    replacements: list[Replacement] = []
    conflicting: list[str] = []
    for kind, names in archives.items():
        prior = [name for name in previous if get_zip_file_type(name) == kind]
        current = {name for name in loaded if get_zip_file_type(name) == kind}
        if not force and not prior and current == set(names) and not current.intersection(changed):
            completed.update(current)
            continue
        if prior:
            conflicting.extend(current)
        replacements.append(Replacement(db, directory, kind, names, prior + list(current), versions, track_versions))
    for replacement in replacements:
        replacement.prepare(discard=force)
    if force:
        db.clear_processed_files(directory, keep=conflicting)
    return completed, replacements


def upsert_prefix(files: list[str], loaded: set[str]) -> set[str]:
    """Replay later shards of the same table whenever an earlier write is pending."""
    completed = loaded.copy()
    pending: set[str] = set()
    for name in sorted(files):
        if kind := get_zip_file_type(name):
            if name not in loaded:
                pending.add(kind)
            if kind in pending:
                completed.discard(name)
    return completed


def alternate_tables(files: list[str]) -> list[str]:
    """Keep each table's order but spread tables out, so workers do not all wait for the same one."""
    tables: dict[str | None, list[str]] = {}
    for name in files:
        tables.setdefault(get_zip_file_type(name), []).append(name)
    return [name for names in zip_longest(*tables.values()) for name in names if name is not None]


def run_postgres(
    pending_files: list[str],
    directory: str,
    downloader: Downloader,
    db: "Database",
    config: PostgresOutput,
    tracking_directory: str | None = None,
    monthly: InputRun | None = None,
    replacements: Sequence[Replacement] = (),
) -> None:
    state_directory = directory if tracking_directory is None else tracking_directory
    targets = {name: replacement for replacement in replacements for name in replacement.archives}
    for replacement in replacements:
        replacement.publish_if_complete()
    waiting = [name for name in pending_files if name not in targets or name in targets[name].missing]
    workers = config.process_workers

    def loaded(name: str) -> None:
        if name in targets:
            targets[name].staged(name)

    for group_files in group_files_by_dependency(sorted(waiting)):
        if not group_files:
            continue

        if workers > 1:
            logger.info(f"Processing {len(group_files)} files with {workers} workers...")
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures: dict[Future[None], str] = {}
                writes: dict[str, list[Future[None]]] = {}
                for name in group_files if targets else alternate_tables(group_files):
                    kind = get_zip_file_type(name)
                    future = executor.submit(
                        pg_worker,
                        name,
                        directory,
                        downloader,
                        config,
                        tracking_directory=targets[name].stage_directory if name in targets else state_directory,
                        monthly=monthly,
                        stage_table=targets[name].table if name in targets else None,
                        earlier_writes=tuple(writes.get(kind, ())) if kind else (),
                    )
                    if kind and name not in targets:
                        writes.setdefault(kind, []).append(future)
                    futures[future] = name
                wait_for_workers(futures, "One or more workers failed, aborting to prevent data corruption", loaded)
        else:
            file_iterator = downloader.download_archives(
                directory, group_files, ordered=any(name not in targets for name in group_files)
            )
            with (
                closing(file_iterator),
                tqdm(file_iterator, total=len(group_files), desc="Processing", unit="file") as pbar,
            ):
                for paths, zip_filename in pbar:
                    pbar.set_postfix_str(zip_filename[:30])
                    try:
                        load_postgres_archive(
                            SourceArchive.from_paths(zip_filename, paths),
                            targets[zip_filename].stage_directory if zip_filename in targets else state_directory,
                            db,
                            config,
                            lambda rows: pbar.set_postfix_str(f"{zip_filename[:20]} {rows:,} rows"),
                            monthly=monthly,
                            stage_table=targets[zip_filename].table if zip_filename in targets else None,
                        )
                        loaded(zip_filename)

                    except Exception as e:
                        logger.error(f"Error: {zip_filename}: {e}")
                        raise


def _try_lock(lock_file: TextIO) -> bool:
    """Return False only when another process holds the lock; other lock failures propagate."""
    if sys.platform == "win32":
        import msvcrt

        try:
            msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
        except PermissionError:
            return False
    else:
        import fcntl

        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
    return True


@contextmanager
def run_lock(temp_dir: str) -> Generator[Path]:
    """Lock TEMP_DIR for one run; runs sharing it would delete and append to each other's downloads.

    The OS releases the lock when the file closes or the process exits, including when it is killed.
    """
    Path(temp_dir).mkdir(parents=True, exist_ok=True)
    lock_path = Path(temp_dir) / ".pipeline.lock"
    with open(lock_path, "a") as lock_file:
        if not _try_lock(lock_file):
            logger.error(f"Another run is using TEMP_DIR {temp_dir}; exiting.")
            sys.exit(1)
        yield lock_path


def main(cfg: Config | None = None) -> None:
    """Main pipeline entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    args = parse_args()
    config = cfg if cfg is not None else Config.from_env()
    is_ecf = args.ecf is True

    if is_ecf and args.month:
        logger.error("--month cannot be used with --ecf (ECF files are not organized by month)")
        sys.exit(1)

    report_path = args.ecf_report if isinstance(args.ecf_report, Path) else None
    if report_path is not None and (not is_ecf or args.list or config.output_format != "postgres"):
        logger.error("--ecf-report requires --ecf with PostgreSQL and cannot be used with --list")
        sys.exit(1)

    monthly_path = args.monthly_report if isinstance(args.monthly_report, Path) else None
    if monthly_path is not None and config.output_format == "parquet":
        destination = Path(config.parquet_output_dir).resolve()
        if monthly_path.parent.resolve() == destination and (
            monthly_path.name in {"manifest.json", "manifest-ecf.json"}
            or monthly_path.name.endswith((".parquet", ".partial"))
        ):
            logger.error("Monthly report path conflicts with Parquet output")
            sys.exit(1)
    if monthly_path is not None and (is_ecf or args.list):
        logger.error("--monthly-report requires a monthly load")
        sys.exit(1)

    source_dir = args.source_dir if isinstance(args.source_dir, Path) else None
    if source_dir is not None:
        if args.list:
            logger.error("--source-dir requires an ingestion run")
            sys.exit(1)
        destination = Path(config.parquet_output_dir) if config.output_format == "parquet" else None
        try:
            private_directory(source_dir, Path(config.temp_dir), destination, report_path or monthly_path)
        except (OSError, ValueError) as exc:
            logger.error("%s", exc)
            sys.exit(1)

    if args.list:
        if is_ecf:
            available_ecf = sorted(
                name
                for name in Downloader(config, share_token=config.ecf_share_token).get_directory_files("")
                if get_zip_file_type(name) == ECF_FILE_TYPE
            )
            sys.stdout.write("Available ECF files:\n")
            for filename in available_ecf:
                sys.stdout.write(f"  {filename}\n")
        else:
            available = Downloader(config).get_available_directories()
            sys.stdout.write("Available months:\n")
            for month in available:
                sys.stdout.write(f"  {month}\n")
        return

    with (
        run_lock(config.temp_dir) as lock_path,
        run_report(report_path or monthly_path, lock_path) as report,
        ExitStack() as stack,
    ):
        is_force = args.force is True
        downloader = (
            Downloader(config, share_token=config.ecf_share_token, force_download=is_force)
            if is_ecf
            else Downloader(config, force_download=is_force and config.output_format == "postgres")
        )
        try:
            output = config.destination()
        except ValueError as exc:
            logger.error("%s", exc)
            sys.exit(1)

        db = None
        parquet = None

        if isinstance(output, PostgresOutput):
            from database import Database

            db = Database(output.database_url, retry_attempts=output.retry_attempts)
            db.ensure_schema(include_ecf=is_ecf)

        hashes: dict[str, str] = {}
        try:
            if is_ecf:
                remote_directory = ""
                remote_entries = downloader.get_directory_file_metadata(remote_directory)
                supported_entries = [
                    entry for entry in remote_entries if get_zip_file_type(entry.name) == ECF_FILE_TYPE
                ]
                unsupported = [entry.name for entry in remote_entries if get_zip_file_type(entry.name) != ECF_FILE_TYPE]
                all_files = [entry.name for entry in supported_entries]
                tracking_directory = ecf_tracking_directory(supported_entries)
            else:
                if args.month:
                    available = downloader.get_available_directories()
                    if args.month not in available:
                        logger.error(f"Month {args.month} not available. Use --list to see options.")
                        sys.exit(1)
                    remote_directory = args.month
                else:
                    remote_directory = downloader.get_latest_directory()
                tracking_directory = remote_directory
                all_files = [
                    name
                    for name in downloader.get_directory_files(remote_directory)
                    if get_zip_file_type(name) != ECF_FILE_TYPE
                ]
                unsupported = [name for name in all_files if get_zip_file_type(name) is None]
            sources = None
            if source_dir is not None or report is not None:
                from parquet_writer import read_pipeline_version

                if len(set(all_files)) != len(all_files):
                    raise ValueError(f"Duplicate archive in {'ECF' if is_ecf else 'monthly'} listing")
                downloader.archive_sha256 = hashes
                version = read_pipeline_version()
                if source_dir:
                    sources = stack.enter_context(
                        SourceStore(source_dir, downloader.temp_path, tracking_directory, config.output_format, version)
                    )
                    downloader.retain_archive = sources.retain
                    downloader.retained_members = sources.members
                if not is_ecf and report is not None:
                    report.update(
                        month=remote_directory,
                        output=config.output_format,
                        pipeline=version,
                        unsupported=sorted(unsupported),
                    )
            keys = None
            if sources or monthly_path:
                from monthly_keys import MonthlyKeys

                emit = stack.enter_context(sources.duplicates()) if sources else None
                keys = stack.enter_context(MonthlyKeys(emit, ecf=is_ecf))
            inputs = InputRun(None if is_ecf else remote_directory, keys, sources)
            if report is not None and inputs.cutoff:
                report["as_of"] = inputs.cutoff.isoformat()

            if unsupported:
                logger.warning("Skipping unsupported source files: %s", ", ".join(unsupported))
            if is_ecf:
                missing = [
                    prefix
                    for prefix in ECF_ZIP_PREFIXES
                    if not any(name.upper().startswith(prefix) for name in all_files)
                ]
                if missing:
                    raise ValueError(f"Incomplete ECF listing, missing archives: {', '.join(missing)}")
                if db and isinstance(output, PostgresOutput):
                    if not is_force and db.get_processed_files(tracking_directory) == set(all_files):
                        if report is not None:
                            report.update(status="unchanged", release=tracking_directory)
                        logger.info("All files already processed!")
                        return
                    run_ecf_postgres(all_files, tracking_directory, downloader, db, output, inputs, report)
                    logger.info("Done!")
                    return

            if isinstance(output, ParquetOutput):
                from parquet_writer import ParquetWriter

                parquet = ParquetWriter(
                    output.parquet_output_dir, source_month=tracking_directory, typed=output.parquet_typed_output
                )
                logger.info(f"Parquet mode: output to {output.parquet_output_dir}")

            replacements: list[Replacement] = []
            recorded = db.monthly_versions(tracking_directory) if db and not is_ecf else None
            previous = set(db.other_month_files(tracking_directory)) if db else set[str]()
            loaded = set(db.get_processed_files(tracking_directory)) if db else set[str]()
            if not is_ecf:
                validate_monthly_listing(
                    all_files,
                    tracking_directory,
                    official=config.base_url.rstrip("/") == Config.base_url,
                    previous=previous,
                    loaded=loaded,
                    accept_change=args.accept_layout_change is True,
                )
            if db and isinstance(output, PostgresOutput) and not is_ecf:
                if is_force:
                    logger.info(f"Force mode: reprocessing files for {tracking_directory}")
                listed = dict(downloader.listed_versions(remote_directory))
                versions = {name: listed.get(name, "") for name in all_files}
                changed = {
                    name for name, token in (recorded or {}).items() if name in versions and versions[name] != token
                }
                if recorded is not None:
                    inputs.versions = versions
                if output.loading_strategy == "replace":
                    processed, replacements = plan_replacements(
                        db,
                        tracking_directory,
                        all_files,
                        previous,
                        loaded,
                        changed,
                        versions,
                        track_versions=recorded is not None,
                        force=is_force,
                    )
                else:
                    processed = set[str]() if is_force else upsert_prefix(all_files, loaded - changed)
                    pending_tables = {get_zip_file_type(name) for name in set(all_files) - processed} - {None}
                    if mixed := pending_tables & {get_zip_file_type(name) for name in previous}:
                        retained = "Upsert retains rows removed from the new month, including former partners."
                        if config.require_strategy_choice and mixed - {get_zip_file_type(name) for name in loaded}:
                            raise ValueError(
                                f"LOADING_STRATEGY is not set and another month is already loaded. {retained} "
                                "Set LOADING_STRATEGY=replace for a current snapshot or LOADING_STRATEGY=upsert "
                                "to keep removed rows."
                            )
                        logger.warning("%s Set LOADING_STRATEGY=replace for a current snapshot.", retained)
                    if is_force:
                        db.clear_processed_files(tracking_directory)
                    elif processed != loaded:
                        db.clear_processed_files(tracking_directory, keep=sorted(processed))
                pending_files = [f for f in all_files if f not in processed]
            else:
                pending_files = list(all_files)

            if not pending_files and parquet is None:
                inputs.finish(report, hashes, all_files)
                logger.info("All files already processed!")
                return

            logger.info(f"Processing {len(pending_files)} files from {tracking_directory}")

            pending_files.sort(key=get_file_priority)

            if parquet is not None and isinstance(output, ParquetOutput):
                run_parquet(
                    pending_files,
                    remote_directory,
                    downloader,
                    parquet,
                    output,
                    is_ecf=is_ecf,
                    monthly=inputs,
                    force=is_force,
                )
                parquet.close()
                manifest_filename = ECF_MANIFEST_FILENAME if is_ecf else "manifest.json"
                manifest = parquet.write_manifest(source_month=tracking_directory, filename=manifest_filename)
                total_rows = manifest["totals"]["rows"]
                total_size = manifest["totals"]["sizeBytes"] / 1024 / 1024 / 1024
                logger.info(f"Parquet export complete: {total_rows:,} rows, {total_size:.2f} GB")

            elif db is not None and isinstance(output, PostgresOutput):
                run_postgres(
                    pending_files,
                    remote_directory,
                    downloader,
                    db,
                    output,
                    tracking_directory=tracking_directory,
                    monthly=inputs,
                    replacements=replacements,
                )
            else:
                raise RuntimeError("No output selected")

            inputs.finish(report, hashes, all_files, published=bool(replacements))
            logger.info("Done!")

        except Exception as e:
            logger.error(f"Failed: {e}")
            sys.exit(1)

        finally:
            if parquet is not None:
                parquet.abort()
            if db:
                db.disconnect()
            downloader.cleanup()


if __name__ == "__main__":
    main()
