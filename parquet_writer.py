"""Parquet writer for CNPJ data.

Streams Polars DataFrames to Parquet files using PyArrow.
No database required — reads transformed DataFrames from process_file()
and writes directly to Parquet with ZSTD compression.

Output structure:
    output_dir/
        empresas.parquet
        estabelecimentos.parquet
        socios.parquet
        dados_simples.parquet
        cnaes.parquet
        ...
        manifest.json

One file per table. DuckDB reads them directly:
    SELECT * FROM 'empresas.parquet' WHERE cnpj_basico = '12345678'
"""

import json
import logging
import threading
import time
import tomllib
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as distribution_version
from pathlib import Path
from typing import TypedDict

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

ROW_GROUP_SIZE = 100_000
COMPRESSION = "zstd"

SCHEMA_VERSION = "2"
ARCHIVE_PREFIX = "cnpj.archive."


def read_pipeline_version() -> str:
    """Read source metadata or the installed distribution version for a wheel."""
    pyproject = Path(__file__).parent / "pyproject.toml"
    try:
        with open(pyproject, "rb") as f:
            data = tomllib.load(f)
    except FileNotFoundError:
        try:
            return distribution_version("cnpj-data-pipeline")
        except PackageNotFoundError:
            return "unknown"
    match data:
        case {"project": {"version": str() as version}}:
            return version
        case _:
            return "unknown"


class ManifestTable(TypedDict):
    rows: int
    sizeBytes: int
    file: str


class ManifestTotals(TypedDict):
    rows: int
    sizeBytes: int
    files: int


class Manifest(TypedDict):
    exportedAt: str
    pipelineVersion: str
    schemaVersion: str
    sourceMonth: str | None
    tables: dict[str, ManifestTable]
    totals: ManifestTotals


@dataclass
class TableStats:
    """Track export stats per table."""

    rows: int = 0
    size_bytes: int = 0
    file: str = ""


class ExportState(StrEnum):
    OPEN = "open"
    CLOSED = "closed"
    ABORTED = "aborted"


class ParquetWriter:
    """Streams DataFrames to single Parquet files per table."""

    def __init__(self, output_dir: str | Path, *, source_month: str | None = None, typed: bool = False):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.provenance = {
            "cnpj.sourceMonth": source_month or "",
            "cnpj.schemaVersion": SCHEMA_VERSION,
            "cnpj.typed": str(typed).lower(),
        }
        self._sources: dict[str, dict[str, str]] = {}
        self.stats: dict[str, TableStats] = {}
        self._writers: dict[str, pq.ParquetWriter] = {}
        self._lock = threading.RLock()
        self._state = ExportState.OPEN

    def _require(self, state: ExportState) -> None:
        if self._state != state:
            raise RuntimeError(f"Expected {state} writer, found {self._state}")

    @contextmanager
    def _abort_on_failure(self) -> Generator[None, None, None]:
        """Keep interrupted table operations from leaving a publishable export."""
        try:
            yield
        except BaseException:
            self.abort()
            raise

    def set_sources(self, table: str, versions: dict[str, str]) -> None:
        """Record the monthly shards expected for a complete table."""
        self._sources[table] = {ARCHIVE_PREFIX + name: token for name, token in versions.items()}

    def _get_writer(self, table_name: str, schema: pa.Schema) -> pq.ParquetWriter:
        """Get or create a ParquetWriter for a table."""
        if table_name not in self._writers:
            path = self.output_dir / f"{table_name}.parquet.partial"
            self._writers[table_name] = pq.ParquetWriter(
                str(path),
                schema,
                compression=COMPRESSION,
            )
            self._writers[table_name].add_key_value_metadata(self.provenance | self._sources.get(table_name, {}))
        return self._writers[table_name]

    def write_batch(self, df: pl.DataFrame, table_name: str) -> int:
        """Write a batch of data to Parquet. Thread-safe. Returns the number of rows written."""
        with self._lock:
            self._require(ExportState.OPEN)
            if table_name in self.stats and self.stats[table_name].file:
                raise RuntimeError(f"Already finalized {table_name}")
            with self._abort_on_failure():
                arrow_table = df.to_arrow()
                writer = self._get_writer(table_name, arrow_table.schema)
                writer.write_table(arrow_table, row_group_size=ROW_GROUP_SIZE)
                rows = len(df)
                self.stats.setdefault(table_name, TableStats()).rows += rows
                return rows

    def flush_table(self, table_name: str) -> Path | None:
        """Close the writer for a specific table. Returns the file path."""
        with self._lock:
            if table_name not in self._writers:
                return None
            with self._abort_on_failure():
                return self._flush_table(table_name)

    def _flush_table(self, table_name: str) -> Path:
        self._writers[table_name].close()
        del self._writers[table_name]

        path = self.output_dir / f"{table_name}.parquet"
        partial = self.output_dir / f"{table_name}.parquet.partial"
        if table_name == "regimes_tributarios":
            self.stats[table_name].rows = self._deduplicate_ecf(partial)
        manifest = "manifest-ecf.json" if table_name == "regimes_tributarios" else "manifest.json"
        (self.output_dir / manifest).unlink(missing_ok=True)
        partial.replace(path)
        self.stats[table_name].size_bytes = path.stat().st_size
        self.stats[table_name].file = path.name
        return path

    def _deduplicate_ecf(self, partial: Path) -> int:
        """Reconcile mixed regimes repeated across ZIPs before publishing the table."""
        source = pl.scan_parquet(partial)
        years = source.select(pl.col("ano").unique().sort()).collect()["ano"]
        if years.null_count():
            raise ValueError("Missing ECF tax year")
        keys = ["ano", "cnpj", "cnpj_da_scp", "forma_de_tributacao"]
        staged = partial.with_suffix(".dedup.partial")
        rows = 0
        with pq.ParquetFile(partial) as original:
            schema = original.schema_arrow
        try:
            with pq.ParquetWriter(staged, schema, compression=COMPRESSION) as writer:
                writer.add_key_value_metadata(self.provenance)
                year_values: list[object] = years.to_list()
                for year in year_values:
                    if not isinstance(year, str | int) or isinstance(year, bool):
                        raise ValueError("Expected a text or integer ECF tax year")
                    batch = source.filter(pl.col("ano") == year).unique(maintain_order=True).collect()
                    if any(batch.null_count().row(0)):
                        raise ValueError(f"Missing required ECF value in {year}")
                    if batch.select(keys).is_duplicated().any():
                        raise ValueError(f"Conflicting ECF records for the same key in {year}")
                    writer.write_table(batch.to_arrow(), row_group_size=ROW_GROUP_SIZE)
                    rows += batch.height
            staged.replace(partial)
        finally:
            staged.unlink(missing_ok=True)
        return rows

    def table_provenance(self, table_name: str) -> dict[str, str]:
        """Read stored ``cnpj.*`` provenance metadata from an existing Parquet table."""
        path = self.output_dir / f"{table_name}.parquet"
        with pq.ParquetFile(path) as existing:
            metadata = existing.metadata.metadata or {}
        return {
            key: metadata[key.encode()].decode("utf-8", errors="replace")
            for key in self.provenance
            if key.encode() in metadata
        }

    def include_existing_table(self, table_name: str) -> bool:
        """Validate the footer and return False if the monthly shards need a refresh."""
        with self._lock:
            self._require(ExportState.OPEN)
            if table_name in self._writers:
                raise RuntimeError(f"Already writing {table_name}")
            with self._abort_on_failure():
                return self._include_existing_table(table_name)

    def _include_existing_table(self, table_name: str) -> bool:
        path = self.output_dir / f"{table_name}.parquet"
        with pq.ParquetFile(path) as existing:
            metadata = existing.metadata.metadata or {}
            for key, expected in self.provenance.items():
                actual = metadata.get(key.encode())
                if not expected or actual != expected.encode():
                    raise ValueError(
                        f"Cannot resume {path.name}: {key} is {actual!r}, expected {expected!r}. "
                        "Use a fresh output directory or regenerate this export."
                    )
            if existing.metadata.num_rows == 0:
                raise ValueError(f"Cannot resume {path.name}: empty table. Regenerate this export.")
            if expected_sources := self._sources.get(table_name):
                stored = {
                    key.decode(): value.decode()
                    for key, value in metadata.items()
                    if key.startswith(ARCHIVE_PREFIX.encode())
                }
                if missing := stored.keys() - expected_sources.keys():
                    names = ", ".join(sorted(key.removeprefix(ARCHIVE_PREFIX) for key in missing))
                    raise ValueError(
                        f"Incomplete listing for {path.name}, missing archives: {names}. "
                        "Retry when the listing is complete. If the source changed, use a fresh output directory."
                    )
                if stored != expected_sources:
                    return False
            self.stats[table_name] = TableStats(
                rows=existing.metadata.num_rows, size_bytes=path.stat().st_size, file=path.name
            )
            return True

    def abort(self) -> None:
        """Release writers without publishing incomplete tables."""
        with self._lock:
            if self._state == ExportState.OPEN:
                self._state = ExportState.ABORTED
            for table_name, writer in self._writers.items():
                try:
                    writer.close()
                except Exception:
                    logger.exception("Failed to close partial output for %s", table_name)
            self._writers.clear()

    def close(self) -> None:
        """Finish all tables before allowing manifest publication."""
        with self._lock:
            if self._state == ExportState.CLOSED:
                return
            self._require(ExportState.OPEN)
            for table_name in list(self._writers):
                self.flush_table(table_name)
            self._state = ExportState.CLOSED

    def write_manifest(self, source_month: str | None = None, filename: str = "manifest.json") -> Manifest:
        """Write a manifest JSON file with export metadata.

        Args:
            source_month: The Receita Federal directory or versioned dataset
                identifier the data came from (e.g. "2024-11"). Recorded in
                the manifest so downstream consumers can detect updates without
                cross-referencing the original ZIP listing.
            filename: Manifest filename inside ``output_dir``. Monthly exports
                use ``manifest.json``; ECF exports use an isolated filename so
                they do not overwrite the monthly manifest.
        """
        with self._lock:
            self._require(ExportState.CLOSED)
            return self._publish(source_month, filename)

    def _publish(self, source_month: str | None, filename: str) -> Manifest:
        manifest: Manifest = {
            "exportedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "pipelineVersion": read_pipeline_version(),
            "schemaVersion": SCHEMA_VERSION,
            "sourceMonth": source_month,
            "tables": {},
            "totals": {
                "rows": sum(s.rows for s in self.stats.values()),
                "sizeBytes": sum(s.size_bytes for s in self.stats.values()),
                "files": len(self.stats),
            },
        }

        for table_name, stats in self.stats.items():
            manifest["tables"][table_name] = {
                "rows": stats.rows,
                "sizeBytes": stats.size_bytes,
                "file": stats.file,
            }

        manifest_path = self.output_dir / filename
        temporary_path = manifest_path.with_suffix(".json.tmp")
        try:
            temporary_path.write_text(json.dumps(manifest, indent=2))
            temporary_path.replace(manifest_path)
        finally:
            temporary_path.unlink(missing_ok=True)
        logger.info(f"Manifest written to {manifest_path}")

        return manifest
