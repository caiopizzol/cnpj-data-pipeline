"""Track monthly primary-key multiplicity across files with bounded external sorting."""

from collections import Counter
from collections.abc import Iterable, Iterator
from hashlib import blake2b
from heapq import merge
from pathlib import Path
from secrets import token_bytes
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Lock
from types import TracebackType
from typing import Self

import polars as pl

_PRIMARY_KEYS = {
    "cnaes": ("codigo",),
    "motivos": ("codigo",),
    "municipios": ("codigo",),
    "naturezas_juridicas": ("codigo",),
    "paises": ("codigo",),
    "qualificacoes_socios": ("codigo",),
    "empresas": ("cnpj_basico",),
    "estabelecimentos": ("cnpj_basico", "cnpj_ordem", "cnpj_dv"),
    "socios": ("socio_id",),
    "dados_simples": ("cnpj_basico",),
}

_RUN_ROWS = 250_000
_ENCODING_ROWS = 8_192
_MAX_RUNS = 128
_DIGEST_BYTES = 16


def _records(path: Path) -> Iterator[bytes]:
    size = 2 * _DIGEST_BYTES
    with path.open("rb") as source:
        while record := source.read(size):
            if len(record) != size:
                raise ValueError("Truncated monthly key record")
            yield record


def _counts(paths: list[Path]) -> dict[str, int]:
    """Adjacent equal keys share one group, even when their payloads disagree."""
    distinct = duplicates = conflicts = 0
    previous = b""
    conflicting = False
    for record in merge(*map(_records, paths)):
        if record[:_DIGEST_BYTES] != previous[:_DIGEST_BYTES]:
            distinct += 1
            conflicting = False
        else:
            duplicates += 1
            if not conflicting and record != previous:
                conflicts += 1
                conflicting = True
        previous = record
    return {"distinct_keys": distinct, "duplicate_rows": duplicates, "conflicting_keys": conflicts}


class MonthlyKeys:
    """Keep only per-run keyed fingerprints on disk, releasing all runs on exit."""

    def __init__(self) -> None:
        self._work = TemporaryDirectory(prefix="monthly-keys-")
        self._salt = token_bytes(32)
        self._lock = Lock()
        self._rows: Counter[str] = Counter()
        self._runs: dict[str, list[Path]] = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self._work.cleanup()

    def _digest(self, value: str) -> bytes:
        return blake2b(value.encode(), key=self._salt, digest_size=_DIGEST_BYTES).digest()

    def _fingerprints(self, batch: pl.DataFrame, columns: tuple[str, ...]) -> Iterator[bytes]:
        """Encode floats as strings so JSON preserves non-finite values separately from null."""
        fields = [
            pl.col(name).cast(pl.String) if dtype.is_float() else pl.col(name)
            for name, dtype in sorted(batch.schema.items())
        ]
        for chunk in batch.iter_slices(_ENCODING_ROWS):
            encoded = chunk.select(
                pl.struct(columns).struct.json_encode().alias("key"),
                pl.struct(fields).struct.json_encode().alias("row"),
            )
            keys: list[str] = encoded["key"].to_list()
            rows: list[str] = encoded["row"].to_list()
            for key, row in zip(keys, rows, strict=True):
                yield self._digest(key) + self._digest(row)

    def _write_run(self, records: Iterable[bytes]) -> Path:
        with NamedTemporaryFile(dir=self._work.name, delete=False) as output:
            output.writelines(records)
            return Path(output.name)

    def _compact(self, paths: list[Path]) -> None:
        """Merge the smallest runs to cap open files without repeatedly copying the largest runs."""
        paths.sort(key=lambda path: path.stat().st_size)
        smallest = paths[: _MAX_RUNS // 2]
        paths[: len(smallest)] = [self._write_run(merge(*map(_records, smallest)))]
        for path in smallest:
            path.unlink()

    def observe(self, table: str, batch: pl.DataFrame) -> None:
        """Observe an already-normalized batch before destination deduplication."""
        if table not in _PRIMARY_KEYS:
            raise ValueError(f"Expected a monthly table, got {table}")
        with self._lock:
            paths = self._runs.setdefault(table, [])
            for chunk in batch.iter_slices(_RUN_ROWS):
                paths.append(self._write_run(sorted(self._fingerprints(chunk, _PRIMARY_KEYS[table]))))
                if len(paths) > _MAX_RUNS:
                    self._compact(paths)
            self._rows[table] += len(batch)

    def summary(self) -> dict[str, dict[str, int]]:
        with self._lock:
            totals = {table: _counts(paths) for table, paths in sorted(self._runs.items())}
            for table, counts in totals.items():
                if counts["distinct_keys"] + counts["duplicate_rows"] != self._rows[table]:
                    raise ValueError(f"Truncated or inconsistent monthly key records for {table}")
            return totals
