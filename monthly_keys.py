"""Track source key multiplicity across files with bounded external sorting."""

from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from functools import partial
from hashlib import blake2b
from heapq import merge
from pathlib import Path
from secrets import token_bytes
from struct import Struct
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
_PAYLOAD = 2 * _DIGEST_BYTES
_POSITION = Struct(">II")
Duplicate = Callable[[str, int, int, str, str, int], None]


def _records(path: Path, size: int) -> Iterator[bytes]:
    with path.open("rb") as source:
        while record := source.read(size):
            if len(record) != size:
                raise ValueError("Truncated monthly key record")
            yield record


def _counts(records: Iterable[bytes], emit: Callable[[int, int, bytes], None] | None) -> dict[str, int]:
    """Adjacent equal keys share one group, even when their payloads disagree."""
    distinct = duplicates = conflicts = 0
    previous = b""
    variant = 0
    for record in records:
        if record[:_DIGEST_BYTES] != previous[:_DIGEST_BYTES]:
            distinct += 1
            variant = 0
        else:
            duplicates += 1
            if not variant:
                variant = 1
                if emit:
                    emit(distinct, variant, previous)
            if record[:_PAYLOAD] != previous[:_PAYLOAD]:
                if variant == 1:
                    conflicts += 1
                variant += 1
            if emit:
                emit(distinct, variant, record)
        previous = record
    return {"distinct_keys": distinct, "duplicate_rows": duplicates, "conflicting_keys": conflicts}


class MonthlyKeys:
    """Keep only per-run keyed fingerprints on disk, releasing all runs on exit."""

    def __init__(self, duplicate: Duplicate | None = None, *, ecf: bool = False) -> None:
        self._columns = (
            {"regimes_tributarios": ("ano", "cnpj", "cnpj_da_scp", "forma_de_tributacao")} if ecf else _PRIMARY_KEYS
        )
        self._duplicate = duplicate
        self._members: list[tuple[str, str]] = []
        self._indexes: dict[tuple[str, str], int] = {}
        self._size = _PAYLOAD + (_POSITION.size if duplicate else 0)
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

    def _merge(self, paths: list[Path]) -> Iterator[bytes]:
        return merge(*(_records(path, self._size) for path in paths))

    def _compact(self, paths: list[Path]) -> None:
        """Merge the smallest runs to cap open files without repeatedly copying the largest runs."""
        paths.sort(key=lambda path: path.stat().st_size)
        smallest = paths[: _MAX_RUNS // 2]
        paths[: len(smallest)] = [self._write_run(self._merge(smallest))]
        for path in smallest:
            path.unlink()

    def observe(self, table: str, batch: pl.DataFrame, first: int = 1, *, archive: str = "", member: str = "") -> None:
        """Observe an already-normalized batch before destination deduplication."""
        if table not in self._columns:
            raise ValueError(f"Expected a monthly table, got {table}")
        with self._lock:
            paths = self._runs.setdefault(table, [])
            index = self._indexes.setdefault((archive, member), len(self._members))
            if index == len(self._members):
                self._members.append((archive, member))
            for chunk in batch.iter_slices(_RUN_ROWS):
                records = self._fingerprints(chunk, self._columns[table])
                if self._duplicate:
                    records = (data + _POSITION.pack(index, row) for row, data in enumerate(records, first))
                    first += len(chunk)
                paths.append(self._write_run(sorted(records)))
                if len(paths) > _MAX_RUNS:
                    self._compact(paths)
            self._rows[table] += len(batch)

    def _emit(self, duplicate: Duplicate, table: str, group: int, variant: int, data: bytes) -> None:
        index = int.from_bytes(data[_PAYLOAD : _PAYLOAD + 4], "big")
        row = int.from_bytes(data[_PAYLOAD + 4 :], "big")
        archive, member = self._members[index]
        duplicate(table, group, variant, archive, member, row)

    def summary(self) -> dict[str, dict[str, int]]:
        with self._lock:
            totals: dict[str, dict[str, int]] = {}
            for table, paths in sorted(self._runs.items()):
                emit = partial(self._emit, self._duplicate, table) if self._duplicate else None
                totals[table] = _counts(self._merge(paths), emit)
            for table, counts in totals.items():
                if counts["distinct_keys"] + counts["duplicate_rows"] != self._rows[table]:
                    raise ValueError(f"Truncated or inconsistent monthly key records for {table}")
            return totals
