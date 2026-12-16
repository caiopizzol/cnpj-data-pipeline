"""Compare real PostgreSQL and Parquet outputs from the full fixture set."""

from collections import Counter
from pathlib import Path

import msgspec
import polars as pl
import pytest
from psycopg2 import sql

from database import Database
from file_types import COLUMNS, FILE_MAPPINGS, OUTPUT_COLUMNS, get_file_type
from parquet_writer import ParquetWriter
from processor import process_file
from tests.integration.support import EXPECTED_COUNTS, FIXTURES_DIR, PROCESSING_ORDER

PARQUET_TYPES = {
    "character varying": pl.String,
    "text": pl.String,
    "uuid": pl.String,
    "date": pl.Date,
    "double precision": pl.Float64,
    "integer": pl.Int32,
}


@pytest.fixture(scope="module")
def exports(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("parity")
    assert set(COLUMNS) == set(OUTPUT_COLUMNS) == set(FILE_MAPPINGS) == {get_file_type(f) for f in PROCESSING_ORDER}
    for typed in (False, True):
        writer = ParquetWriter(root / str(typed), typed=typed)
        for name in PROCESSING_ORDER:
            for batch, table, columns in process_file(FIXTURES_DIR / name, typed=typed):
                assert batch.columns == columns
                writer.write_batch(batch, table)
        writer.close()
        assert set(writer.write_manifest()["tables"]) == set(EXPECTED_COUNTS)
    return root


@pytest.mark.parametrize("file_type,table", FILE_MAPPINGS.items())
def test_output_parity(test_db: Database, exports: Path, file_type: str, table: str) -> None:
    columns = OUTPUT_COLUMNS[file_type]
    with test_db.connect().cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = %s
            AND column_name NOT IN ('data_criacao', 'data_atualizacao')
            ORDER BY ordinal_position
            """,
            (table,),
        )
        schema = msgspec.convert(cur.fetchall(), type=list[tuple[str, str]])
        assert [name for name, _ in schema] == columns
        projection = sql.SQL(", ").join(map(sql.Identifier, columns))
        cur.execute(sql.SQL("SELECT {} FROM {}").format(projection, sql.Identifier(table)))
        rows: list[tuple[object, ...]] = cur.fetchall()

    raw = pl.read_parquet(exports / "False" / f"{table}.parquet")
    typed = pl.read_parquet(exports / "True" / f"{table}.parquet")
    assert raw.schema == {col: pl.String for col in columns}
    assert typed.schema == {name: PARQUET_TYPES[kind] for name, kind in schema}
    assert typed.height == raw.height == len(rows) == EXPECTED_COUNTS[table]
    assert Counter(typed.iter_rows()) == Counter(rows)
    normalized = raw.select(
        pl.col(name).str.to_date("%Y%m%d") if kind == "date" else pl.col(name).cast(PARQUET_TYPES[kind])
        for name, kind in schema
    )
    assert Counter(normalized.iter_rows()) == Counter(rows)
