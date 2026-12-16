"""Reject invalid benchmark requests before opening a database."""

from contextlib import nullcontext
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from psycopg2.extensions import connection, cursor

from database import Database
from scripts.benchmark_postgres import measure, verify
from tests.mocks import mock_member


@pytest.mark.parametrize(
    "batch,strategy,url,message",
    [
        (0, "upsert", "unused", "positive"),
        (1, "bad", "unused", "Strategy"),
        (1, "upsert", "", "BENCHMARK_DATABASE_URL"),
    ],
)
def test_invalid_arguments(tmp_path: Path, batch: int, strategy: str, url: str, message: str) -> None:
    with patch("psycopg2.connect") as connect:
        with pytest.raises(ValueError, match=message):
            measure(tmp_path / "missing", tmp_path / "output", batch, strategy, url)
    connect.assert_not_called()


def test_empty_source(tmp_path: Path) -> None:
    source = tmp_path / "CNAECSV.csv"
    source.touch()
    with patch("psycopg2.connect") as connect:
        with pytest.raises(ValueError, match="no rows"):
            measure(source, tmp_path / "output", 1, "upsert", "unused")
    connect.assert_not_called()


def test_unknown_source_rejected_before_connecting(tmp_path: Path) -> None:
    source = tmp_path / "unknown.csv"
    source.write_text("01;One\n")
    with patch("psycopg2.connect") as connect:
        with pytest.raises(ValueError, match="Unknown source"):
            measure(source, tmp_path / "output", 1, "upsert", "unused")
    connect.assert_not_called()


@pytest.fixture
def benchmark_cursor(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    conn = MagicMock(spec_set=connection)
    cur = MagicMock(spec_set=cursor)
    mock_member(conn, "cursor").return_value = nullcontext(cur)
    monkeypatch.setattr(Database, "connect", MagicMock(return_value=conn))
    return cur


@pytest.mark.parametrize(
    "rows, message",
    [([None], "boolean"), ([("false",)], "boolean"), ([(False,), None], "integer"), ([(False,), ("1",)], "integer")],
)
def test_verify_rejects_invalid_results(
    tmp_path: Path, benchmark_cursor: MagicMock, rows: list[tuple[object, ...] | None], message: str
) -> None:
    source = tmp_path / "CNAECSV.csv"
    source.write_text("01;One\n")
    mock_member(benchmark_cursor, "fetchone").side_effect = rows
    with pytest.raises(RuntimeError, match=message):
        verify(Database("unused"), source, "cnaes", ["codigo", "descricao"], 1)


def test_measure_rejects_invalid_settings(tmp_path: Path, benchmark_cursor: MagicMock) -> None:
    source = tmp_path / "CNAECSV.csv"
    source.write_text("01;One\n")
    mock_member(benchmark_cursor, "fetchall").return_value = [("work_mem", "1024", 1)]
    with (
        patch("scripts.benchmark_postgres.temporary_database", return_value=nullcontext(Database("unused"))),
        pytest.raises(RuntimeError, match="Unexpected PostgreSQL setting"),
    ):
        measure(source, tmp_path / "result", 1, "upsert", "unused")
