"""Tests for database module."""

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from threading import Barrier
from unittest.mock import MagicMock, patch

import polars as pl
import psycopg2
import pytest
from psycopg2.extensions import connection
from psycopg2.extensions import cursor as pg_cursor

from database import ECF_SCHEMA_SQL, Database
from tests.mocks import mock_member


def statements(cursor: MagicMock) -> list[str]:
    result: list[str] = []
    for call in mock_member(cursor, "execute").call_args_list:
        args: tuple[object, ...] = call.args
        assert isinstance(args[0], str)
        result.append(args[0])
    return result


class DatabaseProbe(Database):
    get_primary_keys = Database._get_primary_keys
    copy_dataframe = Database._copy_dataframe
    upsert_from_temp = Database._upsert_from_temp

    @property
    def mock_conn(self) -> MagicMock:
        assert isinstance(self.conn, MagicMock)
        return self.conn

    def mock_cursor(self) -> MagicMock:
        cursor = MagicMock(spec_set=pg_cursor)
        context = MagicMock()
        context.__enter__ = MagicMock(return_value=cursor)
        mock_member(self.mock_conn, "cursor").return_value = context
        return cursor

    @property
    def truncated_tables(self) -> set[str]:
        return self._truncated_tables


@pytest.fixture
def db():
    """Create a Database instance with a test URL."""
    return DatabaseProbe("postgresql://user:pass@localhost:5432/testdb")


@pytest.fixture
def connected_db(db: DatabaseProbe):
    """Create a Database instance with a mocked connection."""
    db.conn = MagicMock(spec_set=connection)
    return db


class TestConnect:
    """Test connection with retry logic."""

    @patch("database.psycopg2.connect")
    def test_connects_successfully(self, mock_connect: MagicMock, db: DatabaseProbe) -> None:
        mock_conn = MagicMock(spec_set=connection)
        mock_connect.return_value = mock_conn

        assert db.connect() is mock_conn
        assert db.connect() is mock_conn

        assert db.conn is mock_conn
        assert vars(mock_conn)["autocommit"] is False

    @patch("database.psycopg2.connect")
    def test_passes_dsn_verbatim(self, mock_connect: MagicMock, db: DatabaseProbe) -> None:
        """The full DATABASE_URL must reach libpq unchanged so query-string
        params (sslmode, options, application_name, multi-host URIs) survive.
        """
        mock_connect.return_value = MagicMock()

        db.connect()

        mock_connect.assert_called_once_with("postgresql://user:pass@localhost:5432/testdb")

    @patch("database.psycopg2.connect")
    def test_preserves_query_string_params(self, mock_connect: MagicMock) -> None:
        """sslmode and options must not be dropped on the way to psycopg2."""
        url = "postgresql://u:p@h:5432/db?sslmode=require&options=-csearch_path%3Dcnpj"
        db = Database(url)
        mock_connect.return_value = MagicMock()

        db.connect()

        mock_connect.assert_called_once_with(url)

    @patch("database.psycopg2.connect")
    def test_noop_when_already_connected(self, mock_connect: MagicMock, db: DatabaseProbe) -> None:
        db.conn = MagicMock(spec_set=connection)

        db.connect()

        mock_connect.assert_not_called()

    @patch("database.time.sleep")
    @patch("database.psycopg2.connect")
    def test_retries_on_operational_error(
        self, mock_connect: MagicMock, mock_sleep: MagicMock, db: DatabaseProbe
    ) -> None:
        mock_conn = MagicMock(spec_set=connection)
        mock_connect.side_effect = [
            psycopg2.OperationalError("fail"),
            psycopg2.OperationalError("fail"),
            mock_conn,
        ]

        db.connect()

        assert mock_connect.call_count == 3
        assert db.conn is mock_conn

    @patch("database.time.sleep")
    @patch("database.psycopg2.connect")
    def test_raises_after_max_retries(self, mock_connect: MagicMock, mock_sleep: MagicMock, db: DatabaseProbe) -> None:
        mock_connect.side_effect = psycopg2.OperationalError("fail")

        with pytest.raises(psycopg2.OperationalError):
            db.connect()

        assert mock_connect.call_count == 3


class TestDisconnect:
    """Test connection cleanup."""

    def test_closes_connection(self, connected_db: DatabaseProbe) -> None:
        conn = connected_db.mock_conn

        connected_db.disconnect()

        mock_member(conn, "close").assert_called_once()
        assert connected_db.conn is None

    def test_noop_when_not_connected(self, db: DatabaseProbe) -> None:
        db.disconnect()


class TestEnsureSchema:
    """Test schema bootstrap for published images pointing at a fresh Postgres."""

    def _mock_cursor(self, db: DatabaseProbe, fetchone_value: tuple[str | None]):
        mock_cur = db.mock_cursor()
        mock_member(mock_cur, "fetchone").return_value = fetchone_value
        return mock_cur

    def test_noop_when_tables_exist(self, connected_db: DatabaseProbe) -> None:
        mock_cur = self._mock_cursor(connected_db, ("processed_files",))

        connected_db.ensure_schema()

        assert mock_member(mock_cur, "execute").call_count == 1
        assert "to_regclass" in statements(mock_cur)[-1]
        mock_member(connected_db.mock_conn, "commit").assert_not_called()

    def test_applies_initial_sql_when_missing(self, connected_db: DatabaseProbe) -> None:
        mock_cur = self._mock_cursor(connected_db, (None,))

        connected_db.ensure_schema()

        assert mock_member(mock_cur, "execute").call_count == 2
        ddl = statements(mock_cur)[1]
        assert "CREATE TABLE IF NOT EXISTS processed_files" in ddl
        mock_member(connected_db.mock_conn, "commit").assert_called_once()

    def test_rollback_on_error(self, connected_db: DatabaseProbe) -> None:
        mock_cur = self._mock_cursor(connected_db, (None,))
        mock_member(mock_cur, "execute").side_effect = [None, Exception("bad sql")]

        with pytest.raises(Exception, match="bad sql"):
            connected_db.ensure_schema()

        mock_member(connected_db.mock_conn, "rollback").assert_called_once()
        mock_member(connected_db.mock_conn, "commit").assert_not_called()


class TestGetProcessedFiles:
    """Test processed file tracking."""

    def test_returns_set_of_filenames(self, connected_db: DatabaseProbe) -> None:
        mock_cur = connected_db.mock_cursor()
        mock_member(mock_cur, "fetchall").return_value = [("file1.zip",), ("file2.zip",)]

        result = connected_db.get_processed_files("2024-01")

        assert result == {"file1.zip", "file2.zip"}

    def test_raises_on_error(self, connected_db: DatabaseProbe) -> None:
        mock_cur = connected_db.mock_cursor()
        mock_member(mock_cur, "execute").side_effect = psycopg2.OperationalError("connection lost")

        with pytest.raises(psycopg2.OperationalError):
            connected_db.get_processed_files("2024-01")


class TestMarkProcessed:
    """Test marking files as processed."""

    def test_inserts_and_commits(self, connected_db: DatabaseProbe) -> None:
        mock_cur = connected_db.mock_cursor()

        connected_db.mark_processed("2024-01", "file.zip")

        mock_member(mock_cur, "execute").assert_called_once()
        assert "INSERT INTO processed_files" in statements(mock_cur)[-1]
        mock_member(connected_db.mock_conn, "commit").assert_called_once()


class TestClearProcessedFiles:
    """Test clearing processed file records."""

    def test_deletes_and_commits(self, connected_db: DatabaseProbe) -> None:
        mock_cur = connected_db.mock_cursor()

        connected_db.clear_processed_files("2024-01")

        mock_member(mock_cur, "execute").assert_called_once()
        assert "DELETE FROM processed_files" in statements(mock_cur)[-1]
        mock_member(connected_db.mock_conn, "commit").assert_called_once()


class TestTruncateTable:
    """Test explicit table truncation for parallel processing."""

    def test_truncates_and_tracks(self, connected_db: DatabaseProbe) -> None:
        mock_cur = connected_db.mock_cursor()

        connected_db.truncate_tables({"socios", "empresas"})

        mock_member(mock_cur, "execute").assert_called_once()
        assert statements(mock_cur)[-1] == "TRUNCATE TABLE empresas, socios"
        mock_member(connected_db.mock_conn, "commit").assert_called_once()
        assert {"empresas", "socios"} <= connected_db.truncated_tables

    def test_truncate_nothing_skips_the_database(self, connected_db: DatabaseProbe) -> None:
        connected_db.truncate_tables(set())

        mock_member(connected_db.mock_conn, "cursor").assert_not_called()

    def test_pre_truncated_constructor_param(self) -> None:
        """Database should accept pre_truncated tables via constructor."""
        db = DatabaseProbe("postgresql://test", pre_truncated={"empresas", "socios"})
        assert db.truncated_tables == {"empresas", "socios"}


class TestBulkUpsert:
    """Test bulk upsert with temp table strategy."""

    def test_skips_empty_dataframe(self, connected_db: DatabaseProbe) -> None:
        df = pl.DataFrame({"col": []})

        connected_db.bulk_upsert(df, "test_table", ["col"])

        mock_member(connected_db.mock_conn, "cursor").assert_not_called()

    def test_happy_path_sequence(self, connected_db: DatabaseProbe) -> None:
        """Verify: create temp → copy → get PKs → upsert → commit."""
        df = pl.DataFrame({"codigo": ["001"], "descricao": ["Test"]})
        mock_cur = connected_db.mock_cursor()
        mock_member(mock_cur, "fetchall").return_value = [("codigo",)]

        connected_db.bulk_upsert(df, "cnaes", ["codigo", "descricao"])

        calls = statements(mock_cur)
        assert "CREATE TEMP TABLE" in calls[0]
        mock_member(mock_cur, "copy_expert").assert_called_once()
        assert "COPY" in mock_member(mock_cur, "copy_expert").call_args[0][0]
        assert "pg_index" in calls[1]
        assert "INSERT INTO cnaes" in calls[2]
        assert "ON CONFLICT" in calls[2]
        mock_member(connected_db.mock_conn, "commit").assert_called_once()

    def test_rollback_on_error(self, connected_db: DatabaseProbe) -> None:
        df = pl.DataFrame({"codigo": ["001"]})
        mock_cur = connected_db.mock_cursor()
        mock_member(mock_cur, "execute").side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            connected_db.bulk_upsert(df, "cnaes", ["codigo"])

        mock_member(connected_db.mock_conn, "rollback").assert_called_once()
        mock_member(connected_db.mock_conn, "commit").assert_not_called()


class TestBulkInsert:
    """Test bulk insert with TRUNCATE + COPY strategy."""

    def test_skips_empty_dataframe(self, connected_db: DatabaseProbe) -> None:
        df = pl.DataFrame({"col": []})

        connected_db.bulk_insert(df, "test_table", ["col"])

        mock_member(connected_db.mock_conn, "cursor").assert_not_called()

    def test_truncates_on_first_batch(self, connected_db: DatabaseProbe) -> None:
        df = pl.DataFrame({"codigo": ["001"]})
        mock_cur = connected_db.mock_cursor()

        connected_db.bulk_insert(df, "cnaes", ["codigo"])

        calls = statements(mock_cur)
        assert any("TRUNCATE" in c for c in calls)
        mock_member(mock_cur, "copy_expert").assert_called_once()
        mock_member(connected_db.mock_conn, "commit").assert_called_once()

    def test_first_batches_for_distinct_tables_can_copy_concurrently(self, connected_db: DatabaseProbe) -> None:
        other = DatabaseProbe(connected_db.database_url)
        other.conn = MagicMock(spec_set=connection)
        other.share_replacements(connected_db)
        copying = Barrier(2, timeout=5)
        batch = pl.DataFrame({"codigo": ["001"]})

        def wait_for_other_table(*args: object) -> None:
            copying.wait()

        def copy_batch(db: DatabaseProbe, table: str) -> None:
            cursor = db.mock_cursor()
            mock_member(cursor, "copy_expert").side_effect = wait_for_other_table
            db.bulk_insert(batch, table, ["codigo"])
            assert statements(cursor).count(f"TRUNCATE TABLE {table}") == 1

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(copy_batch, connected_db, "cnaes")
            second = pool.submit(copy_batch, other, "motivos")
            first.result()
            second.result()

    def test_does_not_truncate_target_on_second_batch(self, connected_db: DatabaseProbe) -> None:
        """The target table must only be truncated on the first batch.

        On subsequent batches, the cross-batch-overlap fix routes through
        a temp table - the target stays. The temp table itself is
        truncated each call (TRUNCATE <temp_name>), which is fine; the
        guarantee being asserted is that 'TRUNCATE TABLE <target>' does
        not fire twice.
        """
        df = pl.DataFrame({"codigo": ["001"]})
        mock_cur = connected_db.mock_cursor()

        connected_db.bulk_insert(df, "cnaes", ["codigo"])
        mock_cur.reset_mock()
        connected_db.mock_conn.reset_mock()

        connected_db.bulk_insert(df, "cnaes", ["codigo"])

        calls = statements(mock_cur)
        assert not any("TRUNCATE TABLE cnaes" in c for c in calls)

    def test_rollback_on_error(self, connected_db: DatabaseProbe) -> None:
        df = pl.DataFrame({"codigo": ["001"]})
        mock_cur = connected_db.mock_cursor()
        mock_member(mock_cur, "execute").side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            connected_db.bulk_insert(df, "cnaes", ["codigo"])

        mock_member(connected_db.mock_conn, "rollback").assert_called_once()


class TestGetPrimaryKeys:
    """Test primary key lookup with caching."""

    def test_queries_and_caches(self, connected_db: DatabaseProbe) -> None:
        mock_cur = MagicMock(spec_set=pg_cursor)
        mock_member(mock_cur, "fetchall").return_value = [("cnpj_basico",), ("cnpj_ordem",)]

        result1 = connected_db.get_primary_keys(mock_cur, "estabelecimentos")
        result2 = connected_db.get_primary_keys(mock_cur, "estabelecimentos")

        assert result1 == ["cnpj_basico", "cnpj_ordem"]
        assert result2 == ["cnpj_basico", "cnpj_ordem"]
        assert mock_member(mock_cur, "execute").call_count == 1


class TestCopyToTemp:
    """Test COPY to temp table."""

    def test_strips_null_bytes(self, connected_db: DatabaseProbe) -> None:
        df = pl.DataFrame({"col": ["hello\x00world"]})
        mock_cur = MagicMock(spec_set=pg_cursor)

        connected_db.copy_dataframe(mock_cur, df, "temp_table", ["col"])

        copy_call = mock_member(mock_cur, "copy_expert").call_args
        args: tuple[object, ...] = copy_call.args
        csv_buffer = args[1]
        assert isinstance(csv_buffer, BytesIO)
        content = csv_buffer.read()
        assert b"\x00" not in content
        assert b"helloworld" in content


class TestUpsertFromTemp:
    """Test SQL generation for upsert."""

    def test_generates_update_clause(self, connected_db: DatabaseProbe) -> None:
        mock_cur = MagicMock(spec_set=pg_cursor)

        connected_db.upsert_from_temp(mock_cur, "temp_tbl", "cnaes", ["codigo", "descricao"], ["codigo"])

        sql = statements(mock_cur)[-1]
        assert 'ON CONFLICT ("codigo")' in sql
        assert '"descricao" = EXCLUDED."descricao"' in sql
        assert "data_atualizacao = CURRENT_TIMESTAMP" in sql

    def test_do_nothing_when_all_columns_are_pks(self, connected_db: DatabaseProbe) -> None:
        mock_cur = MagicMock(spec_set=pg_cursor)

        connected_db.upsert_from_temp(mock_cur, "temp_tbl", "test", ["id"], ["id"])

        sql = statements(mock_cur)[-1]
        assert "DO NOTHING" in sql
        assert "DO UPDATE" not in sql


@pytest.mark.parametrize("retry_attempts", [0, -1])
def test_connect_rejects_nonpositive_retry_budget(retry_attempts: int) -> None:
    db = Database("postgresql://unused", retry_attempts=retry_attempts)
    with patch("database.psycopg2.connect") as connect:
        with pytest.raises(ValueError, match="retry_attempts must be positive"):
            db.connect()
    connect.assert_not_called()


def test_schema_query_without_row_fails(connected_db: DatabaseProbe) -> None:
    conn = connected_db.mock_conn
    mock_member(connected_db.mock_cursor(), "fetchone").return_value = None
    with pytest.raises(RuntimeError, match="Schema query returned no row"):
        connected_db.ensure_schema()
    mock_member(conn, "rollback").assert_called_once()


def test_ensure_schema_monthly_only_checks_processed_files(connected_db: DatabaseProbe) -> None:
    """Monthly runs must not replay initial.sql when processed_files already exists."""
    mock_cur = connected_db.mock_cursor()
    mock_member(mock_cur, "fetchone").return_value = ("processed_files",)
    conn = connected_db.mock_conn

    connected_db.ensure_schema(include_ecf=False)

    assert mock_member(mock_cur, "execute").call_count == 1
    check_sql = statements(mock_cur)[0]
    assert "to_regclass('processed_files')" in check_sql
    assert "regimes_tributarios" not in check_sql
    mock_member(conn, "commit").assert_not_called()


def test_ensure_schema_ecf_upgrades_existing_db_with_ecf_ddl_only(connected_db: DatabaseProbe) -> None:
    """When processed_files exists but regimes_tributarios is absent, apply only ECF DDL."""
    mock_cur = connected_db.mock_cursor()
    mock_member(mock_cur, "fetchone").return_value = ("processed_files", None)
    conn = connected_db.mock_conn

    connected_db.ensure_schema(include_ecf=True)

    assert mock_member(mock_cur, "execute").call_count == 2
    check_sql = statements(mock_cur)[0]
    assert "to_regclass('processed_files')" in check_sql
    assert "to_regclass('regimes_tributarios')" in check_sql
    ddl = statements(mock_cur)[1]
    assert "CREATE TABLE IF NOT EXISTS regimes_tributarios" in ddl
    assert "idx_regimes_tributarios_cnpj_basico" in ddl
    assert "idx_regimes_tributarios_ano" in ddl
    assert "estabelecimentos" not in ddl
    assert "socios" not in ddl
    mock_member(conn, "commit").assert_called_once()


def test_ensure_schema_ecf_noop_when_both_tables_exist(connected_db: DatabaseProbe) -> None:
    mock_cur = connected_db.mock_cursor()
    mock_member(mock_cur, "fetchone").return_value = ("processed_files", "regimes_tributarios")
    conn = connected_db.mock_conn

    connected_db.ensure_schema(include_ecf=True)

    assert mock_member(mock_cur, "execute").call_count == 1
    mock_member(conn, "commit").assert_not_called()


def test_ensure_schema_ecf_applies_initial_sql_on_fresh_db(connected_db: DatabaseProbe) -> None:
    mock_cur = connected_db.mock_cursor()
    mock_member(mock_cur, "fetchone").return_value = (None, None)
    conn = connected_db.mock_conn

    connected_db.ensure_schema(include_ecf=True)

    assert mock_member(mock_cur, "execute").call_count == 2
    ddl = statements(mock_cur)[1]
    assert "CREATE TABLE IF NOT EXISTS processed_files" in ddl
    assert "CREATE TABLE IF NOT EXISTS regimes_tributarios" in ddl
    mock_member(conn, "commit").assert_called_once()


def test_ensure_schema_ecf_fails_when_query_returns_no_row(connected_db: DatabaseProbe) -> None:
    conn = connected_db.mock_conn
    mock_member(connected_db.mock_cursor(), "fetchone").return_value = None
    with pytest.raises(RuntimeError, match="Schema query returned no row"):
        connected_db.ensure_schema(include_ecf=True)
    mock_member(conn, "rollback").assert_called_once()


def test_ecf_schema_sql_matches_initial_sql() -> None:
    """Scoped ECF DDL must stay verbatim-identical to the ECF statements in initial.sql."""
    initial_sql = (Path(__file__).resolve().parent.parent / "initial.sql").read_text(encoding="utf-8")
    for statement in (part.strip() for part in ECF_SCHEMA_SQL.strip().split(";") if part.strip()):
        assert f"{statement};" in initial_sql


@pytest.mark.parametrize("row", [(), (None,), (1,), ("one", "two")])
def test_rejects_invalid_filename_rows(connected_db: DatabaseProbe, row: tuple[object, ...]) -> None:
    mock_member(connected_db.mock_cursor(), "fetchall").return_value = [row]
    with pytest.raises(ValueError, match="single text column"):
        connected_db.get_processed_files("2024-01")


def test_mock_member_rejects_missing_method(connected_db: DatabaseProbe) -> None:
    for conn in (connected_db.mock_conn, MagicMock()):
        with pytest.raises(AssertionError, match="absent"):
            mock_member(conn, "cursro")
