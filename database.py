"""PostgreSQL database operations with Polars for fast bulk loading."""

import io
import logging
import time
from _thread import LockType
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from threading import Lock

import polars as pl
import psycopg2
from psycopg2.extensions import connection, cursor

logger = logging.getLogger(__name__)

ECF_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS regimes_tributarios (
    ano INTEGER NOT NULL,
    cnpj VARCHAR(14) NOT NULL,
    cnpj_basico VARCHAR(8) NOT NULL,
    cnpj_da_scp VARCHAR(14) NOT NULL,
    forma_de_tributacao TEXT NOT NULL,
    quantidade_de_escrituracoes INTEGER NOT NULL,
    data_criacao TIMESTAMP DEFAULT NOW() NOT NULL,
    data_atualizacao TIMESTAMP DEFAULT NOW() NOT NULL,
    PRIMARY KEY (ano, cnpj, cnpj_da_scp, forma_de_tributacao)
);

CREATE INDEX IF NOT EXISTS idx_regimes_tributarios_cnpj_basico ON regimes_tributarios(cnpj_basico);
CREATE INDEX IF NOT EXISTS idx_regimes_tributarios_ano ON regimes_tributarios(ano);
"""


def _text_column(row: tuple[object, ...]) -> str:
    match row:
        case (str() as value,):
            return value
        case _:
            raise ValueError("Expected a single text column")


class Database:
    """PostgreSQL database handler with temp table upsert."""

    def __init__(self, database_url: str, pre_truncated: set[str] | None = None, retry_attempts: int = 3):
        self.database_url = database_url
        self.retry_attempts = retry_attempts
        self._pk_cache: dict[str, list[str]] = {}
        self._replace_locks: dict[str, LockType] = {}
        self._obsolete_files: dict[str, list[str]] = {}
        self._truncated_tables: set[str] = set(pre_truncated) if pre_truncated else set()
        self.conn: connection | None = None

    def connect(self) -> connection:
        """Establish database connection with retry.

        Passes DATABASE_URL through to libpq verbatim so query-string
        parameters (sslmode, options, application_name, connect_timeout,
        multi-host URIs, etc.) reach the driver.
        """
        if self.conn is not None:
            return self.conn

        for attempt in range(self.retry_attempts):
            try:
                self.conn = psycopg2.connect(self.database_url)
                self.conn.autocommit = False
                return self.conn
            except psycopg2.OperationalError:
                if attempt == self.retry_attempts - 1:
                    raise
                time.sleep(1 << attempt)

        raise ValueError("retry_attempts must be positive")

    def disconnect(self) -> None:
        """Close database connection."""
        if self.conn:
            self.conn.close()
            self.conn = None

    def ensure_schema(self, *, include_ecf: bool = False) -> None:
        """Bootstrap missing schema objects without replaying cadastral DDL.

        On a fresh database (no ``processed_files`` table), applies all of
        ``initial.sql``. On an already bootstrapped database, monthly runs
        return immediately; ``--ecf`` runs (``include_ecf=True``) create only
        the ``regimes_tributarios`` table and its indexes when absent so a
        loader role that does not own cadastral tables is never blocked by
        replaying ``CREATE INDEX IF NOT EXISTS`` on cadastral tables.
        """
        conn = self.connect()
        try:
            with conn.cursor() as cur:
                if include_ecf:
                    cur.execute("SELECT to_regclass('processed_files'), to_regclass('regimes_tributarios')")
                    row = cur.fetchone()
                    if row is None:
                        raise RuntimeError("Schema query returned no row")
                    has_processed = row[0] is not None
                    has_ecf = row[1] is not None
                    if has_processed and has_ecf:
                        return
                    if has_processed:
                        cur.execute(ECF_SCHEMA_SQL)
                        conn.commit()
                        logger.info("Applied ECF schema (regimes_tributarios)")
                        return
                else:
                    cur.execute("SELECT to_regclass('processed_files')")
                    row = cur.fetchone()
                    if row is None:
                        raise RuntimeError("Schema query returned no row")
                    if row[0] is not None:
                        return

                sql_path = Path(__file__).parent / "initial.sql"
                cur.execute(sql_path.read_text())
                conn.commit()
                logger.info("Applied schema from initial.sql")
        except Exception:
            conn.rollback()
            raise

    @contextmanager
    def ecf_snapshot(
        self, prefix: str, directory: str, files: list[str], *, replace: bool, report: bool = False
    ) -> Generator[dict[str, int]]:
        """Publish all filings and their completion markers in one transaction."""
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE ecf_stage (LIKE regimes_tributarios INCLUDING DEFAULTS) ON COMMIT DROP")
            totals: dict[str, int] = {}
            yield totals

            if replace:
                cur.execute("TRUNCATE TABLE regimes_tributarios")
            else:
                cur.execute("LOCK TABLE regimes_tributarios IN SHARE ROW EXCLUSIVE MODE")
                cur.execute("DELETE FROM regimes_tributarios")

            cur.execute(
                """INSERT INTO regimes_tributarios
                       (ano, cnpj, cnpj_basico, cnpj_da_scp, forma_de_tributacao, quantidade_de_escrituracoes)
                   SELECT DISTINCT ano, cnpj, cnpj_basico, cnpj_da_scp, forma_de_tributacao, quantidade_de_escrituracoes
                   FROM ecf_stage"""
            )
            if report:
                cur.execute("SELECT count(*), sum(quantidade_de_escrituracoes) FROM regimes_tributarios")
                match cur.fetchone():
                    case (int() as rows, int() as filings) if rows > 0 and filings > 0:
                        totals.update(rows=rows, filings=filings)
                    case _:
                        raise RuntimeError("Invalid published ECF totals")
            cur.execute(
                "DELETE FROM processed_files WHERE directory = %s OR directory LIKE %s",
                (prefix, prefix + "@%"),
            )
            cur.executemany(
                "INSERT INTO processed_files (directory, filename) VALUES (%s, %s)",
                [(directory, filename) for filename in files],
            )

    def stage_ecf_batch(self, df: pl.DataFrame, columns: list[str]) -> None:
        with self.connect().cursor() as cur:
            self._copy_dataframe(cur, df, "ecf_stage", columns)

    def get_processed_files(self, directory: str) -> set[str]:
        """Get all processed filenames for a directory."""
        conn = self.connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT filename FROM processed_files WHERE directory = %s",
                    (directory,),
                )
                return {_text_column(row) for row in cur.fetchall()}
        except Exception as e:
            logger.error(f"Failed to get processed files: {e}")
            raise

    def mark_processed(self, directory: str, filename: str):
        """Mark a file as processed."""
        conn = self.connect()
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO processed_files (directory, filename)
                   VALUES (%s, %s)
                   ON CONFLICT (directory, filename) DO NOTHING""",
                (directory, filename),
            )
            conn.commit()

    def clear_processed_files(self, directory: str, *, keep: list[str] | None = None):
        """Reset a forced run, keeping ambiguous history until its table is replaced."""
        conn = self.connect()
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM processed_files WHERE directory = %s AND filename <> ALL(%s)",
                (directory, keep or []),
            )
            conn.commit()

    def truncate_tables(self, table_names: set[str]):
        """Truncate tables in one statement, so none is emptied if any is blocked."""
        if not table_names:
            return
        conn = self.connect()
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {', '.join(sorted(table_names))}")
            conn.commit()
        self._truncated_tables.update(table_names)

    def other_month_files(self, directory: str) -> set[str]:
        with self.connect().cursor() as cur:
            cur.execute(
                "SELECT DISTINCT filename FROM processed_files WHERE directory ~ '^[0-9]{4}-[0-9]{2}$' "
                "AND directory <> %s",
                (directory,),
            )
            return {_text_column(row) for row in cur.fetchall()}

    def prepare_replacement(self, resumed: set[str], obsolete: dict[str, list[str]]) -> None:
        """Retire old completion records only when the corresponding table is replaced."""
        self._truncated_tables.update(resumed)
        self._obsolete_files = obsolete

    def share_replacements(self, parent: "Database") -> None:
        """Coordinate the first committed batch across independent worker connections."""
        self._replace_locks = parent._replace_locks
        self._obsolete_files = parent._obsolete_files
        self._truncated_tables = parent._truncated_tables

    def bulk_upsert(self, df: pl.DataFrame, table_name: str, columns: list[str]):
        """Bulk upsert using temp table + COPY."""
        if df.is_empty():
            return

        conn = self.connect()
        temp_table = f"temp_{table_name}_{id(df)}"

        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"CREATE TEMP TABLE {temp_table} "
                    f"(LIKE {table_name} INCLUDING DEFAULTS INCLUDING STORAGE) ON COMMIT DROP"
                )

                self._copy_dataframe(cur, df, temp_table, columns)

                primary_keys = self._get_primary_keys(cur, table_name)
                self._upsert_from_temp(cur, temp_table, table_name, columns, primary_keys)

                conn.commit()

        except Exception as e:
            conn.rollback()
            logger.error(f"Error: {table_name}: {e}")
            raise

    def bulk_insert(self, df: pl.DataFrame, table_name: str, columns: list[str]):
        """Truncate once, then use the duplicate-safe upsert path for every batch."""
        if df.is_empty():
            return

        with self._replace_locks.setdefault(table_name, Lock()):
            if table_name not in self._truncated_tables:
                conn = self.connect()
                try:
                    with conn.cursor() as cur:
                        cur.execute(f"TRUNCATE TABLE {table_name}")
                        if obsolete := self._obsolete_files.get(table_name):
                            cur.execute(
                                "DELETE FROM processed_files WHERE directory ~ '^[0-9]{4}-[0-9]{2}$' "
                                "AND filename = ANY(%s)",
                                (obsolete,),
                            )
                    self.bulk_upsert(df, table_name, columns)
                except Exception:
                    conn.rollback()
                    raise
                self._truncated_tables.add(table_name)
                logger.info(f"Truncated {table_name}")
                return

        self.bulk_upsert(df, table_name, columns)

    def _copy_dataframe(self, cur: cursor, df: pl.DataFrame, table_name: str, columns: list[str]):
        """COPY a DataFrame to the supplied destination table using Polars CSV."""
        columns_str = ", ".join([f'"{col}"' for col in columns])
        csv_bytes = df.write_csv(include_header=False).encode("utf-8", errors="replace")
        csv_bytes = csv_bytes.replace(b"\x00", b"")

        cur.copy_expert(
            f"COPY {table_name} ({columns_str}) FROM STDIN WITH CSV ENCODING 'UTF8'",
            io.BytesIO(csv_bytes),
        )

    def _get_primary_keys(self, cur: cursor, table_name: str) -> list[str]:
        """Get primary key columns for a table with caching."""
        if table_name in self._pk_cache:
            return self._pk_cache[table_name]

        cur.execute(
            """
            SELECT a.attname
            FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = %s::regclass AND i.indisprimary
            ORDER BY array_position(i.indkey, a.attnum)
            """,
            (table_name,),
        )

        primary_keys = [_text_column(row) for row in cur.fetchall()]
        self._pk_cache[table_name] = primary_keys
        return primary_keys

    def _upsert_from_temp(
        self, cur: cursor, temp_table: str, target_table: str, columns: list[str], primary_keys: list[str]
    ):
        """Upsert from temp to target table, keeping the last row of a repeated key as later batches do."""
        columns_str = ", ".join([f'"{col}"' for col in columns])
        pk_str = ", ".join([f'"{pk}"' for pk in primary_keys])

        update_cols = [c for c in columns if c not in primary_keys]
        update_clause = ", ".join([f'"{c}" = EXCLUDED."{c}"' for c in update_cols])
        if update_clause:
            update_clause += ", data_atualizacao = CURRENT_TIMESTAMP"

        sql = f"""
            INSERT INTO {target_table} ({columns_str})
            SELECT DISTINCT ON ({pk_str}) {columns_str} FROM {temp_table} ORDER BY {pk_str}, ctid DESC
            ON CONFLICT ({pk_str}) {"DO UPDATE SET " + update_clause if update_clause else "DO NOTHING"}
        """
        cur.execute(sql)
