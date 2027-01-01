"""PostgreSQL database operations with Polars for fast bulk loading."""

import io
import logging
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path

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


_ARCHIVE = "stage_archive"
_RECORD = "stage_record"
Load = Callable[[pl.DataFrame, str, list[str]], None]


def _stage(table: str) -> str:
    return f"stage_{table}"


def _text_column(row: tuple[object, ...]) -> str:
    match row:
        case (str() as value,):
            return value
        case _:
            raise ValueError("Expected a single text column")


class Database:
    """PostgreSQL database handler with temp table upsert."""

    def __init__(self, database_url: str, retry_attempts: int = 3):
        self.database_url = database_url
        self.retry_attempts = retry_attempts
        self._pk_cache: dict[str, list[str]] = {}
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

    def monthly_versions(self, directory: str) -> dict[str, str] | None:
        """Upgrade only the progress table. Restricted loaders can keep using the legacy schema."""
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid = c.oid "
                "AND attname = 'source_version' AND NOT attisdropped), pg_has_role(c.relowner, 'USAGE') "
                "FROM pg_class c WHERE c.oid = 'processed_files'::regclass"
            )
            match cur.fetchone():
                case (True, bool()):
                    pass
                case (False, True):
                    cur.execute("ALTER TABLE processed_files ADD COLUMN IF NOT EXISTS source_version TEXT")
                case (False, False):
                    logger.warning(
                        "Archive corrections cannot be detected. Ask the table owner to run "
                        "ALTER TABLE processed_files ADD COLUMN IF NOT EXISTS source_version TEXT"
                    )
                    return None
                case _:
                    raise RuntimeError("Could not inspect processed_files")
            cur.execute(
                "SELECT filename, source_version FROM processed_files WHERE directory = %s",
                (directory,),
            )
            versions: dict[str, str] = {}
            unversioned: list[str] = []
            for row in cur.fetchall():
                match row:
                    case (str() as name, str() as version):
                        versions[name] = version
                    case (str() as name, None):
                        unversioned.append(name)
                    case _:
                        raise ValueError("Invalid archive version")
            if unversioned:
                logger.warning(
                    "No recorded version for %s. Use --force once to detect their corrections.",
                    ", ".join(sorted(unversioned)),
                )
            return versions

    def mark_processed(self, directory: str, filename: str, version: str | None = None):
        """Mark a file as processed. An overlapping run may have marked it first, so the last writer's version wins.

        Replace the marker instead of updating it because loader roles may lack the UPDATE privilege.
        """
        conn = self.connect()
        with conn.cursor() as cur:
            if version is None:
                cur.execute(
                    """INSERT INTO processed_files (directory, filename)
                       VALUES (%s, %s)
                       ON CONFLICT (directory, filename) DO NOTHING""",
                    (directory, filename),
                )
            else:
                insert = (
                    "INSERT INTO processed_files (directory, filename, source_version) VALUES (%s, %s, %s) "
                    "ON CONFLICT (directory, filename) DO NOTHING"
                )
                cur.execute(insert, (directory, filename, version))
                if cur.rowcount == 0:
                    cur.execute(
                        "DELETE FROM processed_files WHERE directory = %s AND filename = %s "
                        "AND source_version IS DISTINCT FROM %s",
                        (directory, filename, version),
                    )
                    cur.execute(insert, (directory, filename, version))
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

    def other_month_files(self, directory: str) -> set[str]:
        with self.connect().cursor() as cur:
            cur.execute(
                "SELECT DISTINCT filename FROM processed_files WHERE directory ~ '^[0-9]{4}-[0-9]{2}$' "
                "AND directory <> %s",
                (directory,),
            )
            return {_text_column(row) for row in cur.fetchall()}

    def prepare_stage(self, table: str, directory: str, *, discard: bool) -> set[str]:
        """Return the archives an interrupted run already staged for this month.

        The stage is unlogged. PostgreSQL empties it after a server crash, so lost archives are not reported.
        """
        prefix = f"{directory}/"
        with self.connect() as conn, conn.cursor() as cur:
            self._require_replaceable(cur, table)
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (_stage(table),))
            if cur.fetchone() == (True,):
                staged = self._staged_archives(cur, table)
                if not discard and staged and all(name.startswith(prefix) for name in staged):
                    return {name.removeprefix(prefix) for name in staged}
                cur.execute(f"DROP TABLE {_stage(table)}")
            cur.execute(
                f"CREATE UNLOGGED TABLE {_stage(table)} "
                f"(LIKE {table} INCLUDING DEFAULTS, {_ARCHIVE} TEXT NOT NULL, {_RECORD} BIGINT NOT NULL)"
            )
        return set()

    def _require_replaceable(self, cur: cursor, table: str) -> None:
        """Fail before downloading if publishing cannot truncate the table. Takes no lock that blocks readers."""
        cur.execute(
            "SELECT DISTINCT conrelid::regclass::text FROM pg_constraint "
            "WHERE confrelid = %s::regclass AND contype = 'f' AND conrelid <> confrelid ORDER BY 1",
            (table,),
        )
        if referencing := [_text_column(row) for row in cur.fetchall()]:
            raise RuntimeError(f"Cannot replace {table}: foreign keys in {', '.join(referencing)} reference it")
        cur.execute("SELECT has_table_privilege(%s, 'TRUNCATE')", (table,))
        if cur.fetchone() != (True,):
            raise RuntimeError(f"Cannot replace {table}: the database role needs the TRUNCATE privilege")
        if not self._get_primary_keys(cur, table):
            raise RuntimeError(f"Cannot replace {table}: it has no primary key")

    def _staged_archives(self, cur: cursor, table: str) -> set[str]:
        cur.execute(f"SELECT DISTINCT {_ARCHIVE} FROM {_stage(table)}")
        return {_text_column(row) for row in cur.fetchall()}

    @contextmanager
    def staged_archive(self, table: str, directory: str, archive: str) -> Generator[Load]:
        """Stage one whole archive or nothing, so its presence means that it is complete."""
        with self.connect() as conn, conn.cursor() as cur:
            records = 0

            def stage(df: pl.DataFrame, table_name: str, columns: list[str]) -> None:
                nonlocal records
                if table_name != table:
                    raise ValueError(f"Expected {table} records in {archive}, got {table_name}")
                batch = df.select(columns).with_columns(
                    pl.lit(f"{directory}/{archive}").alias(_ARCHIVE),
                    pl.int_range(records, records + df.height).alias(_RECORD),
                )
                self._copy_dataframe(cur, batch, _stage(table), batch.columns)
                records += df.height

            yield stage

    def publish_stage(
        self,
        table: str,
        directory: str,
        columns: list[str],
        archives: list[str],
        obsolete: list[str],
        *,
        stage_directory: str | None = None,
        versions: dict[str, str] | None = None,
    ) -> None:
        """Replace the table contents and completion records in one transaction.

        The table keeps its identity, so views, grants and constraints survive. Readers wait during
        the transaction and then see the complete month. The last record of a repeated key wins.
        As after any TRUNCATE, a snapshot taken before the commit sees an empty table. Prepared statements
        and STABLE functions take theirs before they wait.
        Deferred constraints are checked before the indexes because CREATE INDEX rejects pending checks.
        """
        sources = [f"{stage_directory or directory}/{archive}" for archive in archives]
        names = ", ".join(f'"{column}"' for column in columns)
        with self.connect() as conn, conn.cursor() as cur:
            keys = ", ".join(f'"{key}"' for key in self._get_primary_keys(cur, table))
            if missing := set(sources) - self._staged_archives(cur, table):
                raise RuntimeError(f"Incomplete stage for {table}, missing: {', '.join(sorted(missing))}")
            cur.execute(f"TRUNCATE TABLE {table}")
            indexes = self._drop_rebuildable_indexes(cur, table)
            cur.execute(
                f"INSERT INTO {table} ({names}) SELECT DISTINCT ON ({keys}) {names} FROM {_stage(table)} "
                f'WHERE {_ARCHIVE} = ANY(%s) ORDER BY {keys}, {_ARCHIVE} COLLATE "C" DESC, {_RECORD} DESC',
                (sources,),
            )
            cur.execute("SET CONSTRAINTS ALL IMMEDIATE")
            for definition in indexes:
                cur.execute(definition)
            cur.execute(f"DROP TABLE {_stage(table)}")
            cur.execute(
                "DELETE FROM processed_files WHERE directory ~ '^[0-9]{4}-[0-9]{2}$' AND filename = ANY(%s)",
                (archives + obsolete,),
            )
            if versions is None:
                cur.executemany(
                    "INSERT INTO processed_files (directory, filename) VALUES (%s, %s)",
                    [(directory, archive) for archive in archives],
                )
            else:
                cur.executemany(
                    "INSERT INTO processed_files (directory, filename, source_version) VALUES (%s, %s, %s)",
                    [(directory, archive, versions[archive]) for archive in archives],
                )

    def _drop_rebuildable_indexes(self, cur: cursor, table: str) -> list[str]:
        """Drop plain indexes and return their definitions.

        Partitioned indexes, those with settings that a definition omits, and those that this role
        could not create again stay live.
        """
        cur.execute(
            """
            SELECT i.indexrelid::regclass::text, pg_get_indexdef(i.indexrelid)
            FROM pg_index i
            JOIN pg_class c ON c.oid = i.indexrelid
            JOIN pg_class t ON t.oid = i.indrelid
            WHERE i.indrelid = %s::regclass AND pg_has_role(t.relowner, 'USAGE')
            AND has_schema_privilege(c.relnamespace, 'CREATE') AND c.relkind = 'i' AND NOT c.relispartition
            AND i.indisvalid AND NOT i.indisunique AND NOT i.indisclustered AND c.reltablespace = 0
            AND obj_description(c.oid, 'pg_class') IS NULL
            AND NOT EXISTS (SELECT FROM pg_constraint WHERE conindid = i.indexrelid)
            AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = i.indexrelid AND attstattarget >= 0)
            ORDER BY 1
            """,
            (table,),
        )
        indexes: list[tuple[object, ...]] = cur.fetchall()
        definitions: list[str] = []
        for name, definition in indexes:
            cur.execute(f"DROP INDEX {name}")
            definitions.append(str(definition))
        return definitions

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
