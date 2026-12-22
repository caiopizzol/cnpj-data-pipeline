"""A staged replacement publishes a complete table without changing its identity."""

import polars as pl
import psycopg2
import pytest
from psycopg2 import sql

from database import Database
from file_types import FILE_MAPPINGS, OUTPUT_COLUMNS, get_file_type
from processor import process_file
from tests.integration.support import EXPECTED_COUNTS, FIXTURES_DIR, PROCESSING_ORDER, count_rows

MONTH = "2024-01"
COLUMNS = ["codigo", "descricao"]


def activity(code: str | None, name: str = "New") -> pl.DataFrame:
    return pl.DataFrame({"codigo": [code], "descricao": [name]}, schema={"codigo": pl.String, "descricao": pl.String})


def stage(db: Database, archive: str, frame: pl.DataFrame, month: str = MONTH) -> None:
    with db.staged_archive("cnaes", month, archive) as load:
        load(frame, "cnaes", COLUMNS)


def rows(db: Database, query: str) -> list[tuple[object, ...]]:
    with db.connect().cursor() as cur:
        cur.execute(query)
        result: list[tuple[object, ...]] = cur.fetchall()
    db.connect().commit()
    return result


def execute(db: Database, statement: str) -> None:
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute(statement)


def index_definitions(db: Database) -> list[tuple[object, ...]]:
    return rows(db, "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY indexdef")


@pytest.mark.parametrize("name", [name for name in PROCESSING_ORDER if get_file_type(name) != "REGIMETRIBUTARIOCSV"])
def test_replaces_every_monthly_table_like_an_upsert(empty_db: Database, name: str) -> None:
    kind = get_file_type(name)
    assert kind
    table, columns = FILE_MAPPINGS[kind], OUTPUT_COLUMNS[kind]
    content = sql.SQL("SELECT {} FROM {} ORDER BY 1, 2, 3" if len(columns) > 2 else "SELECT {} FROM {} ORDER BY 1")
    query = content.format(sql.SQL(", ").join(map(sql.Identifier, columns)), sql.Identifier(table))
    with empty_db.connect() as conn, conn.cursor() as cur:
        for batch, _, _ in process_file(FIXTURES_DIR / name):
            empty_db.bulk_upsert(batch, table, columns)
        cur.execute(query)
        expected = cur.fetchall()
    indexes = index_definitions(empty_db)

    empty_db.prepare_stage(table, MONTH, discard=False)
    with empty_db.staged_archive(table, MONTH, "All.zip") as load:
        for batch, _, _ in process_file(FIXTURES_DIR / name):
            load(batch, table, columns)
    empty_db.publish_stage(table, MONTH, columns, ["All.zip"], [])

    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute(query)
        assert cur.fetchall() == expected
    assert count_rows(empty_db, table) == EXPECTED_COUNTS[table]
    assert index_definitions(empty_db) == indexes


def test_publish_keeps_views_grants_and_custom_indexes(empty_db: Database) -> None:
    execute(empty_db, "INSERT INTO cnaes (codigo, descricao) VALUES ('old', 'Old')")
    execute(empty_db, "CREATE VIEW atividades AS SELECT codigo, descricao FROM cnaes")
    execute(empty_db, "GRANT SELECT ON cnaes TO pg_monitor")
    execute(empty_db, "CREATE INDEX \"Busca\" ON cnaes (lower(descricao)) WHERE codigo > '0'")
    execute(empty_db, "ALTER TABLE cnaes ADD CONSTRAINT sem_repetir EXCLUDE USING btree (descricao WITH =)")
    indexes = index_definitions(empty_db)
    empty_db.prepare_stage("cnaes", MONTH, discard=False)
    stage(empty_db, "Cnaes.zip", activity("001"))
    assert rows(empty_db, "SELECT codigo FROM atividades") == [("old",)], "readers keep the old month while staging"

    empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["Cnaes.zip"], [])

    assert rows(empty_db, "SELECT codigo, descricao FROM atividades") == [("001", "New")]
    assert rows(empty_db, "SELECT has_table_privilege('pg_monitor', 'cnaes', 'SELECT')") == [(True,)]
    assert index_definitions(empty_db) == indexes
    assert rows(empty_db, "SELECT to_regclass('stage_cnaes')") == [(None,)]


def test_failed_publish_keeps_old_rows_indexes_and_staged_archives(empty_db: Database) -> None:
    execute(empty_db, "INSERT INTO cnaes (codigo, descricao) VALUES ('old', 'Old')")
    execute(empty_db, "CREATE INDEX busca ON cnaes (descricao)")
    empty_db.mark_processed("2023-12", "Cnaes.zip")
    indexes = index_definitions(empty_db)
    empty_db.prepare_stage("cnaes", MONTH, discard=False)
    stage(empty_db, "Cnaes.zip", activity("001"))
    execute(empty_db, "ALTER TABLE cnaes ADD CHECK (codigo <> '001')")

    with pytest.raises(psycopg2.errors.CheckViolation):
        empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["Cnaes.zip"], [])

    assert rows(empty_db, "SELECT codigo FROM cnaes") == [("old",)]
    assert index_definitions(empty_db) == indexes
    assert empty_db.get_processed_files("2023-12") == {"Cnaes.zip"}
    assert empty_db.get_processed_files(MONTH) == set()
    assert empty_db.prepare_stage("cnaes", MONTH, discard=False) == {"Cnaes.zip"}


def test_failed_archive_is_not_reported_as_staged(empty_db: Database) -> None:
    empty_db.prepare_stage("cnaes", MONTH, discard=False)
    stage(empty_db, "A.zip", activity("001"))
    with pytest.raises(OSError, match="interrupted"):
        with empty_db.staged_archive("cnaes", MONTH, "B.zip") as load:
            load(activity("002"), "cnaes", COLUMNS)
            raise OSError("interrupted")
    with pytest.raises(ValueError, match="Expected cnaes records in C.zip, got motivos"):
        with empty_db.staged_archive("cnaes", MONTH, "C.zip") as load:
            load(activity("03"), "motivos", COLUMNS)

    assert empty_db.prepare_stage("cnaes", MONTH, discard=False) == {"A.zip"}
    with pytest.raises(RuntimeError, match="Incomplete stage for cnaes, missing: 2024-01/B.zip"):
        empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["A.zip", "B.zip"], [])


@pytest.mark.parametrize("month,discard", [("2024-02", False), (MONTH, True)])
def test_another_month_or_a_forced_run_discards_the_stage(empty_db: Database, month: str, discard: bool) -> None:
    empty_db.prepare_stage("cnaes", MONTH, discard=False)
    stage(empty_db, "Cnaes.zip", activity("001"))

    assert empty_db.prepare_stage("cnaes", month, discard=discard) == set()
    assert rows(empty_db, "SELECT count(*) FROM stage_cnaes") == [(0,)]


def test_a_stage_emptied_by_a_server_crash_is_loaded_again(empty_db: Database) -> None:
    empty_db.prepare_stage("cnaes", MONTH, discard=False)
    stage(empty_db, "Cnaes.zip", activity("001"))
    execute(empty_db, "TRUNCATE stage_cnaes")

    assert empty_db.prepare_stage("cnaes", MONTH, discard=False) == set()
    with pytest.raises(RuntimeError, match="Incomplete stage for cnaes, missing: 2024-01/Cnaes.zip"):
        empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["Cnaes.zip"], [])


def test_publish_ignores_staged_archives_that_left_the_listing(empty_db: Database) -> None:
    empty_db.prepare_stage("cnaes", MONTH, discard=False)
    stage(empty_db, "A.zip", activity("001"))
    stage(empty_db, "B.zip", activity("002"))

    empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["A.zip"], [])

    assert rows(empty_db, "SELECT codigo FROM cnaes") == [("001",)]
    assert empty_db.get_processed_files(MONTH) == {"A.zip"}


def test_overlapping_run_for_another_month_cannot_be_published(empty_db: Database) -> None:
    execute(empty_db, "INSERT INTO cnaes (codigo) VALUES ('old')")
    other = Database(empty_db.database_url)
    try:
        empty_db.prepare_stage("cnaes", MONTH, discard=False)
        stage(empty_db, "Cnaes.zip", activity("001"))
        other.prepare_stage("cnaes", "2024-02", discard=False)
        stage(other, "Cnaes.zip", activity("002"), "2024-02")

        with pytest.raises(RuntimeError, match="Incomplete stage for cnaes, missing: 2024-01/Cnaes.zip"):
            empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["Cnaes.zip"], [])
        assert rows(empty_db, "SELECT codigo FROM cnaes") == [("old",)]
    finally:
        other.disconnect()


def test_publish_keeps_index_statistics_targets(empty_db: Database) -> None:
    execute(empty_db, "CREATE INDEX busca ON cnaes (lower(descricao))")
    execute(empty_db, "ALTER INDEX busca ALTER COLUMN 1 SET STATISTICS 500")
    empty_db.prepare_stage("cnaes", MONTH, discard=False)
    stage(empty_db, "Cnaes.zip", activity("001"))
    empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["Cnaes.zip"], [])
    assert rows(empty_db, "SELECT attstattarget::int FROM pg_attribute WHERE attrelid = 'busca'::regclass") == [(500,)]


def test_foreign_keys_block_a_replacement_before_staging(empty_db: Database) -> None:
    execute(empty_db, "INSERT INTO cnaes (codigo) VALUES ('001')")
    execute(empty_db, "CREATE TABLE favoritos (cnae TEXT REFERENCES cnaes (codigo))")
    execute(empty_db, "INSERT INTO favoritos VALUES ('001')")

    with pytest.raises(RuntimeError, match="Cannot replace cnaes: foreign keys in favoritos reference it"):
        empty_db.prepare_stage("cnaes", MONTH, discard=False)

    assert rows(empty_db, "SELECT cnae FROM favoritos") == [("001",)]
    assert rows(empty_db, "SELECT codigo FROM cnaes") == [("001",)]
    assert rows(empty_db, "SELECT to_regclass('stage_cnaes')") == [(None,)]


def test_loader_that_does_not_own_the_table_keeps_indexes_live(empty_db: Database) -> None:
    execute(empty_db, "CREATE INDEX busca ON cnaes (descricao)")
    execute(empty_db, "DROP ROLE IF EXISTS cnpj_loader_test")
    execute(empty_db, "CREATE ROLE cnpj_loader_test")
    try:
        execute(empty_db, "GRANT CREATE ON SCHEMA public TO cnpj_loader_test")
        execute(empty_db, "GRANT SELECT, INSERT ON cnaes TO cnpj_loader_test")
        execute(empty_db, "GRANT SELECT, INSERT, DELETE ON processed_files TO cnpj_loader_test")
        before = rows(empty_db, "SELECT 'busca'::regclass::oid")
        execute(empty_db, "SET ROLE cnpj_loader_test")
        with pytest.raises(RuntimeError, match="Cannot replace cnaes: the database role needs the TRUNCATE privilege"):
            empty_db.prepare_stage("cnaes", MONTH, discard=False)
        execute(empty_db, "RESET ROLE")
        execute(empty_db, "GRANT TRUNCATE ON cnaes TO cnpj_loader_test")
        execute(empty_db, "SET ROLE cnpj_loader_test")
        empty_db.prepare_stage("cnaes", MONTH, discard=False)
        stage(empty_db, "Cnaes.zip", activity("001"))
        empty_db.publish_stage("cnaes", MONTH, COLUMNS, ["Cnaes.zip"], [])
        execute(empty_db, "RESET ROLE")
        assert rows(empty_db, "SELECT codigo FROM cnaes") == [("001",)]
        assert rows(empty_db, "SELECT 'busca'::regclass::oid") == before
    finally:
        empty_db.connect().rollback()
        execute(empty_db, "RESET ROLE")
        execute(empty_db, "DROP OWNED BY cnpj_loader_test")
        execute(empty_db, "DROP ROLE cnpj_loader_test")


def replace_activities(db: Database) -> None:
    db.prepare_stage("cnaes", MONTH, discard=False)
    stage(db, "Cnaes.zip", activity("001"))
    db.publish_stage("cnaes", MONTH, COLUMNS, ["Cnaes.zip"], [])
    assert rows(db, "SELECT codigo, descricao FROM cnaes") == [("001", "New")]


def test_publish_keeps_partition_indexes(empty_db: Database) -> None:
    execute(empty_db, "ALTER TABLE cnaes RENAME TO modelo")
    execute(empty_db, "CREATE TABLE cnaes (LIKE modelo INCLUDING ALL) PARTITION BY HASH (codigo)")
    execute(empty_db, "CREATE TABLE cnaes_0 PARTITION OF cnaes FOR VALUES WITH (MODULUS 1, REMAINDER 0)")
    execute(empty_db, "CREATE INDEX busca ON cnaes (descricao)")
    query = (
        "SELECT indexrelid::regclass::text, indisvalid FROM pg_index WHERE indrelid = 'cnaes_0'::regclass ORDER BY 1"
    )
    indexes = rows(empty_db, query)
    assert indexes == [("cnaes_0_descricao_idx", True), ("cnaes_0_pkey", True)]

    replace_activities(empty_db)

    assert rows(empty_db, query) == indexes


def test_publish_into_an_attached_partition(empty_db: Database) -> None:
    execute(empty_db, "CREATE TABLE historico (LIKE cnaes INCLUDING DEFAULTS) PARTITION BY LIST (codigo)")
    execute(empty_db, "CREATE INDEX busca ON historico (descricao)")
    execute(empty_db, "ALTER TABLE historico ATTACH PARTITION cnaes DEFAULT")

    replace_activities(empty_db)

    assert rows(empty_db, "SELECT codigo FROM historico") == [("001",)]


def test_publish_checks_deferred_constraints_before_rebuilding_indexes(empty_db: Database) -> None:
    execute(empty_db, "CREATE TABLE nomes (nome TEXT PRIMARY KEY)")
    execute(empty_db, "INSERT INTO nomes VALUES ('New')")
    execute(empty_db, "CREATE INDEX busca ON cnaes (descricao)")
    execute(
        empty_db,
        "ALTER TABLE cnaes ADD FOREIGN KEY (descricao) REFERENCES nomes DEFERRABLE INITIALLY DEFERRED",
    )
    indexes = index_definitions(empty_db)

    replace_activities(empty_db)

    assert index_definitions(empty_db) == indexes


def test_missing_primary_key_blocks_a_replacement_before_staging(empty_db: Database) -> None:
    execute(empty_db, "ALTER TABLE cnaes DROP CONSTRAINT cnaes_pkey")
    with pytest.raises(RuntimeError, match="Cannot replace cnaes: it has no primary key"):
        empty_db.prepare_stage("cnaes", MONTH, discard=False)


def test_owner_that_cannot_create_in_the_table_schema_keeps_indexes_live(empty_db: Database) -> None:
    execute(empty_db, "CREATE INDEX busca ON cnaes (descricao)")
    execute(empty_db, "DROP ROLE IF EXISTS cnpj_owner_test")
    execute(empty_db, "CREATE ROLE cnpj_owner_test")
    try:
        execute(empty_db, "CREATE SCHEMA trabalho AUTHORIZATION cnpj_owner_test")
        execute(empty_db, "ALTER TABLE cnaes OWNER TO cnpj_owner_test")
        execute(empty_db, "GRANT SELECT, INSERT, DELETE ON processed_files TO cnpj_owner_test")
        before = rows(empty_db, "SELECT 'busca'::regclass::oid")
        execute(empty_db, "SET search_path = trabalho, public")
        execute(empty_db, "SET ROLE cnpj_owner_test")

        replace_activities(empty_db)

        assert rows(empty_db, "SELECT 'busca'::regclass::oid") == before
    finally:
        empty_db.connect().rollback()
        execute(empty_db, "RESET ROLE")
        execute(empty_db, "DROP OWNED BY cnpj_owner_test CASCADE")
        execute(empty_db, "DROP ROLE cnpj_owner_test")


def test_preparing_does_not_wait_for_readers(empty_db: Database) -> None:
    reader = Database(empty_db.database_url)
    try:
        with reader.connect().cursor() as cur:
            cur.execute("SELECT count(*) FROM cnaes")
            execute(empty_db, "SET lock_timeout = '1s'")
            assert empty_db.prepare_stage("cnaes", MONTH, discard=False) == set()
    finally:
        reader.disconnect()
