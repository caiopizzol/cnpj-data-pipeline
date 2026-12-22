from datetime import date

import msgspec

from database import Database
from processor import process_file
from tests.integration.support import (
    EXPECTED_COUNTS,
    FIXTURES_DIR,
    PROCESSING_ORDER,
    count_rows,
    fetch_row,
)


class TestFullPipeline:
    """Verify ingest against prepared PostgreSQL fixtures."""

    def test_load_all_fixtures(self, empty_db: Database) -> None:
        """Process all fixtures in order and verify row counts."""
        for fixture_name in PROCESSING_ORDER:
            fixture_path = FIXTURES_DIR / fixture_name
            assert fixture_path.exists(), f"Missing fixture: {fixture_name}"

            for batch, table_name, columns in process_file(fixture_path, batch_size=500000):
                empty_db.bulk_upsert(batch, table_name, columns)

        for table, expected in EXPECTED_COUNTS.items():
            actual = count_rows(empty_db, table)
            assert actual == expected, f"{table}: expected {expected} rows, got {actual}"

    def test_upsert_idempotency(self, test_db: Database) -> None:
        """Loading the same data twice should not create duplicates."""
        counts_before = {table: count_rows(test_db, table) for table in EXPECTED_COUNTS}

        for fixture_name in PROCESSING_ORDER:
            fixture_path = FIXTURES_DIR / fixture_name
            for batch, table_name, columns in process_file(fixture_path, batch_size=500000):
                test_db.bulk_upsert(batch, table_name, columns)

        for table, before in counts_before.items():
            after = count_rows(test_db, table)
            assert after == before, f"{table}: {before} rows before, {after} after (duplicates created)"

    def test_data_integrity(self, test_db: Database) -> None:
        """Verify data was loaded correctly — spot check key fields."""
        with test_db.connect().cursor() as cur:
            cur.execute("SELECT codigo FROM cnaes LIMIT 1")
            codigo = fetch_row(cur)[0]
            assert isinstance(codigo, str) and len(codigo) == 7, f"CNAE code wrong length: {codigo}"

            cur.execute("SELECT DISTINCT pais FROM estabelecimentos WHERE pais IS NOT NULL LIMIT 5")
            for (pais,) in msgspec.convert(cur.fetchall(), type=list[tuple[str]]):
                assert len(pais) == 3, f"Country code not padded: {pais}"

            cur.execute("SELECT capital_social FROM empresas WHERE capital_social IS NOT NULL LIMIT 1")
            capital = fetch_row(cur)[0]
            assert isinstance(capital, float), f"Capital social not float: {capital}"

            cur.execute("""
                SELECT cnpj_basico, data_situacao_cadastral
                FROM estabelecimentos
                WHERE cnpj_basico IN ('07163346', '13810056')
                  AND cnpj_ordem = '0001'
                ORDER BY cnpj_basico
            """)
            assert cur.fetchall() == [("07163346", None), ("13810056", date(2016, 11, 25))]
