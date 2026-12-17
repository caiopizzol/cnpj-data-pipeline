import pytest

from database import Database
from tests.integration.support import (
    apply_recipe,
    count_rows,
    fetch_row,
)


@pytest.mark.usefixtures("cnaes_hierarquia")
class TestRecipeCnaesHierarquia:
    """Verify cnaes hierarquia against prepared PostgreSQL fixtures."""

    def test_row_count_matches_cnaes(self, test_db: Database) -> None:
        """Grain is one row per cnaes.codigo - same cardinality as cnaes."""
        expected = count_rows(test_db, "cnaes")
        got = count_rows(test_db, "cnaes_hierarquia")
        assert got > 0, "cnaes_hierarquia is empty (was cnaes loaded?)"
        assert got == expected, f"cnaes_hierarquia ({got}) != cnaes ({expected})"

    def test_known_example(self, test_db: Database) -> None:
        """Issue #94 contract: 0111301 -> divisao 01, grupo 011, classe 0111-3, secao A."""
        with test_db.connect().cursor() as cur:
            cur.execute(
                "SELECT divisao, grupo, classe, secao FROM cnaes_hierarquia WHERE codigo = %s",
                ("0111301",),
            )
            row = fetch_row(cur)
        assert row is not None, "0111301 missing from cnaes_hierarquia"
        assert row == ("01", "011", "0111-3", "A"), f"unexpected derivation for 0111301: {row}"

    def test_substring_fields_match_codigo(self, test_db: Database) -> None:
        """divisao/grupo/classe are pure substrings of the 7-digit codigo."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) FROM cnaes_hierarquia
                WHERE divisao <> left(codigo, 2)
                   OR grupo <> left(codigo, 3)
                   OR classe <> left(codigo, 4) || '-' || substr(codigo, 5, 1)
            """)
            bad = fetch_row(cur)[0]
        assert bad == 0, f"{bad} rows have substring fields inconsistent with codigo"

    def test_secao_never_null_for_real_codes(self, test_db: Database) -> None:
        """Every real RFB CNAE code belongs to an official divisão, so secao
        must be non-NULL for all fixture rows."""
        with test_db.connect().cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM cnaes_hierarquia WHERE secao IS NULL")
            nulls = fetch_row(cur)[0]
        assert nulls == 0, f"{nulls} rows have NULL secao - a divisão is missing from the official map"

    def test_secao_is_constant_within_each_divisao(self, test_db: Database) -> None:
        """All subclasses in a division share the section recorded for that division."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT divisao, array_agg(DISTINCT secao)
                FROM cnaes_hierarquia
                GROUP BY divisao
                HAVING COUNT(DISTINCT secao) > 1
            """)
            assert cur.fetchall() == []

    def test_codigo_is_unique(self, test_db: Database) -> None:
        """codigo is the natural key - one row per subclasse."""
        with test_db.connect().cursor() as cur:
            cur.execute("SELECT COUNT(*), COUNT(DISTINCT codigo) FROM cnaes_hierarquia")
            total, distinct = fetch_row(cur)
        assert total == distinct, f"codigo not unique: {total} rows, {distinct} distinct"

    def test_idempotent(self, test_db: Database) -> None:
        """Re-running drops+recreates without error and yields the same count."""
        before = count_rows(test_db, "cnaes_hierarquia")
        apply_recipe(test_db, "cnaes_hierarquia")
        after = count_rows(test_db, "cnaes_hierarquia")
        assert before == after, f"row count changed on re-run: {before} -> {after}"
