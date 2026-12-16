import pytest

from database import Database
from tests.integration.support import (
    RECIPES_DIR,
    count_rows,
    fetch_row,
)


@pytest.mark.usefixtures("regimes_tributarios_detalhe")
class TestRecipeRegimesTributariosDetalhe:
    """Verify regimes_tributarios_detalhe against prepared PostgreSQL fixtures."""

    RECIPE_PATH = RECIPES_DIR / "regimes_tributarios_detalhe.sql"

    def test_recipe_executes(self, test_db: Database) -> None:
        """The recipe SQL should parse and create regimes_tributarios_detalhe."""
        with test_db.connect().cursor() as cur:
            cur.execute("SELECT 1 FROM information_schema.tables WHERE table_name = 'regimes_tributarios_detalhe'")
            assert cur.fetchone() is not None, "regimes_tributarios_detalhe table not created"

    def test_row_count_matches_regimes_tributarios(self, test_db: Database) -> None:
        """All four LEFT JOINs are 1:1 on their keys, preserving the exact ECF row count."""
        source = count_rows(test_db, "regimes_tributarios")
        detalhe = count_rows(test_db, "regimes_tributarios_detalhe")
        assert detalhe > 0, "regimes_tributarios_detalhe is empty"
        assert detalhe == source, f"regimes_tributarios_detalhe ({detalhe}) != regimes_tributarios ({source})"

    def test_composite_key_is_unique(self, test_db: Database) -> None:
        """The regimes_tributarios composite PK is the grain and must stay unique."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT ano, cnpj, cnpj_da_scp, forma_de_tributacao, COUNT(*)
                FROM regimes_tributarios_detalhe
                GROUP BY ano, cnpj, cnpj_da_scp, forma_de_tributacao
                HAVING COUNT(*) > 1
            """)
            assert cur.fetchall() == [], "regimes_tributarios_detalhe has duplicate primary keys"

    def test_joins_empresas_and_reference_descriptions(self, test_db: Database) -> None:
        """Matched companies resolve razao_social, natureza_juridica_descricao, and porte_descricao."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT ano, cnpj_da_scp, forma_de_tributacao, quantidade_de_escrituracoes,
                       razao_social, natureza_juridica, natureza_juridica_descricao, porte, porte_descricao
                FROM regimes_tributarios_detalhe
                WHERE cnpj_basico = '99000001'
                ORDER BY cnpj_da_scp
            """)
            rows = cur.fetchall()

        company = ("EMPRESA TESTE MOTIVO 32 LTDA", "2062", "Sociedade Empresária Limitada", "01", "Microempresa")
        assert rows == [
            (2024, "0", "LUCRO REAL", 1, *company),
            (2024, "03477793000122", "LUCRO REAL", 2, *company),
        ]

    def test_joins_pipe_delimited_imunes_e_isentas_with_filing_count(self, test_db: Database) -> None:
        """12-column pipe Imunes e Isentas rows carry aggregated filing counts and join to empresas."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT ano, forma_de_tributacao, quantidade_de_escrituracoes, razao_social
                FROM regimes_tributarios_detalhe
                WHERE cnpj_basico = '99000002'
            """)
            assert fetch_row(cur) == (2025, "IMUNE DE IRPJ", 2, "EMPRESA TESTE PAIS 150 LTDA")

    def test_unknown_porte_keeps_row_with_null_descricao(self, test_db: Database) -> None:
        """Unknown porte code ('07') is preserved verbatim with a NULL porte_descricao."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT razao_social, porte, porte_descricao
                FROM regimes_tributarios_detalhe
                WHERE cnpj_basico = '99000005'
            """)
            assert fetch_row(cur) == ("EMPRESA TESTE PORTE 07 SITUACAO 07 LTDA", "07", None)

    def test_joins_dados_simples_independently_of_empresas(self, test_db: Database) -> None:
        """dados_simples joins by cnpj_basico even when the company is absent from empresas."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT razao_social, opcao_pelo_simples, opcao_pelo_mei
                FROM regimes_tributarios_detalhe
                WHERE cnpj_basico = '13113070'
            """)
            assert fetch_row(cur) == (None, "S", "S")

    def test_unmatched_historical_company_preserves_ecf_row(self, test_db: Database) -> None:
        """An ECF row absent from empresas and dados_simples survives with NULL cadastral columns."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT ano, cnpj, forma_de_tributacao, razao_social, opcao_pelo_simples
                FROM regimes_tributarios_detalhe
                WHERE cnpj_basico = '88888888'
            """)
            assert fetch_row(cur) == (2024, "88888888000100", "LUCRO REAL", None, None)

    def test_no_value_mutation_of_raw_columns(self, test_db: Database) -> None:
        """All regimes_tributarios columns pass through verbatim."""
        with test_db.connect().cursor() as cur:
            cur.execute("""
                SELECT COUNT(*)
                FROM regimes_tributarios_detalhe d
                FULL JOIN regimes_tributarios rt USING (ano, cnpj, cnpj_da_scp, forma_de_tributacao)
                WHERE d.ano IS NULL OR rt.ano IS NULL
                   OR d.cnpj_basico IS DISTINCT FROM rt.cnpj_basico
                   OR d.quantidade_de_escrituracoes IS DISTINCT FROM rt.quantidade_de_escrituracoes
            """)
            assert fetch_row(cur)[0] == 0, "a raw regimes_tributarios column was mutated"

    def test_idempotent(self, test_db: Database) -> None:
        """Re-running the recipe drops+recreates without error and keeps the same row count."""
        sql = self.RECIPE_PATH.read_text()
        count_before = count_rows(test_db, "regimes_tributarios_detalhe")
        with test_db.connect().cursor() as cur:
            cur.execute(sql)
        test_db.connect().commit()
        count_after = count_rows(test_db, "regimes_tributarios_detalhe")
        assert count_before == count_after, f"Re-running recipe changed row count: {count_before} -> {count_after}"
