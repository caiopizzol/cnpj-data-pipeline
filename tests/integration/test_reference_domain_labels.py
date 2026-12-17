import pytest

from database import Database
from tests.integration.support import (
    RECIPES_DIR,
    count_rows,
    fetch_row,
)


@pytest.mark.usefixtures("reference_domain_labels")
class TestRecipeDomainLabels:
    """Verify reference domain labels against prepared PostgreSQL fixtures."""

    RECIPE_PATH = RECIPES_DIR / "reference_domain_labels.sql"

    LABEL_TABLES = (
        "portes_empresa",
        "situacoes_cadastrais",
        "indicadores_matriz_filial",
        "identificadores_socio",
        "faixas_etarias",
    )

    def test_socio_label_provenance_is_receita_layout(self, test_db: Database) -> None:
        """The sócio enums have no SERPRO domain CSV, so every row is sourced
        from the Receita CNPJ layout PDF."""
        for table in ("identificadores_socio", "faixas_etarias"):
            with test_db.connect().cursor() as cur:
                cur.execute(
                    f"SELECT count(*) FROM {table} "
                    "WHERE source_kind <> 'receita_layout' "
                    "OR source_url <> 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'"
                )
                assert fetch_row(cur)[0] == 0, f"{table} has non-receita_layout provenance"

    def test_codigo_is_unique_primary_key(self, test_db: Database) -> None:
        """codigo is the PK of every label table, so no code may appear twice."""
        for table in self.LABEL_TABLES:
            with test_db.connect().cursor() as cur:
                cur.execute(f"SELECT codigo, COUNT(*) FROM {table} GROUP BY codigo HAVING COUNT(*) > 1")
                assert cur.fetchall() == [], f"{table} has duplicate codigo"

    def test_idempotent(self, test_db: Database) -> None:
        """Re-running the recipe drops+recreates without error, same counts."""
        sql = self.RECIPE_PATH.read_text(encoding="utf-8")
        counts_before = {t: count_rows(test_db, t) for t in self.LABEL_TABLES}
        with test_db.connect().cursor() as cur:
            cur.execute(sql)
        test_db.connect().commit()
        for table, before in counts_before.items():
            assert count_rows(test_db, table) == before, f"{table} row count changed on re-run"
