"""Complete recipe outputs from small, synthetic source tables."""

import json

import msgspec
import pytest
from psycopg2 import sql

from database import Database
from tests.expect import Expect
from tests.integration.support import RECIPES_DIR, apply_recipe

REFERENCE = """INSERT INTO motivos (codigo, descricao) VALUES ('00', 'Sem motivo');
INSERT INTO paises (codigo, descricao) VALUES ('076', 'Brasil');
INSERT INTO qualificacoes_socios (codigo, descricao) VALUES ('05', 'Administrador');"""

COMPANIES = """INSERT INTO naturezas_juridicas (codigo, descricao) VALUES ('2062', 'Sociedade Empresária Limitada');
INSERT INTO empresas (cnpj_basico, razao_social, natureza_juridica, qualificacao_responsavel, capital_social, porte)
VALUES ('99000001', 'EMPRESA TESTE MOTIVO 32 LTDA', '2062', '05', 1000, '01'),
       ('99000002', 'EMPRESA TESTE PAIS 150 LTDA', '2062', '36', 999999999999, '00'),
       ('99000005', 'EMPRESA TESTE PORTE 07 SITUACAO 07 LTDA', NULL, NULL, NULL, '07');
INSERT INTO dados_simples (cnpj_basico, opcao_pelo_simples, opcao_pelo_mei, data_exclusao_do_mei)
VALUES ('99000001', 'S', 'N', '2024-12-31'), ('13113070', 'S', 'S', NULL);"""

LOCATIONS = """INSERT INTO estabelecimentos (cnpj_basico, cnpj_ordem, cnpj_dv, identificador_matriz_filial,
    situacao_cadastral, motivo_situacao_cadastral, pais, cep, uf, cnae_fiscal_secundaria)
VALUES ('99000001', '0001', '00', 1, '02', '32', '076', '01001000', 'SP', ' 0111301,,0111301, 9999999 '),
       ('99000001', '0002', '01', 2, '05', '00', '994', '00000000', 'EX', NULL),
       ('99000002', '0001', '00', 1, '02', NULL, '150', NULL, 'EX', ' '),
       ('99000005', '0001', '00', 3, '07', '99', '008', 'abc', 'SP', NULL);"""

DESCRIPTIONS = """INSERT INTO municipios (codigo, descricao) VALUES ('7107', 'São Paulo');
INSERT INTO cnaes (codigo, descricao) VALUES ('0111301', 'Cultivo de arroz');
UPDATE estabelecimentos SET municipio = '7107', cnae_fiscal_principal = '0111301',
    data_inicio_atividade = '2020-02-29' WHERE cnpj_basico = '99000001';"""

PARTNERS = """INSERT INTO socios (socio_id, cnpj_basico, identificador_de_socio, cnpj_cpf_do_socio,
    qualificacao_do_socio, pais, representante_legal, qualificacao_do_representante_legal, faixa_etaria)
VALUES
  ('00000000-0000-0000-0000-000000000001', '99000001', '1', '99000002000100', '05', '076', '***000000**', '00', '0'),
  ('00000000-0000-0000-0000-000000000002', '99000001', '2', '***123456**', '36', '150', '***123456**', '36', '6'),
  ('00000000-0000-0000-0000-000000000003', '99000001', '3', '00000000000000', NULL, '008', NULL, NULL, '9');"""

FILINGS = """INSERT INTO regimes_tributarios (ano, cnpj, cnpj_basico, cnpj_da_scp, forma_de_tributacao,
    quantidade_de_escrituracoes)
VALUES (2024, '99000001000100', '99000001', '0', 'LUCRO REAL', 1),
       (2024, '99000001000100', '99000001', '03477793000122', 'LUCRO REAL', 2),
       (2025, '99000002000100', '99000002', '0', 'IMUNE DE IRPJ', 2),
       (2024, '99000005000100', '99000005', '0', 'LUCRO REAL', 1),
       (2024, '13113070000100', '13113070', '0', 'LUCRO REAL', 1),
       (2024, '88888888000100', '88888888', '0', 'LUCRO REAL', 1);"""

DIVISIONS = """INSERT INTO cnaes (codigo, descricao)
SELECT lpad(n::text, 2, '0') || '11301', 'Teste' FROM generate_series(0, 99) AS n;"""

LABELS = "reference_domain_labels"
ENRICHED = "reference_domains_enriched"
SCENARIOS: dict[str, tuple[list[str], list[str]]] = {
    LABELS: ([], []),
    ENRICHED: ([REFERENCE], []),
    "cnaes_hierarquia": ([DIVISIONS], []),
    "cnae_secundaria_exploded": ([LOCATIONS], []),
    "data_quality_flags": ([REFERENCE, COMPANIES, LOCATIONS], [ENRICHED]),
    "empresa_detalhe": ([REFERENCE, COMPANIES, LOCATIONS, DESCRIPTIONS], [ENRICHED, LABELS]),
    "socios_detalhe": ([REFERENCE, PARTNERS], [ENRICHED, LABELS]),
    "socios_quality_flags": ([REFERENCE, PARTNERS], [ENRICHED]),
    "regimes_tributarios_detalhe": ([COMPANIES, FILINGS], [LABELS]),
}


def tables(db: Database) -> set[str]:
    with db.connect().cursor() as cur:
        cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        return {name for (name,) in msgspec.convert(cur.fetchall(), type=list[tuple[str]])}


def table_text(db: Database, table: str) -> str:
    with db.connect().cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position
        """,
            (table,),
        )
        columns = msgspec.convert(cur.fetchall(), type=list[tuple[str, str]])
        cur.execute(
            sql.SQL('SELECT * FROM {} t ORDER BY row_to_json(t)::text COLLATE "C"').format(sql.Identifier(table))
        )
        rows: list[tuple[object, ...]] = cur.fetchall()
    lines = [f"{table} ({len(rows)} rows)"]
    if len(columns) > 7:
        for index, (name, kind) in enumerate(columns):
            values = [row[index] for row in rows]
            lines.append(f"{name} ({kind}) = {json.dumps(values, default=str, ensure_ascii=False)}")
    else:
        lines.append(", ".join(f"{name} ({kind})" for name, kind in columns))
        lines.extend(json.dumps(row, ensure_ascii=False, default=str) for row in rows)
    return "\n".join(lines) + "\n"


def test_every_recipe_has_a_scenario() -> None:
    assert set(SCENARIOS) == {path.stem for path in RECIPES_DIR.glob("*.sql")}


@pytest.mark.parametrize("recipe", SCENARIOS)
def test_recipe_output(empty_db: Database, recipe: str, expect: Expect) -> None:
    inputs, prerequisites = SCENARIOS[recipe]
    with empty_db.connect().cursor() as cur:
        for statement in inputs:
            cur.execute(statement)
    empty_db.connect().commit()
    for prerequisite in prerequisites:
        apply_recipe(empty_db, prerequisite)
    before = tables(empty_db)
    apply_recipe(empty_db, recipe)
    outputs = sorted(tables(empty_db) - before)
    assert outputs
    setup = [*inputs, *(f"Apply {name}" for name in [*prerequisites, recipe])]
    expect(f"recipes/{recipe}", "\n".join(setup) + "\n\n" + "\n".join(table_text(empty_db, t) for t in outputs))
