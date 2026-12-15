-- recipes/postgres/regimes_tributarios_detalhe.sql
--
-- recipeVersion: 1
--
-- Per-ECF-filing-group denormalization joining regimes_tributarios to company
-- cadastral data (empresas, naturezas_juridicas, portes_empresa) and
-- dados_simples via cnpj_basico. Preserves every source code and value from
-- both datasets alongside human-readable descriptions, with no derived
-- booleans and no value mutation.
--
-- Apply after both the monthly cadastral ingest (`just run`) and the ECF
-- ingest (`just run --ecf`) have completed. porte descriptions come from the
-- static domain-label table, so run reference_domain_labels first:
--     psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f recipes/postgres/reference_domain_labels.sql
--     psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f recipes/postgres/regimes_tributarios_detalhe.sql
--
-- Re-run after monthly or ECF refreshes to update.
--
-- Dependencies: reference_domain_labels.sql (portes_empresa).
--
-- Design choices:
--   - Grain is the composite primary key of regimes_tributarios:
--     (ano, cnpj, cnpj_da_scp, forma_de_tributacao).
--   - empresas, naturezas_juridicas, portes_empresa, and dados_simples are
--     each 1:1 on their join keys, so all four LEFT JOINs preserve the
--     regimes_tributarios row count exactly.
--   - LEFT JOIN throughout: ECF holds historical years back to 2015, so a
--     company present in an older ECF year may be absent from the current
--     monthly cadastral snapshot (or may have no dados_simples record). An
--     unmatched cnpj_basico keeps its ECF row with NULL cadastral columns.
--   - No value mutation: cnpj_da_scp keeps the non-SCP sentinel '0' as stored
--     in regimes_tributarios; unknown porte codes stay raw with NULL
--     porte_descricao.

BEGIN;

DROP TABLE IF EXISTS regimes_tributarios_detalhe;
CREATE TABLE regimes_tributarios_detalhe AS
SELECT
    rt.ano,
    rt.cnpj,
    rt.cnpj_basico,
    rt.cnpj_da_scp,
    rt.forma_de_tributacao,
    rt.quantidade_de_escrituracoes,
    -- empresas (company-level via cnpj_basico)
    e.razao_social,
    e.natureza_juridica,
    n.descricao AS natureza_juridica_descricao,
    e.capital_social,
    e.porte,
    pe.descricao AS porte_descricao,
    -- dados_simples (company-level via cnpj_basico)
    ds.opcao_pelo_simples,
    ds.data_opcao_pelo_simples,
    ds.data_exclusao_do_simples,
    ds.opcao_pelo_mei,
    ds.data_opcao_pelo_mei,
    ds.data_exclusao_do_mei
FROM regimes_tributarios rt
LEFT JOIN empresas e ON e.cnpj_basico = rt.cnpj_basico
LEFT JOIN naturezas_juridicas n ON n.codigo = e.natureza_juridica
LEFT JOIN portes_empresa pe ON pe.codigo = e.porte
LEFT JOIN dados_simples ds ON ds.cnpj_basico = rt.cnpj_basico;

-- Composite PK of regimes_tributarios is the grain: unique by construction.
CREATE UNIQUE INDEX IF NOT EXISTS idx_regimes_tributarios_detalhe_pk
    ON regimes_tributarios_detalhe (ano, cnpj, cnpj_da_scp, forma_de_tributacao);
CREATE INDEX IF NOT EXISTS idx_regimes_tributarios_detalhe_basico
    ON regimes_tributarios_detalhe (cnpj_basico);
CREATE INDEX IF NOT EXISTS idx_regimes_tributarios_detalhe_ano
    ON regimes_tributarios_detalhe (ano);
CREATE INDEX IF NOT EXISTS idx_regimes_tributarios_detalhe_forma
    ON regimes_tributarios_detalhe (forma_de_tributacao);

ANALYZE regimes_tributarios_detalhe;

COMMIT;
