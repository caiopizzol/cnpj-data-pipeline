-- recipeVersion: 1
-- Dependencies: monthly load, ECF load and reference_domain_labels.sql.
-- An older filing can refer to a company missing from the current registry.
-- A '0' in cnpj_da_scp means no SCP. Treat a NULL Simples option as unknown.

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
    e.razao_social,
    e.natureza_juridica,
    n.descricao AS natureza_juridica_descricao,
    e.capital_social,
    e.porte,
    pe.descricao AS porte_descricao,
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
