-- Dependencies: reference_domains_enriched.sql and reference_domain_labels.sql after the monthly load.
-- Historical codes may lack a current description. Keep those establishments in the result.
-- Count distinct cnpj_basico for company totals. Simples values repeat across establishments.
-- For individual codes in the comma-separated CNAE list, use cnae_secundaria_exploded.sql.

BEGIN;

DROP TABLE IF EXISTS empresa_detalhe;
CREATE TABLE empresa_detalhe AS
SELECT
    e.cnpj_basico,
    s.cnpj_ordem,
    s.cnpj_dv,
    e.cnpj_basico || s.cnpj_ordem || s.cnpj_dv AS cnpj,
    e.razao_social,
    e.natureza_juridica,
    n.descricao AS natureza_juridica_descricao,
    e.qualificacao_responsavel,
    qr.descricao AS qualificacao_responsavel_descricao,
    e.capital_social,
    e.porte,
    pe.descricao AS porte_descricao,
    e.ente_federativo_responsavel,
    s.nome_fantasia,
    s.identificador_matriz_filial,
    mf.descricao AS identificador_matriz_filial_descricao,
    s.situacao_cadastral,
    sc.descricao AS situacao_cadastral_descricao,
    s.data_situacao_cadastral,
    s.motivo_situacao_cadastral,
    mo.descricao AS motivo_situacao_cadastral_descricao,
    s.nome_cidade_exterior,
    s.pais,
    p.descricao AS pais_descricao,
    s.data_inicio_atividade,
    s.cnae_fiscal_principal,
    c.descricao AS cnae_fiscal_principal_descricao,
    s.cnae_fiscal_secundaria,
    s.tipo_logradouro,
    s.logradouro,
    s.numero,
    s.complemento,
    s.bairro,
    s.cep,
    s.uf,
    s.municipio,
    m.descricao AS municipio_nome,
    s.ddd_1,
    s.telefone_1,
    s.ddd_2,
    s.telefone_2,
    s.ddd_fax,
    s.fax,
    s.correio_eletronico,
    s.situacao_especial,
    s.data_situacao_especial,
    ds.opcao_pelo_simples,
    ds.data_opcao_pelo_simples,
    ds.data_exclusao_do_simples,
    ds.opcao_pelo_mei,
    ds.data_opcao_pelo_mei,
    ds.data_exclusao_do_mei
FROM empresas e
JOIN estabelecimentos s USING (cnpj_basico)
LEFT JOIN cnaes c ON c.codigo = s.cnae_fiscal_principal
LEFT JOIN municipios m ON m.codigo = s.municipio
LEFT JOIN motivos_enriched mo ON mo.codigo = s.motivo_situacao_cadastral
LEFT JOIN paises_enriched p ON p.codigo = s.pais
LEFT JOIN qualificacoes_socios_enriched qr ON qr.codigo = e.qualificacao_responsavel
LEFT JOIN naturezas_juridicas n ON n.codigo = e.natureza_juridica
LEFT JOIN portes_empresa pe ON pe.codigo = e.porte
LEFT JOIN situacoes_cadastrais sc ON sc.codigo = s.situacao_cadastral
LEFT JOIN indicadores_matriz_filial mf ON mf.codigo = s.identificador_matriz_filial
LEFT JOIN dados_simples ds ON ds.cnpj_basico = e.cnpj_basico;

CREATE INDEX IF NOT EXISTS idx_empresa_detalhe_uf ON empresa_detalhe (uf);
CREATE INDEX IF NOT EXISTS idx_empresa_detalhe_municipio ON empresa_detalhe (municipio);
CREATE INDEX IF NOT EXISTS idx_empresa_detalhe_cnae ON empresa_detalhe (cnae_fiscal_principal);
CREATE INDEX IF NOT EXISTS idx_empresa_detalhe_situacao ON empresa_detalhe (situacao_cadastral);
CREATE INDEX IF NOT EXISTS idx_empresa_detalhe_cnpj ON empresa_detalhe (cnpj);
CREATE INDEX IF NOT EXISTS idx_empresa_detalhe_basico ON empresa_detalhe (cnpj_basico);

ANALYZE empresa_detalhe;

COMMIT;
