-- recipeVersion: 1
-- Dependencies: reference_domains_enriched.sql and reference_domain_labels.sql after the monthly load.
-- Masked CPFs can coincide within one company.

BEGIN;

DROP TABLE IF EXISTS socios_detalhe;
CREATE TABLE socios_detalhe AS
SELECT
    s.socio_id,
    s.cnpj_basico,
    s.identificador_de_socio,
    ids.descricao AS identificador_de_socio_descricao,
    s.nome_socio,
    s.cnpj_cpf_do_socio,
    s.qualificacao_do_socio,
    q1.descricao AS qualificacao_do_socio_descricao,
    s.data_entrada_sociedade,
    s.pais,
    p.descricao AS pais_descricao,
    s.representante_legal,
    s.nome_do_representante,
    s.qualificacao_do_representante_legal,
    q2.descricao AS qualificacao_do_representante_legal_descricao,
    s.faixa_etaria,
    fe.descricao AS faixa_etaria_descricao
FROM socios s
LEFT JOIN identificadores_socio ids ON ids.codigo = s.identificador_de_socio
LEFT JOIN qualificacoes_socios_enriched q1 ON q1.codigo = s.qualificacao_do_socio
LEFT JOIN paises_enriched p ON p.codigo = s.pais
LEFT JOIN qualificacoes_socios_enriched q2 ON q2.codigo = s.qualificacao_do_representante_legal
LEFT JOIN faixas_etarias fe ON fe.codigo = s.faixa_etaria;

CREATE UNIQUE INDEX IF NOT EXISTS idx_socios_detalhe_socio_id ON socios_detalhe (socio_id);
CREATE INDEX IF NOT EXISTS idx_socios_detalhe_basico ON socios_detalhe (cnpj_basico);

ANALYZE socios_detalhe;

COMMIT;
