-- recipeVersion: 1
-- Dependencies: monthly motivos, paises and qualificacoes_socios.
-- Give monthly descriptions precedence when official sources disagree.

BEGIN;

DROP TABLE IF EXISTS motivos_enriched;
CREATE TABLE motivos_enriched AS
SELECT
    m.codigo,
    m.descricao,
    'receita_monthly'::text AS source_kind,
    NULL::text              AS source_url,
    false                   AS is_supplemental,
    'high'::text            AS confidence,
    NULL::text              AS notes
FROM motivos m
UNION ALL
SELECT
    s.codigo, s.descricao,
    'serpro_dominio'::text AS source_kind,
    'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/motivo_situacao_cadastral.csv'::text AS source_url,
    true AS is_supplemental,
    s.confidence, s.notes
FROM (
    VALUES
    ('32', 'Inexistente De Fato – Ade/Cosar', 'high',
     'Ausente do Motivos.csv mensal; presente na tabela de domínio SERPRO. Código 15 = "Inexistente De Fato"; 32 é a variante ADE/COSAR.')
) AS s(codigo, descricao, confidence, notes)
WHERE NOT EXISTS (SELECT 1 FROM motivos m WHERE m.codigo = s.codigo);
ALTER TABLE motivos_enriched ADD PRIMARY KEY (codigo);

-- SERPRO omits leading zeroes. Pad country codes to three digits to match the monthly data.
DROP TABLE IF EXISTS paises_enriched;
CREATE TABLE paises_enriched AS
SELECT
    p.codigo,
    p.descricao,
    'receita_monthly'::text AS source_kind,
    NULL::text              AS source_url,
    false                   AS is_supplemental,
    'high'::text            AS confidence,
    NULL::text              AS notes
FROM paises p
UNION ALL
SELECT
    s.codigo, s.descricao,
    'serpro_dominio'::text AS source_kind,
    'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/pais.csv'::text AS source_url,
    true AS is_supplemental,
    s.confidence, s.notes
FROM (
    VALUES
    ('015', 'ALAND, ILHAS', 'high', NULL),
    ('042', 'ANTÁRTICA', 'high', NULL),
    ('150', 'JERSEY, ILHA DO CANAL', 'medium',
     'SERPRO rotula "Jersey"; a tabela Siscomex/ME rotula "Guernsey" o mesmo código. Validade do código alta; rótulo divergente entre fontes.'),
    ('151', 'CANÁRIAS, ILHAS', 'high', NULL),
    ('200', 'CURACAO', 'high', NULL),
    ('321', 'GUERNSEY', 'high', NULL),
    ('359', 'MAN, ILHA DE', 'high', NULL),
    ('367', 'INGLATERRA', 'high', NULL),
    ('393', 'JERSEY', 'high', NULL),
    ('449', 'MACEDÔNIA, ANT.REP.IUGOSLAVA', 'high', NULL),
    ('498', 'MONTENEGRO', 'high', NULL),
    ('578', 'PALESTINA', 'high', NULL),
    ('678', 'SAINT KITTS E NEVIS', 'high', NULL),
    ('693', 'SAO BARTOLOMEU', 'high', NULL),
    ('699', 'SÃO MARTINHO, ILHA DE (PARTE HOLANDESA)', 'high', NULL),
    ('737', 'SERVIA', 'high', NULL),
    ('755', 'SVALBARD E JAN MAYEN', 'high', NULL),
    ('994', 'A DESIGNAR', 'high', 'Placeholder administrativo ("a designar"), não um país real.')
) AS s(codigo, descricao, confidence, notes)
WHERE NOT EXISTS (SELECT 1 FROM paises p WHERE p.codigo = s.codigo);
ALTER TABLE paises_enriched ADD PRIMARY KEY (codigo);

-- Receita lists qualification 36 as retired. It can still occur in historical records.
DROP TABLE IF EXISTS qualificacoes_socios_enriched;
CREATE TABLE qualificacoes_socios_enriched AS
SELECT
    q.codigo,
    q.descricao,
    'receita_monthly'::text AS source_kind,
    NULL::text              AS source_url,
    false                   AS is_supplemental,
    'high'::text            AS confidence,
    NULL::text              AS notes
FROM qualificacoes_socios q
UNION ALL
SELECT
    s.codigo, s.descricao,
    'receita_ods'::text AS source_kind,
    'https://www.gov.br/receitafederal/pt-br/assuntos/orientacao-tributaria/cadastros/cnpj/tabela-de-qualificacao-do-socio-representante.ods'::text AS source_url,
    true AS is_supplemental,
    s.confidence, s.notes
FROM (
    VALUES
    ('36', 'Gerente-Delegado', 'high',
     'Código legado (COLETADO ATUALMENTE="Não" na tabela ODS oficial da Receita); ausente das CSVs de coleta atuais do SERPRO. Corroborado pela norma idArquivoBinario=18132.')
) AS s(codigo, descricao, confidence, notes)
WHERE NOT EXISTS (SELECT 1 FROM qualificacoes_socios q WHERE q.codigo = s.codigo);
ALTER TABLE qualificacoes_socios_enriched ADD PRIMARY KEY (codigo);

ANALYZE motivos_enriched;
ANALYZE paises_enriched;
ANALYZE qualificacoes_socios_enriched;

COMMIT;
