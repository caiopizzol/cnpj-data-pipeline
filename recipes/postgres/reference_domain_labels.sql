-- recipeVersion: 2
-- Dependencies: none.
-- The monthly files omit these dictionaries. The partner and age labels paraphrase the Receita layout.
-- SERPRO omits porte 00 and includes situacao_cadastral 05, which can appear outside the monthly layout.

BEGIN;

DROP TABLE IF EXISTS portes_empresa;
CREATE TABLE portes_empresa (
    codigo      text PRIMARY KEY,
    descricao   text NOT NULL,
    source_kind text NOT NULL,
    source_url  text NOT NULL
);
INSERT INTO portes_empresa (codigo, descricao, source_kind, source_url) VALUES
    ('00', 'NÃO INFORMADO',            'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('01', 'Microempresa',             'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/porte_empresa.csv'),
    ('03', 'Empresa de Pequeno Porte', 'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/porte_empresa.csv'),
    ('05', 'Demais',                   'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/porte_empresa.csv');

DROP TABLE IF EXISTS situacoes_cadastrais;
CREATE TABLE situacoes_cadastrais (
    codigo      text PRIMARY KEY,
    descricao   text NOT NULL,
    source_kind text NOT NULL,
    source_url  text NOT NULL
);
INSERT INTO situacoes_cadastrais (codigo, descricao, source_kind, source_url) VALUES
    ('01', 'Nula',              'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/situacao_cadastral.csv'),
    ('02', 'Ativa',             'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/situacao_cadastral.csv'),
    ('03', 'Suspensa',          'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/situacao_cadastral.csv'),
    ('04', 'Inapta',            'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/situacao_cadastral.csv'),
    ('05', 'Ativa Não Regular', 'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/situacao_cadastral.csv'),
    ('08', 'Baixada',           'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/situacao_cadastral.csv');

DROP TABLE IF EXISTS indicadores_matriz_filial;
CREATE TABLE indicadores_matriz_filial (
    codigo      integer PRIMARY KEY,
    descricao   text NOT NULL,
    source_kind text NOT NULL,
    source_url  text NOT NULL
);
INSERT INTO indicadores_matriz_filial (codigo, descricao, source_kind, source_url) VALUES
    (1, 'Matriz', 'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/indicador_matriz.csv'),
    (2, 'Filial', 'serpro_dominio', 'https://bcadastros.serpro.gov.br/documentacao/dominios/pj/indicador_matriz.csv');

DROP TABLE IF EXISTS identificadores_socio;
CREATE TABLE identificadores_socio (
    codigo      text PRIMARY KEY,
    descricao   text NOT NULL,
    source_kind text NOT NULL,
    source_url  text NOT NULL
);
INSERT INTO identificadores_socio (codigo, descricao, source_kind, source_url) VALUES
    ('1', 'Pessoa Jurídica', 'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('2', 'Pessoa Física',   'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('3', 'Estrangeiro',     'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf');

DROP TABLE IF EXISTS faixas_etarias;
CREATE TABLE faixas_etarias (
    codigo      text PRIMARY KEY,
    descricao   text NOT NULL,
    source_kind text NOT NULL,
    source_url  text NOT NULL
);
INSERT INTO faixas_etarias (codigo, descricao, source_kind, source_url) VALUES
    ('0', 'Não se aplica',     'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('1', '0 a 12 anos',       'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('2', '13 a 20 anos',      'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('3', '21 a 30 anos',      'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('4', '31 a 40 anos',      'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('5', '41 a 50 anos',      'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('6', '51 a 60 anos',      'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('7', '61 a 70 anos',      'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('8', '71 a 80 anos',      'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf'),
    ('9', 'Maiores de 80 anos', 'receita_layout', 'https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf');

ANALYZE portes_empresa;
ANALYZE situacoes_cadastrais;
ANALYZE indicadores_matriz_filial;
ANALYZE identificadores_socio;
ANALYZE faixas_etarias;

COMMIT;
