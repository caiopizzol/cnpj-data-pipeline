-- recipeVersion: 1
-- Dependencies: monthly estabelecimentos.
-- Repeated codes may be significant to consumers auditing the source.

BEGIN;

DROP TABLE IF EXISTS cnae_secundaria_exploded;
CREATE TABLE cnae_secundaria_exploded AS
SELECT
    e.cnpj_basico,
    e.cnpj_ordem,
    e.cnpj_dv,
    e.cnpj_basico || e.cnpj_ordem || e.cnpj_dv AS cnpj,
    trim(code.raw_code) AS cnae_codigo
FROM estabelecimentos e
CROSS JOIN LATERAL unnest(string_to_array(e.cnae_fiscal_secundaria, ',')) AS code(raw_code)
WHERE e.cnae_fiscal_secundaria IS NOT NULL
  AND trim(code.raw_code) <> '';

CREATE INDEX IF NOT EXISTS idx_cnae_secundaria_exploded_codigo
    ON cnae_secundaria_exploded (cnae_codigo);
CREATE INDEX IF NOT EXISTS idx_cnae_secundaria_exploded_cnpj
    ON cnae_secundaria_exploded (cnpj);
CREATE INDEX IF NOT EXISTS idx_cnae_secundaria_exploded_estabelecimento
    ON cnae_secundaria_exploded (cnpj_basico, cnpj_ordem, cnpj_dv);

ANALYZE cnae_secundaria_exploded;

COMMIT;
