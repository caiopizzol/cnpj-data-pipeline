-- recipeVersion: 2
-- Dependencies: reference_domains_enriched.sql after the monthly load.
-- The exterior and capital flags reflect observations in docs/data-audit.md.
-- Loads before v1.21.0 can leave seven-digit CEPs unpadded and inflate the malformed count.

BEGIN;

DROP TABLE IF EXISTS data_quality_flags;
CREATE TABLE data_quality_flags AS
SELECT
    e.cnpj_basico,
    e.cnpj_ordem,
    e.cnpj_dv,
    e.cnpj_basico || e.cnpj_ordem || e.cnpj_dv AS cnpj,
    CASE
        WHEN e.cep IS NULL THEN 'missing'
        WHEN e.cep = '00000000' THEN 'zero_sentinel'
        WHEN e.cep ~ '^\d{8}$' THEN 'valid_shape'
        ELSE 'malformed'
    END AS cep_status,
    (e.uf = 'EX') AS is_exterior,
    (
        e.pais IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM paises p WHERE p.codigo = e.pais)
    ) AS pais_lookup_missing,
    (
        e.motivo_situacao_cadastral IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM motivos m WHERE m.codigo = e.motivo_situacao_cadastral)
    ) AS motivo_lookup_missing,
    (
        e.pais IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM paises_enriched p WHERE p.codigo = e.pais)
    ) AS pais_enriched_lookup_missing,
    (
        e.motivo_situacao_cadastral IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM motivos_enriched m WHERE m.codigo = e.motivo_situacao_cadastral)
    ) AS motivo_enriched_lookup_missing,
    (emp.capital_social = 999999999999) AS capital_social_is_suspicious_sentinel
FROM estabelecimentos e
JOIN empresas emp USING (cnpj_basico);

CREATE INDEX IF NOT EXISTS idx_data_quality_flags_cnpj ON data_quality_flags (cnpj);
CREATE INDEX IF NOT EXISTS idx_data_quality_flags_basico ON data_quality_flags (cnpj_basico);
CREATE INDEX IF NOT EXISTS idx_data_quality_flags_cep_status ON data_quality_flags (cep_status);
CREATE INDEX IF NOT EXISTS idx_data_quality_flags_is_exterior ON data_quality_flags (is_exterior) WHERE is_exterior;
CREATE INDEX IF NOT EXISTS idx_data_quality_flags_pais_enriched_missing
    ON data_quality_flags (cnpj_basico) WHERE pais_enriched_lookup_missing;
CREATE INDEX IF NOT EXISTS idx_data_quality_flags_motivo_enriched_missing
    ON data_quality_flags (cnpj_basico) WHERE motivo_enriched_lookup_missing;

ANALYZE data_quality_flags;

COMMIT;
