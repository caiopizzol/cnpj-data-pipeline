-- recipeVersion: 3
-- Dependencies: reference_domains_enriched.sql after the monthly load.
-- The representative placeholder is an empirical interpretation. See docs/data-audit.md.

BEGIN;

DROP TABLE IF EXISTS socios_quality_flags;
CREATE TABLE socios_quality_flags AS
SELECT
    s.socio_id,
    s.cnpj_basico,
    s.identificador_de_socio,
    s.cnpj_cpf_do_socio,
    (
        s.representante_legal = '***000000**'
        AND s.qualificacao_do_representante_legal = '00'
    ) AS representante_is_placeholder,
    (
        s.pais IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM paises p WHERE p.codigo = s.pais)
    ) AS pais_lookup_missing,
    (
        s.qualificacao_do_socio IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM qualificacoes_socios q
            WHERE q.codigo = s.qualificacao_do_socio
        )
    ) AS qualificacao_socio_lookup_missing,
    (
        s.qualificacao_do_representante_legal IS NOT NULL
        AND s.qualificacao_do_representante_legal <> '00'
        AND NOT EXISTS (
            SELECT 1 FROM qualificacoes_socios q
            WHERE q.codigo = s.qualificacao_do_representante_legal
        )
    ) AS qualificacao_representante_lookup_missing,
    (
        s.pais IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM paises_enriched p WHERE p.codigo = s.pais)
    ) AS pais_enriched_lookup_missing,
    (
        s.qualificacao_do_socio IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM qualificacoes_socios_enriched q
            WHERE q.codigo = s.qualificacao_do_socio
        )
    ) AS qualificacao_socio_enriched_lookup_missing,
    (
        s.qualificacao_do_representante_legal IS NOT NULL
        AND s.qualificacao_do_representante_legal <> '00'
        AND NOT EXISTS (
            SELECT 1 FROM qualificacoes_socios_enriched q
            WHERE q.codigo = s.qualificacao_do_representante_legal
        )
    ) AS qualificacao_representante_enriched_lookup_missing,
    (s.faixa_etaria = '0') AS faixa_etaria_nao_se_aplica
FROM socios s;

CREATE UNIQUE INDEX IF NOT EXISTS idx_socios_quality_flags_socio_id
    ON socios_quality_flags (socio_id);
CREATE INDEX IF NOT EXISTS idx_socios_quality_flags_basico
    ON socios_quality_flags (cnpj_basico);
CREATE INDEX IF NOT EXISTS idx_socios_quality_flags_pais_missing
    ON socios_quality_flags (cnpj_basico) WHERE pais_lookup_missing;
CREATE INDEX IF NOT EXISTS idx_socios_quality_flags_qual_socio_missing
    ON socios_quality_flags (cnpj_basico) WHERE qualificacao_socio_lookup_missing;
CREATE INDEX IF NOT EXISTS idx_socios_quality_flags_qual_representante_missing
    ON socios_quality_flags (cnpj_basico) WHERE qualificacao_representante_lookup_missing;
CREATE INDEX IF NOT EXISTS idx_socios_quality_flags_pais_enriched_missing
    ON socios_quality_flags (cnpj_basico) WHERE pais_enriched_lookup_missing;
CREATE INDEX IF NOT EXISTS idx_socios_quality_flags_qual_socio_enriched_missing
    ON socios_quality_flags (cnpj_basico) WHERE qualificacao_socio_enriched_lookup_missing;
CREATE INDEX IF NOT EXISTS idx_socios_quality_flags_qual_representante_enriched_missing
    ON socios_quality_flags (cnpj_basico) WHERE qualificacao_representante_enriched_lookup_missing;

ANALYZE socios_quality_flags;

COMMIT;
