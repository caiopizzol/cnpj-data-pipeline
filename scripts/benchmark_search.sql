-- Run before and after rebuilding empresas_busca_nome on the same snapshot:
-- psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -f scripts/benchmark_search.sql
-- Use a non-C database locale to expose regressions in default-collation equality.
-- Check the row counts before comparing times on a different dataset.
BEGIN READ ONLY;

DO $benchmark$
DECLARE
    exact_name text;
    label text;
    predicate text;
    query text;
    plan json;
    times float8[];
    percentiles float8[];
BEGIN
    SELECT razao_social INTO STRICT exact_name FROM empresas_busca_nome
    WHERE razao_social IS NOT NULL ORDER BY cnpj_basico, cnpj_ordem, cnpj_dv LIMIT 1;

    FOR label, predicate IN VALUES
        ('São Paulo', $$uf = 'SP' AND municipio_nome = 'SAO PAULO' AND razao_social LIKE 'COMERC%'$$),
        ('Campinas', $$uf = 'SP' AND municipio_nome = 'CAMPINAS' AND razao_social LIKE 'COMERCIO%'$$),
        ('CNAE', $$uf = 'SP' AND cnae_fiscal_principal = '4711302' AND razao_social LIKE 'MERCADO%'$$),
        ('Exact', format('razao_social = %L', exact_name))
    LOOP
        query := 'SELECT cnpj, razao_social FROM empresas_busca_nome WHERE ' || predicate;
        IF label <> 'Exact' THEN
            query := query || ' ORDER BY razao_social COLLATE "C", cnpj_basico, cnpj_ordem LIMIT 20';
        END IF;

        times := '{}';
        FOR i IN 1..33 LOOP
            EXECUTE 'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' || query INTO plan;
            IF i > 3 THEN
                times := array_append(times, (plan->0->>'Execution Time')::float8);
            END IF;
        END LOOP;
        SELECT percentile_disc(ARRAY[0.50, 0.95]) WITHIN GROUP (ORDER BY ms)
        INTO percentiles FROM unnest(times) AS t(ms);
        RAISE NOTICE '% (30 runs): p50 % ms, p95 % ms. Last run: % rows, % shared hits, % shared reads',
            label, percentiles[1], percentiles[2], plan->0->'Plan'->>'Actual Rows',
            plan->0->'Plan'->>'Shared Hit Blocks', plan->0->'Plan'->>'Shared Read Blocks';
    END LOOP;
END
$benchmark$;

COMMIT;
