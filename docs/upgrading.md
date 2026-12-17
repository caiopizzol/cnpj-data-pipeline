# Atualizando bancos existentes

## Receitas removidas

Retire dos seus scripts as chamadas a `estabelecimentos_clean.sql`, `socios_clean.sql`, `empresas_busca_nome.sql` e `empresas_busca_nome_counts.sql`. As tabelas antigas ficam no banco e podem ficar desatualizadas.

Para manter o comportamento anterior, copie as [receitas da versão 1.40.1](https://github.com/caiopizzol/cnpj-data-pipeline/tree/v1.40.1/recipes/postgres) para sua aplicação. Rode a busca antes dos totais. Para definir suas próprias regras de limpeza, consulte `data_quality_flags` e `socios_quality_flags`.

## `socios.socio_id`

Se a tabela `socios` ainda usa o documento do sócio na chave, recrie-a. CPFs mascarados podem coincidir na mesma empresa e sócios estrangeiros podem vir sem documento. Só usar `--force` deixa a chave antiga em vigor.

Faça backup e confira as dependências antes de apagar as tabelas. Aponte `DATABASE_URL` para o banco da carga e troque `2026-05` pela competência carregada.

```bash
set -e
export DATABASE_URL="${DATABASE_URL:?Defina DATABASE_URL}"
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 --single-transaction \
  -c 'DROP TABLE IF EXISTS socios_clean, socios_detalhe, socios_quality_flags, socios' \
  -f initial.sql \
  -c "DELETE FROM processed_files WHERE directory = '2026-05' AND filename ILIKE 'Socios%.zip'"
just run --month 2026-05
```

Depois da carga, reaplique as [receitas](../recipes/README.md#como-aplicar) que usa.
