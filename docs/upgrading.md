# Atualizando bancos existentes

## Receitas removidas

**Mudança incompatível (breaking change).** Removemos quatro receitas SQL opcionais. Scripts que chamam esses arquivos vão falhar. A versão principal continua em 1. As tabelas e colunas da carga padrão permanecem iguais. A atualização não apaga tabelas criadas anteriormente, mas elas deixarão de ser atualizadas se o seu processo depender desses arquivos.

- `estabelecimentos_clean.sql` e `socios_clean.sql` criavam colunas com valores tratados ao lado dos originais, conforme regras que variam por aplicação. Use `data_quality_flags` e `socios_quality_flags` com os dados de origem para decidir quais valores tratar como ausentes.
- `empresas_busca_nome.sql` e `empresas_busca_nome_counts.sql` restringiam o universo a matrizes ativas e criavam índices e totais específicos de busca. Defina o recorte, os índices e os totais na aplicação. Se copiar os arquivos, execute a receita de busca antes da de totais após cada carga mensal.

Antes de atualizar, retire essas chamadas dos seus scripts ou copie as [receitas da versão 1.40.1](https://github.com/caiopizzol/cnpj-data-pipeline/tree/v1.40.1/recipes/postgres) para o seu projeto. O [catálogo atual](../recipes/README.md) contém as nove receitas compartilhadas.

## `socios.socio_id`

A tabela `socios` agora usa `socio_id` como chave primária (issue #78).

Antes, a chave dependia de `cnpj_cpf_do_socio`, mas esse campo não é único na base pública da Receita: CPFs vêm mascarados (`***NNNNNN**`, só os 6 dígitos do meio aparecem) e sócios estrangeiros podem vir sem CPF. Isso podia causar erro na carga ou deixar linhas de fora silenciosamente, dependendo do `LOADING_STRATEGY` em uso.

Para recarregar só `socios` e as receitas derivadas, troque `2026-05` pelo mês carregado no seu banco:

```bash
psql "$DATABASE_URL" -c 'DROP TABLE IF EXISTS socios_clean, socios_detalhe, socios_quality_flags, socios CASCADE;'
psql "$DATABASE_URL" -f initial.sql
psql "$DATABASE_URL" -c "DELETE FROM processed_files WHERE directory = '2026-05' AND filename ILIKE 'Socios%.zip';"
just run --month 2026-05
```

O `psql -f initial.sql` é necessário porque `ensure_schema()` só roda em bancos sem `processed_files`. Após a carga, execute novamente as [receitas](../recipes/README.md#como-aplicar) que usa. Para `socios_quality_flags`, rode antes `reference_domains_enriched`. Para `socios_detalhe`, rode também `reference_domain_labels`.

Se preferir recarregar o mês inteiro em vez de só sócios:

```bash
just run --month 2026-05 --force
```
