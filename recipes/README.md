# Receitas para PostgreSQL

## Como aplicar

Escolha os [arquivos SQL](postgres/) e siga as dependências no cabeçalho de cada um. Exporte `DATABASE_URL` no shell. Por exemplo, para montar `empresa_detalhe` após a carga mensal, execute na raiz do projeto

```bash
psql "${DATABASE_URL:?Defina DATABASE_URL}" -X -v ON_ERROR_STOP=1 \
  -f recipes/postgres/reference_domains_enriched.sql \
  -f recipes/postgres/reference_domain_labels.sql \
  -f recipes/postgres/empresa_detalhe.sql
```

Reaplique as receitas após cada carga. Para `regimes_tributarios_detalhe`, refaça o cruzamento quando mudar o cadastro ou a ECF. Programe a atualização para um horário em que as consultas possam esperar.

Compartilhe receitas em SQL que sirvam a vários consumidores. Preserve os códigos e valores de origem, acrescente descrições e indicadores em colunas separadas e identifique as dependências no cabeçalho. Cada aplicação define suas regras de limpeza, seus índices de busca e seus totais.

[Como migrar as receitas removidas](../docs/upgrading.md#receitas-removidas)
