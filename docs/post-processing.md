# Auditoria e retenção de fontes

## Auditar uma carga mensal

Gere o relatório com `just run --month 2026-12 --monthly-report dezembro.json`. Consulte os [exemplos de normalização](../tests/expected/csv/) para comparar entradas e saídas.

No Parquet, confira `cnpj.typed` nos metadados de cada arquivo. O `schemaVersion` do manifesto pode ser igual com e sem `PARQUET_TYPED_OUTPUT`.

Use um caminho exclusivo para o relatório. O arquivo anterior pode ser apagado mesmo que a carga falhe. Para auditar o mês inteiro, use um destino novo. Na retomada, confira `skipped` antes de comparar contagens.

Reserve espaço em `TMPDIR` para a ordenação temporária das chaves, além dos ZIPs e da saída. Estime até 64 bytes por linha, ou 80 com `--source-dir`.

Antes de comparar PostgreSQL e Parquet, verifique `conflicting_keys`. Com a mesma chave, valores diferentes podem aparecer em linhas distintas no Parquet mensal e em uma só no banco. Veja [exemplos de relatórios](../tests/expected/monthly/).

## Recuperar os valores originais

Acrescente `--source-dir /privado/fontes` à carga mensal ou da ECF. Use uma pasta exclusiva do usuário da carga (0700), separada dos temporários, relatórios e arquivos publicados. Os ZIPs contêm dados pessoais. Restrinja o acesso e defina um prazo de retenção que inclua tentativas com falha.

1. Escolha a tentativa em `run-*/manifest.json`. Confira o SHA-256 do ZIP indicado.
2. Abra o membro indicado no início de `member-*.jsonl.gz`. Conte registros CSV a partir de 1, incluindo o cabeçalho quando houver. Um registro pode ocupar várias linhas. Os intervalos incluem as duas pontas.
3. Em `duplicate-keys.jsonl.gz`, compare grupos e variantes apenas na mesma tabela e tentativa. O índice não informa qual linha ficou no banco. Em caso de falha, a localização pode estar incompleta.

[Exemplos de índices e manifestos](../tests/expected/sources/)
