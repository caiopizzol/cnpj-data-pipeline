# Normalização e receitas

> **Regra simples:** o pipeline preserva e mede. As receitas compartilhadas acrescentam referências e indicadores. Cada aplicação define suas regras de limpeza e busca.

## Princípios

1. **A fonte é a entrega original.** A carga segue o [layout mensal](https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf). A raiz identifica a empresa e o CNPJ completo identifica o estabelecimento. A ECF tem versão independente. Ela agrupa declarações por ano, CNPJ, SCP e forma de tributação e remove repetições exatas entre arquivos. O relatório `--ecf-report` documenta essa redução no PostgreSQL.

2. **A saída é normalizada.** Datas inválidas, anteriores a 1900 ou posteriores ao último dia da competência viram nulo, exceto exclusões futuras do Simples e MEI. Capital negativo vira nulo. O identificador ausente de sócio recebe catorze zeros. Para recuperar os valores originais, use `--source-dir` na carga.

3. **Tabelas derivadas compartilhadas ficam em `recipes/`.** Execute manualmente as receitas de que precisar, como `empresa_detalhe`. Mantenha na aplicação as tabelas de busca por prefixo e os totais por UF ou CNAE.

4. **Receitas são opcionais e legíveis.** O usuário abre o `.sql`, lê o que ele faz, copia, modifica ou ignora. Não há código Python escondido criando tabelas derivadas.

## Auditar uma carga mensal

Use `just run --month 2026-12 --monthly-report dezembro.json` com PostgreSQL ou Parquet. Escolha um arquivo de saída exclusivo. A execução remove o relatório anterior ao iniciar e publica o novo JSON após sucesso. O relatório não substitui o controle de retomada. Em caso de falha, as tabelas já concluídas podem permanecer no destino.

Confira `month`, `pipeline`, `as_of` e `archives`. Cada ZIP traz SHA-256 e contagens por membro. Em `changes`, cada chave combina campo e regra, como `cep.padded`, `capital_social.negative` e `data_inicio_atividade.invalid_date`. Alertas `invalid_format` podem manter o valor. Uma linha pode gerar vários sinais. O relatório omite contagens zero e valores individuais.

Em `keys`, `duplicate_rows` conta linhas além da primeira por chave. `conflicting_keys` conta chaves com valores normalizados divergentes antes da escrita. O PostgreSQL mantém uma linha por chave e o Parquet mensal mantém repetições. Revise conflitos antes de comparar os destinos. Para auditar todas as entradas, use destinos novos. A retomada mede só os arquivos lidos nesta execução e lista os outros em `skipped`. Com `unchanged`, nenhum foi relido.

A auditoria opcional ordena resumos criptográficos temporários em `TMPDIR`. Reserve até 64 bytes por linha ou 80 com `--source-dir`, além dos ZIPs e da carga. Os resumos usam uma chave aleatória por execução.

## Recuperar os valores originais

Use `just run --month 2026-12 --source-dir /privado/fontes --monthly-report dezembro.json` ou `just run --ecf --source-dir /privado/fontes`. Escolha um diretório exclusivo do usuário da carga (0700), separado da área temporária, dos relatórios e da saída Parquet. Os arquivos incluem dados pessoais. Restrinja o acesso, defina o prazo de retenção e nunca publique essa pasta junto das tabelas.

Cada tentativa cria `run-*/manifest.json` com estado e hashes dos ZIPs lidos. Arquivos pulados na retomada ficam fora dessa tentativa. Confira o SHA-256 de `<hash>.zip` e abra o membro indicado na primeira linha de `member-*.jsonl.gz`. As linhas seguintes indicam regras e registros lógicos do CSV, a partir de 1, incluindo o cabeçalho quando houver. `first` e `last` delimitam um intervalo inclusivo. O sinal `nul_byte` localiza bytes nulos na fonte, removidos na cópia para PostgreSQL. Uma falha pode deixar o índice parcial ou sem posição exata.

Em `duplicate-keys.jsonl.gz`, `group` reúne registros da mesma chave e `variant` distingue conteúdos normalizados. Compare somente dentro da mesma tabela e tentativa. O índice não identifica qual linha o banco manteve. Consulte os ZIPs para recuperar todas as colunas da ECF detalhada antes do agrupamento.

## O que entra no núcleo do pipeline

> Um consumidor PostgreSQL, um consumidor Parquet e um consumidor de pipeline de ML querem essa transformação? Existe algum caso razoável para manter a forma original?

Se as respostas forem sim e não, respectivamente, a mudança pode entrar no núcleo. Exemplos atuais

- Conversão de encoding
- Limpeza de placeholders de data (`0` → null)
- Vírgula decimal em `capital_social`
- Padding zero em código de país
- Padding zero em CEP quando o valor é exatamente 7 dígitos numéricos (determinístico; RFB perde o zero à esquerda em ~0,1% das linhas, sobretudo São Paulo)
- Cast tipado em Parquet (`PARQUET_TYPED_OUTPUT=true`) para paridade com a saída PostgreSQL

## O que NÃO entra no núcleo

Mesmo com flag opt-in:

- `empresa_detalhe` ou qualquer tabela denormalizada
- Tabelas de lookup para busca por prefixo (`lookup_empresas_nome`, etc.)
- Agregações pré-computadas
- Indicadores como `is_ativa`, máscaras de CNPJ, endereços concatenados e remoção de acentos
- Resolução de códigos de domínio ausentes do mês (ex.: `motivo` 32, alguns `pais`) contra fontes oficiais externas. As tabelas cruas seguem fiéis à entrega; quem quer a descrição aplica a receita `reference_domains_enriched`, que mantém proveniência por linha. Ver [data-audit.md](data-audit.md#domínios-de-referência-enriquecidos-receita-reference_domains_enriched).

As receitas públicas oferecem junções, referências e indicadores reutilizáveis. Cada aplicação define suas regras de limpeza, índices de busca e totais. Consulte o [guia de atualização](../docs/upgrading.md#receitas-removidas).

## Versionamento e metadados

O `manifest.json` mensal do Parquet registra a versão do pacote (`pipelineVersion`), o layout (`schemaVersion`) e o diretório da Receita (`sourceMonth`, por exemplo `2024-11`).

Consumidores podem usar esses campos e os tipos físicos do Parquet para decidir quando reexecutar suas derivações. `schemaVersion` sozinho não identifica mudanças causadas por `PARQUET_TYPED_OUTPUT`.
