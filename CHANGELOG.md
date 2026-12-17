# Histórico de mudanças

## Próxima versão

### Mudança incompatível (breaking change)

Removemos quatro receitas SQL opcionais. Scripts que chamam esses arquivos vão falhar. Mantivemos a versão principal em 1 porque as tabelas e colunas da carga padrão continuam as mesmas. A atualização não apaga tabelas criadas anteriormente, mas elas deixarão de ser atualizadas se o seu processo depender desses arquivos.

- `estabelecimentos_clean.sql` e `socios_clean.sql` criavam colunas com valores tratados ao lado dos originais, conforme regras que variam por aplicação. Use `data_quality_flags` e `socios_quality_flags` com os dados de origem para decidir quais valores tratar como ausentes.
- `empresas_busca_nome.sql` e `empresas_busca_nome_counts.sql` restringiam o universo a matrizes ativas e criavam índices e totais específicos de busca. Defina o recorte, os índices e os totais na aplicação. Se copiar os arquivos, execute a receita de busca antes da de totais após cada carga mensal.

Antes de atualizar, retire essas chamadas dos seus scripts ou copie as [receitas da versão 1.40.1](https://github.com/caiopizzol/cnpj-data-pipeline/tree/v1.40.1/recipes/postgres) para o seu projeto. O [catálogo atual](recipes/README.md) contém as nove receitas compartilhadas.
