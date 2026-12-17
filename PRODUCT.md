# CNPJ Data Pipeline

Baixa os dados mensais do CNPJ da Receita Federal e prepara tabelas PostgreSQL ou arquivos Parquet para consultas, análises e ML. É a parte de preparação de dados do cnpj.chat.

Inclui empresas, estabelecimentos, sócios, Simples/MEI, tabelas de referência e Regimes Tributários (ECF: Lucro Real, Presumido, Arbitrado e Imunes/Isentas via `--ecf`; Renúncias IRPJ/CSLL ainda não são processadas). Veja como usar no [README](README.md).

## O que fica aqui

O foco é carregar dados de forma previsível para diferentes usos. O núcleo baixa, ajusta e grava os dados. As [receitas SQL](recipes/README.md) adicionam descrições, referências com origem registrada e indicadores de qualidade. Você escolhe quais rodar, segue as dependências e as roda de novo após cada carga.

Os dados seguem as colunas e os códigos da Receita, com ajustes de texto, datas, decimais e zeros à esquerda. O pipeline também gera `socios.socio_id` de forma repetível. Aceita CNPJ numérico e alfanumérico; um aviso de formato não significa que o valor será descartado.

O núcleo preserva a fonte e mede alterações. As receitas públicas oferecem estruturas reutilizáveis. Cada aplicação define suas regras de limpeza e busca. Veja [Normalização e receitas](docs/post-processing.md).

Agendamento, hospedagem do banco, API, telas de consulta, regras de negócio e checagem externa de endereços ficam com quem usa os dados. Publicar e corrigir a fonte cabe à Receita Federal.

## O que faz e onde fica

Execute com `cnpj-pipeline`, `python main.py`, `just run` ou Docker.

| O que faz | Como usar | Código | Testes existentes |
| --- | --- | --- | --- |
| Escolhe o mês e baixa arquivos, com retomada e novas tentativas após falhas | `--list`, `--month` | [main.py](main.py), [downloader.py](downloader.py), [config.py](config.py) | [Downloads](tests/test_downloader.py): listagem e retomada; [execução](tests/test_main.py) |
| Ajusta os registros, gera IDs de sócios e detecta mudanças no número de colunas | Automático nas duas saídas | [processor.py](processor.py) | [Processamento](tests/test_processor.py): ajustes, IDs e layout |
| Carrega PostgreSQL e registra arquivos concluídos por mês | `OUTPUT_FORMAT=postgres`, `LOADING_STRATEGY=upsert` ou `replace`; `--force` para reprocessar | [database.py](database.py), [initial.sql](initial.sql), [main.py](main.py) | [Integração](tests/integration): `TestFullPipeline`, recarga e chaves repetidas entre lotes; [controle de arquivos](tests/test_database.py) |
| Exporta um Parquet por tabela, com ZSTD e manifesto de origem e versões | `OUTPUT_FORMAT=parquet`; tipos opcionais com `PARQUET_TYPED_OUTPUT` | [parquet_writer.py](parquet_writer.py), [processor.py](processor.py), [main.py](main.py) | [Exportação](tests/test_parquet_writer.py): arquivos e metadados; [tipos](tests/test_processor.py) |
| Baixa e carrega Regimes Tributários (ECF) separadamente, com detecção de atualização por metadados WebDAV e manifesto Parquet isolado (`manifest-ecf.json`) | `--ecf`, `--ecf --list`, `--ecf --force` | [main.py](main.py), [downloader.py](downloader.py), [processor.py](processor.py), [database.py](database.py), [parquet_writer.py](parquet_writer.py) | [ECF CLI](tests/test_main.py): `TestEcfMode`; [WebDAV raiz](tests/test_downloader.py): `TestEcfRootDownload`; [parser](tests/test_processor.py) |
| Mede problemas de qualidade no PostgreSQL | `just data-quality-report` | [data_quality_report.py](scripts/data_quality_report.py) | [Relatório](tests/test_data_quality_report.py): dígitos verificadores e amostragem; [medições no banco](tests/integration): `TestDataQualityReportMeasurements` |
| Cria tabelas derivadas que você escolher | Rode as receitas SQL manualmente | [recipes/postgres](recipes/postgres) | [Integração](tests/integration): `TestRecipe*`, contagens, valores, preservação de campos e reexecução |

## Antes de usar

- Cada execução processa um mês do cadastro ou, com `--ecf`, os arquivos de Regimes Tributários disponíveis. No PostgreSQL, a base não é atualizada inteira de uma só vez. Bancos existentes podem precisar de [atualização do schema](docs/upgrading.md).
- No Parquet, tabelas em gravação usam `.partial` e são refeitas após falha. A retomada exige origem (mês do cadastro ou versão da ECF), versão do schema e modo string/tipado compatíveis nos metadados de cada arquivo. Arquivos antigos sem esses metadados ficam intactos, mas exigem uma nova pasta de saída. `.partial` de execuções encerradas pode ser apagado.
- O relatório aponta problemas, mas não bloqueia a carga ou a publicação. Por padrão, só os dígitos verificadores usam uma amostra; as outras medições leem a base toda. Você define o que é aceitável. Os testes cobrem os casos do repositório, não garantem a qualidade de toda a base da Receita.

Um ZIP sem arquivos reconhecidos ou um CSV reconhecido sem linhas interrompe a execução, sem marcar esse arquivo como processado nem publicar um novo manifesto Parquet. No PostgreSQL, a carga mensal mantém os lotes já gravados. Na ECF, a falha preserva a versão anterior e os registros de processamento.

Com [`--source-dir`](docs/post-processing.md#recuperar-os-valores-originais), o pipeline guarda uma cópia privada de cada ZIP lido antes de validar seu conteúdo. Mesmo após uma falha, essa cópia e o manifesto da tentativa permanecem no diretório. A opção `KEEP_DOWNLOADED_FILES=true` mantém um cache temporário para investigação. Se o ZIP não contiver arquivos reconhecidos, o pipeline o remove apenas do cache para permitir novo download. Os nomes no cache começam pelo mês no cadastro (por exemplo, `2024-03.Cnaes.zip`) e por `root.` na ECF. O pipeline ignora caches antigos do cadastro sem mês. Você pode removê-los manualmente.
