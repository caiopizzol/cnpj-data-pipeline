<p align="center">
  <img src="https://github.com/user-attachments/assets/2ab351f0-a940-4b55-a875-d5773ddf0515" width="80" height="80" alt="cnpj.chat">
</p>

<h1 align="center">CNPJ Data Pipeline</h1>

<p align="center">
  Baixa e processa dados de empresas brasileiras da Receita Federal para PostgreSQL ou Parquet.
  <br>
  Parte do <a href="https://cnpj.chat">cnpj.chat</a> — dados públicos de empresas, acessíveis para todos.
</p>

<p align="center">
  <a href="https://github.com/caiopizzol/cnpj-data-pipeline/releases"><img src="https://img.shields.io/github/v/release/caiopizzol/cnpj-data-pipeline" alt="Release"></a>
  <a href="https://www.python.org"><img src="https://img.shields.io/badge/python-3.11+-blue" alt="Python"></a>
  <a href="https://github.com/astral-sh/ruff"><img src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json" alt="Ruff"></a>
  <a href="https://codecov.io/gh/caiopizzol/cnpj-data-pipeline"><img src="https://codecov.io/gh/caiopizzol/cnpj-data-pipeline/graph/badge.svg" alt="codecov"></a>
</p>

## Primeira carga

Com [uv](https://docs.astral.sh/uv/), [just](https://github.com/casey/just) e Docker instalados, execute na raiz do repositório

```bash
cp .env.example .env
just up
just run --list
just run
```

Escolha `just run --month 2024-11` para carregar uma competência específica. Agende `just run --ecf` separadamente para os regimes tributários. Para execuções simultâneas, use pastas `TEMP_DIR` distintas. Reserve espaço em `TEMP_DIR` para os ZIPs, os CSVs extraídos e uma cópia UTF-8 por processo (`PROCESS_WORKERS`). Um CSV de 7,5 GB pode exigir mais de 15 GB com a cópia.

Para exportar sem banco, use `OUTPUT_FORMAT=parquet just run`. Para exportações simultâneas, use também pastas `PARQUET_OUTPUT_DIR` distintas. Troque a pasta de saída ao mudar de mês ou alternar `PARQUET_TYPED_OUTPUT`.

Consulte `just run --help`, `just --list`, os padrões em [config.py](config.py) e as opções de download em [.env.example](.env.example). Para usar a imagem publicada sem clonar o projeto

```bash
docker run --rm ghcr.io/caiopizzol/cnpj-data-pipeline --list
docker run --rm -e OUTPUT_FORMAT=parquet -v "$PWD/parquet:/app/parquet" ghcr.io/caiopizzol/cnpj-data-pipeline
```

A primeira carga no PostgreSQL usa `upsert` por padrão. Antes de mudar de mês, defina `LOADING_STRATEGY` no `.env`. Escolha `replace` para manter só os registros da nova competência. Com `upsert`, sócios que saíram e outros registros removidos continuam no banco. Se o seu `.env` já define `upsert`, a carga continua com um aviso.

## Antes de atualizar

- [Migre bancos antigos e receitas removidas](docs/upgrading.md) antes de repetir a carga. Para remover dados antigos acumulados por `upsert`, confira os requisitos abaixo e rode `LOADING_STRATEGY=replace just run --month 2024-11 --force` uma vez, substituindo `2024-11` pelo mês desejado.
- Com `LOADING_STRATEGY=replace`, cada tabela mantém o mês anterior até o novo ficar completo, e as leituras esperam durante a troca, também na ECF. As tabelas trocam de mês em momentos diferentes. Use um destino separado se os leitores precisarem de todas no mesmo mês. Confira o espaço em disco, as permissões e o efeito em backups e leituras simultâneas em [.env.example](.env.example).
- Para isolar um schema, crie-o antes e deixe apenas ele no `search_path`. Incluir `public` pode fazer a carga reutilizar tabelas antigas. No shell, use aspas em URLs com parâmetros, como `DATABASE_URL='postgres://user:pass@host:5432/cnpj?sslmode=require&options=-c%20search_path%3Dcnpj'`.
- Se a Receita corrigir a ECF sem mudar os metadados dos arquivos, rode `just run --ecf --force`. Para gerar de novo o relatório após a gravação no PostgreSQL, rode `just run --ecf --force --ecf-report ecf.json`.

## Trabalhar com os dados

Consulte as [colunas de entrada e saída](file_types.py), o [schema do PostgreSQL](initial.sql) e as [receitas SQL](recipes/README.md). Veja os [cuidados ao interpretar os dados](docs/data-audit.md) e como [auditar a carga e recuperar valores originais](docs/post-processing.md).

## Fontes oficiais

A Receita Federal publica o [cadastro mensal](https://arquivos.receitafederal.gov.br/index.php/s/YggdBLfdninEJX9) e os [regimes tributários](https://arquivos.receitafederal.gov.br/index.php/s/MPPfFit7g7zdA8C) no [Portal de Dados Abertos](https://dados.gov.br/dados/conjuntos-dados/cadastro-nacional-da-pessoa-juridica---cnpj).

Consulte o [layout](https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf) e as notas técnicas [47/2024](https://www.gov.br/receitafederal/dados/nota_cocad_no_47_2024.pdf/) e [86/2024](https://www.gov.br/receitafederal/dados/nota-cocad-rfb-86-2024.pdf/) sobre o acesso público e o mascaramento de CPFs.

## Contribuidores

<!-- readme: contributors,renerlemes -start -->
<table>
<tr>
    <td align="center">
        <a href="https://github.com/caiopizzol">
            <img src="https://avatars.githubusercontent.com/u/33255434?v=4" width="50;" alt="caiopizzol"/>
            <br />
            <sub><b>caiopizzol</b></sub>
        </a>
    </td>
    <td align="center">
        <a href="https://github.com/lucasIsy">
            <img src="https://avatars.githubusercontent.com/u/235782086?v=4" width="50;" alt="lucasIsy"/>
            <br />
            <sub><b>lucasIsy</b></sub>
        </a>
    </td>
    <td align="center">
        <a href="https://github.com/fabriciopereiradiniz">
            <img src="https://avatars.githubusercontent.com/u/128907608?v=4" width="50;" alt="fabriciopereiradiniz"/>
            <br />
            <sub><b>fabriciopereiradiniz</b></sub>
        </a>
    </td>
    <td align="center">
        <a href="https://github.com/dversoza">
            <img src="https://avatars.githubusercontent.com/u/60162544?v=4" width="50;" alt="dversoza"/>
            <br />
            <sub><b>dversoza</b></sub>
        </a>
    </td>
    <td align="center">
        <a href="https://github.com/thiagotng">
            <img src="https://avatars.githubusercontent.com/u/4604471?v=4" width="50;" alt="thiagotng"/>
            <br />
            <sub><b>thiagotng</b></sub>
        </a>
    </td>
    <td align="center">
        <a href="https://github.com/renerlemes">
            <img src="https://avatars.githubusercontent.com/u/2191533?v=4" width="50;" alt="renerlemes"/>
            <br />
            <sub><b>renerlemes</b></sub>
        </a>
    </td></tr>
</table>
<!-- readme: contributors,renerlemes -end -->
