# Schema dos dados CNPJ

Layout dos arquivos CSV disponibilizados pela Receita Federal.

## Relacionamentos

```mermaid
erDiagram
    EMPRESAS ||--o{ ESTABELECIMENTOS : possui
    EMPRESAS ||--o{ SOCIOS : tem
    EMPRESAS ||--o| DADOS_SIMPLES : "opta por"
    EMPRESAS |o--o{ REGIMES_TRIBUTARIOS : "declara (ECF)"

    EMPRESAS }o--|| NATUREZAS_JURIDICAS : "tem tipo"
    EMPRESAS }o--|| QUALIFICACOES_SOCIOS : "responsável"

    ESTABELECIMENTOS }o--|| MUNICIPIOS : "localizado em"
    ESTABELECIMENTOS }o--|| MOTIVOS : "situação"
    ESTABELECIMENTOS }o--|| CNAES : "atividade"
    ESTABELECIMENTOS }o--|| PAISES : "exterior"

    SOCIOS }o--|| QUALIFICACOES_SOCIOS : "papel"
    SOCIOS }o--|| PAISES : "origem"
```

> **Nota:** Dados históricos podem ter inconsistências legítimas (códigos de município antigos, CNAEs desativados, etc.). Evite forçar integridade referencial completa.

## Formato dos Arquivos

A tabela abaixo descreve o cadastro mensal. Os [arquivos da ECF](#regimes_tributarios) usam dois formatos próprios.

| Propriedade | Valor |
|-------------|-------|
| Encoding | ISO-8859-1 |
| Separador | `;` (ponto e vírgula) |
| Datas nulas | `0` ou `00000000` |
| Atualização | Mensal |

## Tabelas Principais

### empresas

| Campo | Descrição |
|-------|-----------|
| cnpj_basico | 8 primeiros caracteres do CNPJ (alfanuméricos 0-9/A-Z a partir de julho/2026) |
| razao_social | Nome empresarial |
| natureza_juridica | Código → naturezas_juridicas |
| qualificacao_responsavel | Código → qualificacoes_socios |
| capital_social | Capital social (formato brasileiro: `1.234,56`) |
| porte | Código do porte |
| ente_federativo | Preenchido apenas para natureza jurídica 1XXX |

**Códigos de porte:**
- `00` - Não informado
- `01` - Microempresa
- `03` - Empresa de Pequeno Porte
- `05` - Demais

### estabelecimentos

| Campo | Descrição |
|-------|-----------|
| cnpj_basico | 8 primeiros caracteres (alfanuméricos 0-9/A-Z) |
| cnpj_ordem | 4 caracteres (alfanuméricos; 0001=matriz) |
| cnpj_dv | 2 dígitos verificadores (numéricos) |
| identificador_matriz_filial | 1=Matriz, 2=Filial |
| nome_fantasia | Nome fantasia |
| situacao_cadastral | Código da situação |
| data_situacao_cadastral | Data do evento |
| motivo_situacao_cadastral | Código → motivos |
| nome_cidade_exterior | Se domiciliado no exterior |
| pais | Código → paises |
| data_inicio_atividade | Data de abertura |
| cnae_fiscal_principal | Código → cnaes |
| cnae_fiscal_secundaria | Códigos separados por vírgula |
| tipo_logradouro | RUA, AV, etc. |
| logradouro | Nome da rua |
| numero | Número ou S/N |
| complemento | Complemento |
| bairro | Bairro |
| cep | CEP |
| uf | Sigla do estado |
| municipio | Código → municipios |
| ddd1, telefone1 | Contato 1 |
| ddd2, telefone2 | Contato 2 |
| ddd_fax, fax | Fax |
| correio_eletronico | E-mail |
| situacao_especial | Situação especial |
| data_situacao_especial | Data da situação especial |

**Códigos de situação cadastral:**
- `01` - Nula
- `02` - Ativa
- `03` - Suspensa
- `04` - Inapta
- `08` - Baixada

### socios

| Campo | Descrição |
|-------|-----------|
| socio_id | UUID determinístico, PK. Hash blake2b de (cnpj_basico, identificador_de_socio, cnpj_cpf_do_socio, nome canonicalizado, data_entrada_sociedade). Sintético: não vem da RFB. |
| cnpj_basico | 8 primeiros caracteres (alfanuméricos 0-9/A-Z) |
| identificador_de_socio | Tipo do sócio |
| nome_socio | Nome (PF) ou Razão Social (PJ). Cru, não normalizado. |
| cnpj_cpf_do_socio | CPF mascarado ou CNPJ. Não é único dentro de uma empresa (vide #78); use `socio_id` como chave. |
| qualificacao_do_socio | Código → qualificacoes_socios |
| data_entrada_sociedade | Data de entrada |
| pais | Código → paises (se estrangeiro) |
| representante_legal | CPF do representante |
| nome_do_representante | Nome do representante |
| qualificacao_representante_legal | Código → qualificacoes_socios |
| faixa_etaria | Código da faixa etária |

**Códigos de identificador de sócio:**
- `1` - Pessoa Jurídica
- `2` - Pessoa Física
- `3` - Estrangeiro

**Códigos de faixa etária:**
- `0` - Não se aplica
- `1` - 0-12 anos
- `2` - 13-20 anos
- `3` - 21-30 anos
- `4` - 31-40 anos
- `5` - 41-50 anos
- `6` - 51-60 anos
- `7` - 61-70 anos
- `8` - 71-80 anos
- `9` - 80+ anos

**Mascaramento de CPF:** Os 3 primeiros e 2 últimos dígitos são ocultados (`***XXXXXX**`).

### dados_simples

| Campo | Descrição |
|-------|-----------|
| cnpj_basico | 8 primeiros caracteres (alfanuméricos 0-9/A-Z) |
| opcao_pelo_simples | S=Sim, N=Não, vazio=Outros |
| data_opcao_simples | Data de opção |
| data_exclusao_simples | Data de exclusão |
| opcao_pelo_mei | S=Sim, N=Não, vazio=Outros |
| data_opcao_mei | Data de opção |
| data_exclusao_mei | Data de exclusão |

### regimes_tributarios

Carregada separadamente via `--ecf` a partir do compartilhamento de Regimes Tributários (ECF) da Receita Federal. Chave primária composta: `(ano, cnpj, cnpj_da_scp, forma_de_tributacao)`.

| Campo | Descrição |
|-------|-----------|
| ano | Ano-calendário da ECF (4 dígitos, `INTEGER`) |
| cnpj | CNPJ sem máscara (14 caracteres alfanuméricos) |
| cnpj_basico | 8 primeiros caracteres de `cnpj` (derivado para cruzar com `empresas` e `dados_simples`) |
| cnpj_da_scp | CNPJ da SCP (14 caracteres, zero-padded quando numérico) ou `'0'` quando não é SCP |
| forma_de_tributacao | Forma de tributação declarada na ECF (ex.: `LUCRO REAL`, `LUCRO PRESUMIDO`, `LUCRO ARBITRADO`, `IMUNE DE IRPJ`, `ISENTO DO IRPJ`) |
| quantidade_de_escrituracoes | Quantidade de escriturações ECF no ano para a chave (`INTEGER`) |

Uma declaração de regime misto pode aparecer em mais de um ZIP. O PostgreSQL e o Parquet mantêm uma linha por chave composta. Se a mesma chave tiver contagens diferentes, a carga falha nos dois formatos e preserva a versão anterior. Uma correção da forma de tributação remove a chave antiga quando ela deixa de aparecer na fonte.

Os quatro grupos podem cobrir períodos diferentes. A presença de um ano em um grupo não garante que os outros já incluam aquele ano.

**Formatos dos arquivos ECF (UTF-8 com cabeçalho):**
- **Lucro Real, Lucro Presumido e Lucro Arbitrado:** 5 colunas delimitadas por `,` (`ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes`), já agregados por chave.
- **Imunes e Isentas (layout dez/2026+):** arquivos `imunes-e-isentas-*.csv` com 12 colunas delimitadas por `|` (uma linha por escrituração individual). O pipeline mapeia `f0000_ano → ano`, `cod_scp → cnpj_da_scp`, `forma_trib → forma_de_tributacao` e agrega a contagem de escriturações por chave composta para manter semântica equivalente à dos demais arquivos.

## Tabelas de Referência

| Tabela | Campos |
|--------|--------|
| cnaes | codigo, descricao |
| motivos | codigo, descricao |
| municipios | codigo, descricao |
| naturezas_juridicas | codigo, descricao |
| paises | codigo, descricao |
| qualificacoes_socios | codigo, descricao |

## Fonte Oficial

- **Download (Cadastro)**: https://arquivos.receitafederal.gov.br/index.php/s/YggdBLfdninEJX9
- **Download (Regimes Tributários / ECF)**: https://arquivos.receitafederal.gov.br/index.php/s/MPPfFit7g7zdA8C
- **Layout CSV**: https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf
- **Nota Técnica 47/2024**: https://www.gov.br/receitafederal/dados/nota_cocad_no_47_2024.pdf/
- **Nota Técnica 86/2024**: https://www.gov.br/receitafederal/dados/nota-cocad-rfb-86-2024.pdf/
