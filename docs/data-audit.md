# Cuidados ao interpretar os dados

## Cadastro e ECF

- Um CPF mascarado pode corresponder a mais de um sócio da mesma empresa. Use [`socio_id`](upgrading.md#sociossocio_id) para identificar a linha.
- Códigos históricos podem faltar nas tabelas de referência do próprio mês. Uma junção que exija correspondência pode excluir registros válidos.
- Os grupos da ECF podem cobrir anos diferentes. Ao cruzar dados, o regime vale para o ano da declaração. O cadastro e o Simples refletem o mês carregado.

## Observações da entrega de abril de 2026

Em 12/05/2026, a auditoria encontrou os casos abaixo. Refaça a medição com `just data-quality-report` antes de decidir como tratar esses valores. Defina os critérios de aceitação na aplicação.

- Em 18.672 estabelecimentos, o motivo `32` aparecia sem descrição na tabela mensal. O código de país `150` tem rótulos diferentes no SERPRO (Jersey) e no Siscomex (Guernsey).
- A UF `EX` costuma acompanhar endereços no exterior. O layout não define essa convenção.
- O capital social `999999999999` apareceu em 124 linhas. Pode indicar ausência de informação.
- O CPF de representante `***000000**` com qualificação `00` apareceu em 97% dos sócios. A combinação sugere ausência de representante. O layout não confirma essa interpretação.

## Fontes oficiais

Consulte o [layout da Receita](https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf), os [domínios do SERPRO](https://bcadastros.serpro.gov.br/documentacao/dominios/pj/), a [tabela de países do Siscomex](https://balanca.economia.gov.br/balanca/bd/tabelas/PAIS.csv) e a [estrutura da CNAE no IBGE](https://concla.ibge.gov.br/images/concla/documentacao/CNAE_Subclasses_2_3_Estrutura_Detalhada.xlsx).

A [definição de CEP dos Correios](https://www.correios.com.br/enviar/precisa-de-ajuda/tudo-sobre-cep) permite conferir o formato. Para confirmar se um CEP existe, consulte o DNE dos Correios.
