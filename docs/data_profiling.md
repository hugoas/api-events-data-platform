# Profiling do dataset

## Reprodução

Com o dump autorizado e Python 3.11, execute na raiz do projeto. O script usa a biblioteca padrão e emite um relatório JSON agregado.

```shell
python scripts/profile_dataset.py "eventos_api_10k (1).json"
```

Execução realizada com Python **3.11.13**, com código de saída 0. As verificações de reconciliação incorporadas ao script passaram. Uma execução auxiliar com fixture temporária também passou, cobrindo JSON malformado, raiz fora do contrato, chave JSON repetida, identificador inválido, booleano em campo inteiro, duplicata exata, payload divergente e filtragem de homologação.

## Volume e distribuição observados

- **5.437.192 bytes**. SHA-256 `1a6ea0a3f52400b55cb75075e5db5667ec2a591c21cf348b203ac533a6caa0bf`.
- **10.000 linhas físicas**, todas objetos JSON e válidas pelo contrato estrutural do perfilador. **0 inválidas**.
- Todos os eventos usam offset `-03:00`, de `2026-07-26T00:02:40.798172-03:00` a `2026-07-28T00:07:10.574896-03:00`.
- O arquivo tem 5.032 requests e 4.968 responses. Produção responde por 9.508 linhas e homologação, 492.

| Data civil do evento | Requests `api` | Responses `api` | Requests `q-api` | Responses `q-api` |
|---|---:|---:|---:|---:|
| 2026-07-26 | 2.332 | 2.271 | 144 | 139 |
| 2026-07-27 | 2.451 | 2.443 | 105 | 104 |
| 2026-07-28 | 0 | 11 | 0 | 0 |
| Total | 4.783 | 4.725 | 249 | 243 |

## Schema e nulabilidade

O contrato estrutural exige objeto JSON, tipo de evento e ambiente reconhecidos, data ISO com offset, transação com 32 caracteres hexadecimais, empresa como texto numérico e os demais campos estruturais abaixo. Formatação e campos opcionais seguem o dicionário e as observações do dump.

| Escopo | Campos e tipos observados | Presença |
|---|---|---|
| Ambos | `action`, `date`, `environment`, `host`, `ip`, `transaction`, `userIdentifier.value` como strings | Obrigatórios |
| Ambos | `integration.in.{resource,action,method,path,api_version}` como strings | Obrigatórios |
| Request | `data.startTime` numérico, `data.usuario.id` inteiro e `data.parameters` objeto | Obrigatórios |
| Request | `data.aplicativo.id` inteiro, `data.aplicativo.homologado` booleano e `data.plano.nome` string | Opcionais. A ausência do bloco `aplicativo` torna seus dois campos indisponíveis. |
| Response | `data.endTime` e `integration.in.duration` numéricos, `data.httpStatusCode` inteiro | Obrigatórios |
| Response | `data.period` string e `data.limit` inteiro | Condicionais ao HTTP 429. Ausência em 429 entra no relatório de qualidade. |
| Extras | `source_type` string, `status` e `userIdentifier.type` inteiros em ambos os tipos, `data.slimCached` booleano em requests | Presentes em todos os eventos aplicáveis. Preservar na Bronze, sem torná-los requisitos de validade. |

Nenhum caminho observado contém um literal JSON `null` ou mais de um tipo presente. As chaves dos parâmetros variam por rota. Foram observados `idContato` (198), `idDeposito` (406), `idNotaFiscal` (229), `idPedidoVenda` (626) e `idProduto` (914), sempre como strings.

| Campo ausente | Linhas brutas, todos os ambientes | Eventos únicos, todos os ambientes | Eventos únicos, produção |
|---|---:|---:|---:|
| `data.aplicativo.id` | 127 | 127 | 122 |
| `data.aplicativo.homologado` | 127 | 127 | 122 |
| `data.plano.nome` | 104 | 104 | 97 |
| `data.period` | 4.838 | 4.810 | 4.572 |
| `data.limit` | 4.838 | 4.810 | 4.572 |

As ausências de janela e limite estão todas em status diferentes de 429. A Silver deve preservar a nulabilidade e manter `idEmpresa` como texto para preservar a representação original.

## Duplicidade, cardinalidade e órfãos

O hash exclui o delimitador LF ou CRLF. Há **50 grupos de duplicatas exatas**, **50 linhas excedentes** e **0 grupos divergentes** na chave `(transaction, action)`. A normalização de objetos por ordem de chaves e espaços também encontra 50 excedentes. A referência escolhe o maior instante do evento e desempata pela primeira linha. Para um único arquivo, essa ordem equivale à da Silver.

| Indicador | Todos os ambientes | Produção | Homologação |
|---|---:|---:|---:|
| Transações distintas | 5.060 | 4.812 | 248 |
| Transações com 1 / 2 / 3 linhas brutas | 168 / 4.844 / 48 | 161 / 4.606 / 45 | 7 / 238 / 3 |
| Chaves distintas `(transaction, action)` | 9.950 | 9.461 | 489 |
| Linhas excedentes nessa chave | 50 | 47 | 3 |
| Requests únicos | 5.010 | 4.763 | 247 |
| Responses únicas | 4.940 | 4.698 | 242 |
| Pares | 4.890 | 4.649 | 241 |
| Requests órfãos, linhas brutas / chaves únicas | 121 / 120 | 115 / 114 | 6 / 6 |
| Responses órfãs, linhas brutas / chaves únicas | 51 / 50 | 50 / 49 | 1 / 1 |

O escopo completo correlaciona por `transaction` mesmo antes da filtragem e verifica se o par cruza ambientes. O dump tem **0 pares entre ambientes**. A Gold de produção usará somente as entradas `api`.

Dos 30 pares que cruzam a meia-noite, todos em produção, **19** vão de 26/07 para 27/07 e **11** de 27/07 para 28/07. Pela data do request, a referência diária de produção tem **2.251 chamadas em 26/07**, **2.398 em 27/07** e nenhuma chamada com competência em 28/07.

## HTTP, rate limit e consistência temporal

| Status HTTP | Todas, brutas | Todas, únicas | Produção, brutas | Produção, únicas |
|---:|---:|---:|---:|---:|
| 200 | 3.827 | 3.806 | 3.633 | 3.612 |
| 201 | 255 | 253 | 243 | 241 |
| 204 | 106 | 106 | 100 | 100 |
| 400 | 230 | 228 | 220 | 218 |
| 401 | 129 | 127 | 124 | 123 |
| 404 | 212 | 211 | 203 | 202 |
| 429 | 130 | 130 | 126 | 126 |
| 500 | 57 | 57 | 55 | 55 |
| 503 | 22 | 22 | 21 | 21 |

| Período 429 | Todas as responses | Produção | Homologação |
|---|---:|---:|---:|
| `segundo` | 44 | 40 | 4 |
| `minuto` | 40 | 40 | 0 |
| `hora` | 46 | 46 | 0 |

Os limites observados foram 3 (44 responses), 120 (40) e 5.000 (46). Houve zero status fora de 100–599, zero durações ausentes, nulas, negativas ou iguais a zero e zero ocorrências de campos de rate limit fora de 429.

- Nas **5.032 linhas de request** e **4.968 de response**, `date` convertido para epoch coincide com `startTime` ou `endTime`, respectivamente, na precisão observada.
- Nos **4.890 pares** (4.649 de produção), o resíduo de `endTime - startTime - duration` variou de **−0,691 a +0,707 µs**. A comparação pelo intervalo entre os dois campos `date` produziu os mesmos extremos. **0 pares** excederam a tolerância absoluta de 1 µs e **0** tiveram fim anterior ao início.
- Houve **0 divergências** entre os pares para empresa, recurso, operação, método, rota e versão. Dimensões da Gold devem vir do request. A duração registrada pela response preserva a precisão original e será a referência das métricas.

## Reconciliação esperada

As equações usam contagens do perfilador como referência independente. [Implementação e critérios de aceite](requirements_traceability.md)

```text
Bronze          10.000 = 0 inválidos + 492 homologação + 47 duplicatas de produção + 9.461 Silver
Silver request   4.763 = 4.649 pares + 114 requests órfãos
Silver response  4.698 = 4.649 pares + 49 responses órfãs
Silver total     9.461 = 2 × 4.649 + 114 + 49
Gold chamadas    4.649 = 2.251 na competência 2026-07-26 + 2.398 na competência 2026-07-27
```

## Decisões e limites do perfilador

- A leitura mantém os bytes do arquivo intactos. O relatório emite agregados e hashes, sem valores de payload ou identificadores de transação.
- O inventário de schema usa caminhos de objetos por tipo de evento e conta ausências em relação a todos os objetos daquele tipo. Arrays são contados pelo tipo do contêiner. O contrato valida estrutura, tipos e chaves de correlação. Regras como duração não positiva e código HTTP fora da faixa aparecem como anomalias separadas.
- A referência usa a data civil do timestamp em seu offset de origem. A precisão das comparações respeita o suporte de microssegundos do parser de datas e os números JSON decodificados pelo Python. A tolerância de 1 µs serve para esta análise.
- Os agrupamentos mantêm em memória os eventos válidos e a assinatura dos payloads. Isso atende ao dump de 10.000 linhas. A referência mede o conteúdo fornecido e não distingue atraso de entrega de ausência definitiva, pois o dump não inclui metadados de chegada do Kafka.
