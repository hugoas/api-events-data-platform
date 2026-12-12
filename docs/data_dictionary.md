# Dicionário de dados

## Tabela Bronze

A Bronze preserva uma linha por ocorrência física do JSON Lines. A tabela Delta fica em `BRONZE_TABLE_PATH`, com padrão `<DATA_LAKE_ROOT>/bronze/events`. Os campos desconhecidos são preservados em `raw_payload`.

| Campo | Tipo Spark SQL | Regra |
|---|---|---|
| `record_id` | `STRING` | SHA-256 do texto UTF-8 `<file_hash>:<line_number>`. Identifica a ocorrência física. |
| `event_hash` | `STRING` | SHA-256 dos bytes em `raw_payload`. Linhas iguais compartilham o hash. |
| `file_hash` | `STRING` | SHA-256 de todos os bytes do arquivo original, incluindo terminadores. |
| `source_file` | `STRING` | Nome do primeiro arquivo ingerido para aquele conteúdo, sem caminho. O Compose informa o nome original quando a montagem usa um alias. |
| `line_number` | `BIGINT` | Número da linha física a partir de 1, incluindo linhas vazias. |
| `batch_id` | `STRING` | Valor de `file_hash`, usado como identidade lógica do lote. |
| `raw_payload` | `BINARY` | Bytes da linha, excluindo LF ou CRLF. Para eventos UTF-8 válidos, o consumidor pode usar `decode(raw_payload, 'UTF-8')`. |
| `event_type` | `STRING` | Valor textual de `action`, quando recuperável. |
| `transaction` | `STRING` | Valor textual da chave de correlação, quando recuperável. |
| `environment` | `STRING` | Valor textual do ambiente, inclusive quando não reconhecido. |
| `event_timestamp` | `TIMESTAMP` | Instante de `date` normalizado para UTC, com precisão de microssegundos. Nulo se irrecuperável. |
| `event_date` | `DATE` | Data civil no offset original de `date`. É a coluna de partição. Nula se o timestamp não for recuperável. |
| `ingestion_timestamp` | `TIMESTAMP` | Instante UTC capturado para as novas linhas do lote. |
| `is_valid` | `BOOLEAN` | Verdadeiro quando a lista de erros estiver vazia. |
| `validation_errors` | `ARRAY<STRING>` | Lista de códigos de validação, sem valores de campos do evento. |

## Validação estrutural

A Bronze valida o mesmo conjunto de campos obrigatórios e opcionais utilizado no [profiling](data_profiling.md). Campos opcionais podem estar ausentes ou nulos. Registros com campos obrigatórios ausentes, tipo incompatível, ambiente desconhecido, identificadores fora do contrato ou data sem offset são preservados com seus erros. Linhas vazias, UTF-8 inválido, JSON malformado ou ambíguo e raízes não-objeto recebem códigos próprios.

O parser valida UTF-8 e trabalha com um schema Spark explícito para as colunas extraídas. Métricas HTTP, duration e consistência entre request e response permanecem indicadores de qualidade independentes. Um registro estruturalmente inválido com `date` legível mantém seu timestamp e sua partição. Quando a data é irrecuperável, a linha fica na partição nula do Delta.

## Identidade e falhas

A leitura local enumera as linhas em modo binário, em uma única passagem junto com o cálculo de `file_hash`. Isso torna as posições determinísticas, inclusive com payloads idênticos, linhas vazias e bytes inválidos. Um arquivo com o mesmo conteúdo e outro nome produz o mesmo lote lógico. A igualdade exata da linha exclui o terminador físico. Equivalência semântica de JSON pode ocorrer entre linhas de bytes diferentes e é medida separadamente pelo perfilador.

O `MERGE` tem apenas a cláusula de inserção para `record_id` ausente. A reexecução preserva `source_file`, `ingestion_timestamp` e os demais valores originais. Um bloqueio consultivo do sistema de arquivos, fora da pasta da tabela e resolvido pelo caminho de destino, faz falhar imediatamente uma segunda instância da CLI que tente escrever na mesma tabela no volume Linux compartilhado. O sistema operacional libera o bloqueio quando o processo termina. O arquivo de bloqueio permanece no diretório pai para manter o mesmo inode entre execuções.

A criação da tabela vazia e o `MERGE` são commits separados. Uma falha antes do commit do `MERGE` pode deixar a tabela vazia ou arquivos de dados fora do snapshot visível. Uma falha depois do commit pode impedir o log de sucesso, mesmo com os registros já publicados. Reexecutar o arquivo pelo mesmo caminho de tabela reconcilia as ocorrências pelo `record_id`. A exclusão mútua cobre escritores que usam esta CLI e o mesmo volume local. Escritores externos ou armazenamento distribuído exigem coordenação própria.

A leitura acumula os bytes do arquivo no driver antes de criar o DataFrame. A validação e a escrita ocorrem no Spark. Essa escolha atende ao dump de aproximadamente 5 MB. Para arquivos grandes, seria preciso uma fonte que fornecesse offset estável da ocorrência sem carregar todo o conteúdo no driver. O arquivo de origem precisa permanecer imutável durante a leitura. A montagem somente para leitura protege o acesso pelo contêiner.

## Execução de referência

O Pytest passou com **13 testes em 104,79 s** no Docker. As durações abaixo são do processamento registrado pela CLI, excluída a inicialização da SparkSession.

| Execução com o dataset original | Inseridos | Já presentes | Inválidos | Total na tabela | Duração |
|---|---:|---:|---:|---:|---:|
| Primeira | 10.000 | 0 | 0 | 10.000 | 50,736 s |
| Segunda | 0 | 10.000 | 0 | 10.000 | 39,888 s |

O perfilador independente confirmou 50 ocorrências excedentes por bytes iguais e 50 por JSON normalizado. A Bronze mantém as 50 ocorrências como registros distintos. A segunda execução ainda lê, valida e reconcilia o arquivo. O Spark emitiu avisos sobre tarefas de aproximadamente 2,7 MiB, coerentes com a materialização do arquivo no driver.

A leitura da tabela persistida confirmou os 15 campos e tipos da tabela acima. O leitor Spark expõe todos os campos como anuláveis. A ingestão preenche os campos de identidade e auditoria em todas as linhas, verificados na integração. No histórico observado, a versão 0 criou a tabela vazia e a versão 1 inseriu 10.000 linhas via `MERGE`. A segunda execução terminou sem gerar um novo commit.

| Partição persistida | `api` | `q-api` | Total |
|---|---:|---:|---:|
| 2026-07-26 | 4.603 | 283 | 4.886 |
| 2026-07-27 | 4.894 | 209 | 5.103 |
| 2026-07-28 | 11 | 0 | 11 |
| **Total** | **9.508** | **492** | **10.000** |

## Tabelas Silver

`silver/api_request` e `silver/api_response` expõem uma linha por `transaction` dentro de cada tipo. A fonte é um snapshot Delta da Bronze. Somente ocorrências com `is_valid = true`, `environment = 'api'` e o tipo correspondente entram na seleção. A nulabilidade abaixo descreve o contrato lógico. O leitor Delta pode expor colunas obrigatórias como anuláveis.

### Campos comuns

| Campo | Tipo Spark SQL | Nulabilidade lógica | Origem e transformação |
|---|---|---|---|
| `transaction` | `STRING` | Obrigatório | Bronze, chave de deduplicação dentro de cada tabela. |
| `event_type` | `STRING` | Obrigatório | Bronze, tipo original do log. |
| `environment` | `STRING` | Obrigatório | Bronze, exclusivamente `api`. |
| `event_timestamp` | `TIMESTAMP` | Obrigatório | Bronze, instante UTC com microssegundos. |
| `event_date` | `DATE` | Obrigatório | Bronze, data no offset original. Coluna de partição física. |
| `idEmpresa` | `STRING` | Obrigatório | `userIdentifier.value`. Mantém zeros à esquerda. |
| `host` | `STRING` | Obrigatório | `host` do payload. |
| `ip` | `STRING` | Obrigatório | `ip` do payload, excluído dos logs. |
| `resource` | `STRING` | Obrigatório | `integration.in.resource`. |
| `action` | `STRING` | Obrigatório | `integration.in.action`, operação da API. |
| `method` | `STRING` | Obrigatório | `integration.in.method`. |
| `path` | `STRING` | Obrigatório | `integration.in.path`. |
| `api_version` | `STRING` | Obrigatório | `integration.in.api_version`. |
| `record_id` | `STRING` | Obrigatório | Bronze, identifica a ocorrência sobrevivente. |
| `event_hash` | `STRING` | Obrigatório | Bronze, hash exato do payload sobrevivente. |
| `file_hash` | `STRING` | Obrigatório | Bronze, hash do arquivo de origem. |
| `source_file` | `STRING` | Obrigatório | Bronze, primeiro nome registrado para o arquivo. |
| `line_number` | `BIGINT` | Obrigatório | Bronze, posição física da ocorrência. |
| `batch_id` | `STRING` | Obrigatório | Bronze, chave do lote de origem. |
| `ingestion_timestamp` | `TIMESTAMP` | Obrigatório | Bronze, instante de ingestão da ocorrência sobrevivente. |
| `candidate_count` | `BIGINT` | Obrigatório | Número de ocorrências elegíveis da transação naquele tipo. |
| `exact_duplicate_count` | `BIGINT` | Obrigatório | Ocorrências elegíveis menos hashes de payload bruto distintos. |
| `semantic_duplicate_count` | `BIGINT` | Obrigatório | Hashes brutos distintos menos hashes semânticos distintos. Conta apenas equivalências adicionais. |
| `divergent_payload_count` | `BIGINT` | Obrigatório | Variantes semânticas distintas menos uma. Valor positivo identifica conflito. |

### Campos exclusivos de `api_request`

| Campo | Tipo Spark SQL | Nulabilidade lógica | Origem e transformação |
|---|---|---|---|
| `app_id` | `BIGINT` | Opcional | `data.aplicativo.id`. |
| `app_homologado` | `BOOLEAN` | Opcional | `data.aplicativo.homologado`. Preserva `false` e pode estar ausente em produção. |
| `plano` | `STRING` | Opcional | `data.plano.nome`. |
| `user_id` | `BIGINT` | Obrigatório | `data.usuario.id`. Preserva 0 para usuário anônimo. |
| `startTime` | `DECIMAL(26,9)` | Obrigatório | `data.startTime` em segundos desde epoch, com escala decimal fixa. |
| `parameters` | `STRING` | Obrigatório | Objeto `data.parameters` em JSON. Mantém as chaves e os tipos variáveis por rota. |

### Campos exclusivos de `api_response`

| Campo | Tipo Spark SQL | Nulabilidade lógica | Origem e transformação |
|---|---|---|---|
| `endTime` | `DECIMAL(26,9)` | Obrigatório | `data.endTime` em segundos desde epoch, com escala decimal fixa. |
| `httpStatusCode` | `INT` | Obrigatório | `data.httpStatusCode`. |
| `duration` | `DOUBLE` | Obrigatório | `integration.in.duration` em segundos, conforme o enunciado. |
| `period` | `STRING` | Opcional | `data.period`, janela de rate limit quando presente. |
| `limit` | `INT` | Opcional | `data.limit`, limite de rate limit quando presente. |

### Deduplicação, auditoria e reprocessamento

A Silver decodifica `raw_payload` como UTF-8. O parsing tipado usa schemas separados para request e response. Uma incompatibilidade no payload selecionado interrompe a publicação da tabela. O job registra somente o tipo de falha e agregados. A Bronze continua disponível para investigar ocorrências com a mesma transação e tipo.

A janela separa os candidatos por `transaction` e ordena por `event_timestamp DESC`, `file_hash ASC`, `line_number ASC` e `record_id ASC`. O timestamp mais recente é uma política técnica para resolver conflitos. A ordenação escolhida independe da chegada e a correção do conteúdo depende da fonte.

Para auditoria, a equivalência semântica ignora espaços e ordem de chaves de objetos, preserva a ordem de arrays e normaliza representações numéricas de mesmo valor com decimal exato. Strings numéricas continuam distintas de números. As três categorias de duplicidade são disjuntas e sua soma equivale a `candidate_count - 1`. A versão real do dump tem as mesmas contagens por bytes e por equivalência semântica, sem variantes divergentes.

Cada execução fixa a versão Bronze Delta mais recente ao começar e lê o conjunto elegível completo. A primeira escrita cria a tabela particionada. Execuções seguintes usam `MERGE` pela transação em todas as partições. Um sobrevivente mais recente pode mover a linha para outra data. Uma chegada tardia mais antiga pode atualizar os contadores de auditoria mantendo o mesmo sobrevivente. Repetir o mesmo snapshot deixa as colunas de negócio, linhagem e auditoria iguais.

O cálculo reavalia todo o histórico elegível da Bronze. Antes do `MERGE`, o job compara sobrevivente e contadores com a Silver e exclui do write as transações idênticas. Um snapshot sem diferenças termina sem commit. A estratégia pressupõe uma Bronze append-only. Cada tabela tem seu próprio bloqueio consultivo no volume local. Requests e responses podem executar em paralelo, e cada execução registra a versão Bronze que leu. O `MERGE` é atômico por tabela.

### Execução de referência da Silver

O Pytest passou com **15 testes em 239,22 s** no Docker. A leitura das tabelas persistidas confirmou 30 colunas para requests e 29 para responses, com os tipos descritos acima e partição física por `event_date`.

| Tabela | Elegíveis | Duplicatas exatas excedentes | Linhas e transações únicas | Primeira execução | Reprocessamento |
|---|---:|---:|---:|---:|---:|
| `api_request` | 4.783 | 20 | 4.763 | 76,860 s | 62,573 s |
| `api_response` | 4.725 | 27 | 4.698 | 68,570 s | 91,201 s |
| **Total** | **9.508** | **47** | **9.461** | | |

Cada primeira execução fez um commit `WRITE` na versão 0. O reprocessamento de ambas as tabelas registrou zero inserções, atualizações e commits. As quatro execuções usaram a versão 1 da Bronze, com 10.000 linhas. Nenhuma linha da Silver pertence à homologação, nenhuma transação real apresentou conflito e não houve duplicatas semânticas adicionais às exatas. A releitura confirmou a linhagem dos sobreviventes na Bronze.

| Partição Silver | Requests | Responses |
|---|---:|---:|
| 2026-07-26 | 2.319 | 2.255 |
| 2026-07-27 | 2.444 | 2.432 |
| 2026-07-28 | 0 | 11 |
| **Total** | **4.763** | **4.698** |

A Silver preservou 122 requests com aplicativo e homologação nulos, 97 sem plano e 1.507 com usuário anônimo. As 126 responses HTTP 429 têm 40 janelas `segundo`, 40 `minuto` e 46 `hora`, conforme o profiling independente.

## Tabelas Gold

Cada execução fixa separadamente as versões Delta de `silver/api_request` e `silver/api_response`, registra o par de versões e valida que cada `transaction` é única e preenchida em cada entrada. Um `FULL OUTER JOIN` exclusivamente por `transaction` preserva os dois tipos de órfãos e permite parear eventos em datas distintas. A competência de chamadas completas é a data local do request.

### `api_daily_metrics`

Grão de uma linha por combinação das nove dimensões abaixo, considerando apenas transações `MATCHED`. A partição física é `data`.

| Campo | Tipo Spark SQL | Origem e regra |
|---|---|---|
| `data` | `DATE` | `event_date` da Silver Request. |
| `idEmpresa` | `STRING` | Silver Request. |
| `app_id` | `BIGINT` | Silver Request, opcional. |
| `app_homologado` | `BOOLEAN` | Silver Request, opcional. |
| `plano` | `STRING` | Silver Request, opcional. |
| `resource`, `method`, `api_version` | `STRING` | Silver Request. |
| `status_code` | `STRING` | Descrição do código e, quando reconhecida para 429, a janela da Silver Response. |
| `total_calls` | `BIGINT` | `count(*)` das chamadas completas no grupo. |
| `avg_duration` | `DOUBLE` | `avg` da duração válida em segundos. A acumulação usa decimal com 15 casas para reduzir a sensibilidade à ordem de soma. |
| `p95_duration` | `DOUBLE` | `percentile_approx` a 0,95 sobre as durações válidas. É uma estimativa de posição na distribuição. `--accuracy` controla a precisão, com padrão 10.000. |

O status desconhecido recebe exatamente `Não mapeado`. HTTP 429 com `segundo`, `minuto` ou `hora` recebe a descrição seguida do período. Quando o período falta ou é inesperado, a descrição fica `429 - Too Many Requests` e a auditoria sinaliza a ocorrência.

A fonte de latência é `duration` da Silver Response. O resíduo absoluto em relação a `endTime - startTime` pode ser de até 1 µs por padrão. Durações nulas, negativas, não finitas ou inconsistentes e pares sem epoch comparável são sinalizados na auditoria. Essas chamadas entram em `total_calls`, e seus valores ficam fora da média e do p95. Grupos sem duração válida têm média e p95 nulos. O p95 global é calculado diretamente das durações dos pares elegíveis.

### `api_call_audit`

Grão de uma linha por transação da união das chaves Silver. O lado ausente em cada categoria de órfão tem os campos correspondentes nulos. A tabela é escrita sem partição física para o volume atual.

| Campo | Tipo Spark SQL | Origem e regra |
|---|---|---|
| `transaction` | `STRING` | Chave do full outer join. |
| `correlation_status` | `STRING` | `MATCHED`, `REQUEST_ONLY` ou `RESPONSE_ONLY`. |
| `request_record_id`, `response_record_id` | `STRING` | `record_id` de cada Silver, também chave da ocorrência Bronze. |
| `request_timestamp`, `response_timestamp` | `TIMESTAMP` | Instantes UTC de cada evento Silver. |
| `data`, `response_date` | `DATE` | Datas locais originais dos dois eventos. |
| `idEmpresa`, `plano`, `resource`, `method`, `api_version` | `STRING` | Dimensões da Silver Request. |
| `app_id` | `BIGINT` | Dimensão da Silver Request. |
| `app_homologado` | `BOOLEAN` | Dimensão da Silver Request. |
| `startTime`, `endTime` | `DECIMAL(26,9)` | Início da Silver Request e fim da Silver Response. |
| `epoch_elapsed` | `DECIMAL(27,9)` | Diferença entre os dois epochs em segundos. |
| `httpStatusCode`, `limit` | `INT` | Campos originais da Silver Response. |
| `period`, `status_code` | `STRING` | Janela original e descrição derivada da Silver Response. |
| `invalid_rate_limit_period` | `BOOLEAN` | HTTP 429 sem uma janela reconhecida. |
| `duration` | `DOUBLE` | Duração original da Silver Response, mantida para auditoria. |
| `duration_quality` | `STRING` | `VALID`, `NULL_DURATION`, `NEGATIVE_DURATION`, `NON_FINITE_DURATION`, `MISSING_EPOCH`, `INCONSISTENT_DURATION` ou `NOT_APPLICABLE` para órfãos. |
| `common_field_mismatches` | `ARRAY<STRING>` | Nomes dos campos comuns divergentes no par, sem conteúdo ou identificadores no log. |
| `crosses_midnight` | `BOOLEAN` | Indica que as datas locais do par são diferentes. |

A auditoria compara, com igualdade que considera nulos, `idEmpresa`, `resource`, `action`, `method`, `path`, `api_version`, `environment`, `ip` e `host`. Divergências permanecem auditáveis pelos dois `record_id`. O par continua elegível, com as dimensões do request e os atributos HTTP e de latência da response. Mudança de host é informativa, pois os eventos podem ser emitidos em servidores distintos.

### Publicação e recuperação

A Gold recompõe todo o resultado dos snapshots Silver a cada execução. A reconciliação compara as cardinalidades de entrada, as três classes do join e a soma das chamadas antes da publicação. Compara-se cada saída como multiconjunto com o snapshot Delta atual, incluindo chaves de dimensão nulas. Uma saída com diferenças é substituída em uma transação Delta e uma saída idêntica conserva sua versão. Isso permite remover grupos obsoletos e recalcular o p95 após mudanças ou chegadas tardias.

O bloqueio local serializa publicações da Gold. A auditoria é publicada antes das métricas, em commits separados. Uma falha entre as duas escritas pode deixar a auditoria à frente das métricas. Em caso de falha, execute a Gold novamente após a conclusão das duas Silver. A reexecução compara as duas saídas com o par de snapshots então selecionado e regrava somente a saída divergente. A confirmação de sucesso ocorre depois das duas publicações. Os commits que alteram conteúdo registram as versões Silver, a precisão do percentil e a tolerância de duração. O replay registra o par lido no log mesmo quando conserva as versões Gold.

O cálculo é batch e a escrita é seletiva por tabela. As versões Silver são fixadas por tabela e podem representar instantes diferentes caso outra execução escreva durante a captura. Para uma publicação coordenada, execute a Gold após as duas transformações Silver.

### Execução de referência da Gold

Foram usadas a versão 0 de `api_request` e a versão 0 de `api_response`. A primeira execução levou 144,096 s e fez um commit `WRITE` na versão 0 de cada tabela. O replay levou 82,846 s e registrou zero commits. Os tempos excluem a inicialização da SparkSession.

O Pytest no Docker concluiu **20 testes em 339,55 s**, incluindo as regressões da Bronze, da Silver e da infraestrutura.

A releitura confirmou os schemas persistidos, com 28 colunas na auditoria e 12 nas métricas, e as partições físicas `data=2026-07-26` e `data=2026-07-27`. Os fingerprints dos arquivos de dados e dos logs Delta da Bronze e das duas Silver coincidiram antes e depois das execuções.

| Reconciliação | Resultado |
|---|---:|
| Requests Silver = 4.649 pares + 114 requests órfãos | 4.763 |
| Responses Silver = 4.649 pares + 49 responses órfãs | 4.698 |
| Transações distintas = 4.649 pares + 114 requests órfãos + 49 responses órfãs | 4.812 |
| Total de órfãos | 163 |
| Pares que atravessam a meia-noite | 30 |
| Soma de `total_calls` | 4.649 |
| Linhas agregadas | 4.244 |

Os requests órfãos representam 114 de 4.763 requests (2,39%). As responses órfãs representam 49 de 4.698 responses (1,04%). Somados, os órfãos representam 163 de 4.812 transações (3,39%). A competência de 26/07/2026 tem 2.251 chamadas, a de 27/07/2026 tem 2.398 e a de 28/07/2026 tem zero.

Todas as 4.649 durações pareadas passaram nas regras de latência. A média global foi 2,969096579 s e o p95 global foi 1,373411364 s, ambos calculados diretamente sobre os pares. A auditoria registrou 4.530 divergências de host e zero divergências nos demais campos comuns comparados.

| Status pareado | Chamadas |
|---|---:|
| 200 - OK | 3.571 |
| 201 - Created | 239 |
| 204 - No Content | 100 |
| 400 - Bad Request | 216 |
| 401 - Unauthorized | 121 |
| 404 - Not Found | 202 |
| 429 - Too Many Requests - segundo | 40 |
| 429 - Too Many Requests - minuto | 40 |
| 429 - Too Many Requests - hora | 45 |
| 500 - Internal Server Error | 55 |
| 503 - Service Unavailable | 20 |

Das 126 responses 429 da Silver, 125 foram pareadas. A response 429 órfã é da janela `hora`.
