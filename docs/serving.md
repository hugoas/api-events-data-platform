# Serving DuckDB

O banco padrão é `/opt/airflow/lake/serving/api_analytics.duckdb`. A variável `SERVING_DB_PATH` permite escolher outro caminho. Use um volume persistido para preservar o banco quando o contêiner for removido. As verificações usaram DuckDB 1.4.4.

## Fonte e publicação

O publicador exige evidência de qualidade Gold bem-sucedida e compara as versões e identidades das tabelas Delta. No Airflow, usa o recibo do run e exige o relatório do mesmo run. Na CLI, usa as versões correntes e um relatório compatível no diretório configurado. `--quality-report` seleciona um arquivo específico. Relatórios gerados antes de a identidade da tabela fazer parte do contrato precisam ser renovados com `src.data_quality gold`.

O Spark resolve a leitura com `versionAsOf`. O DuckDB importa somente os Parquets temporários exportados desses snapshots, com projeção e tipos explícitos. O banco publicado contém tabelas locais, e a consulta pode ser feita com apenas DuckDB. A exportação e a reconciliação ocorrem integralmente em cada publicação nova, com armazenamento intermediário proporcional ao tamanho das duas tabelas.

A publicação constrói um banco candidato no mesmo volume, dentro de uma transação DuckDB. Confere schema, cardinalidades, transações únicas e totais por data e status contra o detalhe pareado. Após o checkpoint e o fechamento do candidato, `os.replace` troca o arquivo no filesystem Linux do Docker. Uma falha antes da troca conserva a publicação anterior. O replay compara versões, identidades, contrato e fingerprints de conteúdo e definições de views antes de reutilizar o arquivo.

Um bloqueio local via `flock` coordena publicadores que usam esta CLI. Execute o publicador nos contêineres Linux do Compose. O consumo deve abrir o arquivo em modo somente leitura. Uma conexão já aberta pode continuar na publicação anterior. Para ler a publicação nova, abra uma nova sessão depois de encerrar as conexões anteriores. O teste de substituição usa o volume Linux visto pelos contêineres em um host Windows. A substituição com um leitor aberto em uma montagem de filesystem Windows depende dos bloqueios nativos. [Concorrência no DuckDB 1.4](https://duckdb.org/docs/1.4/connect/concurrency)

## Contrato do banco

| Tabela | Colunas e tipos |
|---|---|
| `api_daily_metrics` | `data DATE`, `app_id BIGINT`, `app_homologado BOOLEAN`, `total_calls BIGINT`, `avg_duration` e `p95_duration` em `DOUBLE`, `idEmpresa`, `plano`, `resource`, `method`, `api_version` e `status_code` em `VARCHAR`. |
| `api_call_audit` | `httpStatusCode INTEGER`, `duration DOUBLE`, `crosses_midnight BOOLEAN`, `data` e `response_date` em `DATE`, `request_timestamp` e `response_timestamp` em `TIMESTAMPTZ`, `transaction`, `correlation_status`, `period`, `status_code` e `duration_quality` em `VARCHAR`. |
| `serving_metadata` | `published_at TIMESTAMPTZ`, `contract_version INTEGER`, `publication_id`, `quality_report_id` e `quality_run_id` em `VARCHAR`, `source_snapshots`, `cardinalities` e `validation_result` em `JSON`. |

As dimensões opcionais mantêm seus nulos. A chave técnica da transação sustenta auditoria e unicidade. A projeção conserva data, instante, classe da correlação, status, janela e latência. Dados brutos e identificadores de usuário permanecem nas camadas de origem. O identificador da empresa fica nas métricas para permitir a agregação solicitada por empresa. As sessões de consulta usam UTC e os instantes mantêm resolução de microssegundos.

Quando uma consulta seleciona um `TIMESTAMPTZ`, a CLI serializa o resultado no DuckDB para preservar os microssegundos sem dependência Python adicional. O tipo armazenado no banco continua sendo `TIMESTAMPTZ`.

## Consultas

`sql/views.sql` define `matched_calls` e `global_latency`. `sql/queries.sql` contém os onze exemplos abaixo.

| Consulta | Base e denominador |
|---|---|
| Volume diário | Soma de `total_calls` pela competência do request. Dias sem chamadas têm ausência de grupo. |
| Distribuição por HTTP | Contagem dos pares por código e descrição Gold. |
| Taxa de sucesso | Códigos 2xx divididos por todas as chamadas pareadas. |
| Distribuição dos erros | Contagem dos pares com códigos 4xx ou 5xx, por classe e código. |
| Rate limit | Pares HTTP 429 por janela. A participação usa todos os pares HTTP 429. |
| Latência | Durações dos pares marcadas `VALID`. |
| Volume por empresa | Soma de chamadas por `idEmpresa`. O exemplo mostra as dez primeiras. |
| Volume por recurso | Soma por `resource`, `method` e `api_version`. |
| Órfãos | Requests órfãos divididos por todas as transações com request. Responses órfãs divididas por todas as transações com response. |
| Passagem de meia-noite | Pares com `crosses_midnight`, por datas locais dos dois eventos. |
| Concentração acima de 60 s | Soma das durações válidas acima de 60 s dividida pela soma de todas as durações válidas. |

A média global usa cada duração válida diretamente. O p95 discreto seleciona a posição `ceil(0,95 × n)` na amostra ordenada. O contínuo interpola em `0,95 × (n − 1)`, com índice de base zero. O aproximado do DuckDB usa T-Digest. O aproximado da Gold continua disponível em `api_daily_metrics.p95_duration` no grão oficial e foi calculado com `percentile_approx` do Spark. A conferência global usa o p95 discreto contra a referência independente de mesma posição. Métodos diferentes podem retornar valores diferentes. [Agregações no DuckDB 1.4](https://duckdb.org/docs/1.4/sql/functions/aggregates) · [Agregações aproximadas](https://duckdb.org/docs/current/sql/functions/aggregates)

## Data Quality

Os 163 órfãos aparecem no valor observado de `gold.api_call_audit.reconciliation`. São 114 requests sem response e 49 responses sem request, reconciliados com a Silver. A regra é `ERROR` e ficou em `PASS`. Os warnings do catálogo sinalizam condições próprias, como registros Bronze inválidos, variantes divergentes na Silver, duração inválida, status sem mapeamento e período 429 inválido. Nenhuma delas ocorreu no dataset original. Duplicatas exatas na Bronze, concentração de chamadas longas e divergência de host são indicadores `INFO`. Os 30 pares entre datas distintas integram a reconciliação e passaram no controle temporal.

## Resultados sobre o dataset original

O gate Gold aprovou 20 de 20 regras em 138,867 s. A publicação standalone usou as duas Gold na versão 0, gravou **4.244 linhas agregadas** e **4.812 linhas de auditoria** e reconciliou **4.649 chamadas**. A publicação levou 57,699 s após iniciar a SparkSession. O replay levou 41,644 s e manteve o mesmo ID de publicação e o arquivo de **1.323.008 bytes**.

| Consulta | Resultado observado |
|---|---|
| Volume diário | 2.251 em 26/07/2026, 2.398 em 27/07/2026 e zero em 28/07/2026. |
| Distribuição HTTP | 200 com 3.571, 201 com 239, 204 com 100, 400 com 216, 401 com 121, 404 com 202, 429 com 125, 500 com 55 e 503 com 20. |
| Sucesso | 3.910 de 4.649, ou 84,1041%. |
| Erros | 664 chamadas 4xx e 75 chamadas 5xx. |
| Rate limit | 40 `segundo`, 40 `minuto` e 45 `hora`, correspondentes a 32%, 32% e 36% dos pares 429. |
| Latência | 4.649 durações válidas. Média 2,969096579 s, p95 discreto 1,373411364 s, contínuo 1,373248370 s e aproximado DuckDB 1,384382739 s. |
| Volume por empresa | Os maiores volumes foram 32, 31 e 30 chamadas. |
| Volume por recurso | 15 combinações. As duas maiores foram Pedidos GET v3 com 593 e Produtos GET v3 com 551. |
| Órfãos | 114 de 4.763 requests (2,3934%) e 49 de 4.698 responses (1,0430%). |
| Meia-noite | 19 pares de 26 para 27/07 e 11 de 27 para 28/07. |
| Cauda acima de 60 s | 40 chamadas, com 12.002,071365189 s de 13.803,329996762 s, ou 86,9506%. |

O p95 discreto global coincidiu com a referência independente e com o valor aproximado do Spark observado na Etapa 5. O contínuo e o aproximado DuckDB exibiram diferenças compatíveis com seus métodos.

A comparação linha a linha confirmou igualdade das 4.244 métricas Gold e das 4.812 linhas da projeção de auditoria, incluindo nulos e igualdade dos instantes em microssegundos. Os fingerprints da Bronze, das duas Silver e das duas Gold coincidiram com a etapa anterior.

| Tabela Delta | Versões antes | Versões depois |
|---|---|---|
| `bronze/events` | 0, 1 | 0, 1 |
| `silver/api_request` | 0 | 0 |
| `silver/api_response` | 0 | 0 |
| `gold/api_call_audit` | 0 | 0 |
| `gold/api_daily_metrics` | 0 | 0 |

## Verificações de publicação

A fixture usa as versões 0 e 1 em tabelas Delta temporárias. Um relatório bloqueado ou de outra versão impede a publicação. Uma falha injetada na troca do arquivo preserva o SHA-256 anterior e remove os temporários. Na nova tentativa, a conexão que já estava aberta lê a data antiga e uma nova conexão encontra somente a data do snapshot novo. O replay da versão 0 mantém os bytes do banco. A CLI executa os onze exemplos sem carregar `pyspark` e o teste de `TIMESTAMPTZ` confirma os seis dígitos de microssegundos.

A regressão no interpretador do pipeline terminou com 26 aprovados e 3 pulados em 470,05 s. Os três testes de DagBag passaram separadamente no interpretador do Airflow, em 2,348 s.

O scheduler do Airflow executou a DAG completa e o replay no projeto Compose isolado `api-events-orchestration-check`. As cinco tabelas Delta já estavam persistidas. O primeiro run partiu de um volume sem banco DuckDB. As oito tarefas de cada run tiveram sucesso na primeira tentativa. Os dois ramos Silver rodaram em paralelo por 105,043 s na primeira execução e por 72,817 s no replay.

| Run | Ação | Duração da tarefa | Duração após iniciar a SparkSession |
|---|---|---:|---:|
| `stage8_serving_first` | `published` | 59,977 s | 44,723 s |
| `stage8_serving_replay` | `unchanged` | 30,619 s | 24,184 s |

Os dois runs usaram ambas as fontes em versão 0. O arquivo de 1.323.008 bytes manteve o SHA-256 `d47abce4aad001da1d9e9897e7cddbb7a6f7cab12da7156f2df237fbfdbe8ad1` e o ID `66c97aec919c416db2db9d97e29b889c`. Os metadados conservaram o run que criou a publicação. A conferência das cinco tabelas Delta confirmou as mesmas versões, operações de commit e cardinalidades após ambas as execuções.

Na simulação `stage8_blocked_gate`, o recibo de teste apontou para a versão 9 das duas Gold, quando as tabelas estavam na versão 0. O gate executou 20 regras e registrou uma falha bloqueante em `gold.snapshots`. O scheduler terminou `validate_gold` em `failed` e marcou `publish_serving` como `upstream_failed` com zero tentativas. O SHA-256 do banco e o estado das cinco tabelas Delta ficaram iguais aos da execução anterior.
