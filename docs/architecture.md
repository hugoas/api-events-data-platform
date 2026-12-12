# Arquitetura local implementada e orquestração

O projeto executa o pipeline batch em Docker Compose, com Spark local e o lake em um volume Docker. `publish_serving` sucede `validate_gold` e exige recibo e relatório Gold do mesmo run para ler os snapshots validados. O desenho distribuído proposto está em outro documento. [Serving local](serving.md) · [Arquitetura futura de produção](production_architecture.md)

## Validação complementar da Gold

Foram lidas as 4.649 chamadas pareadas de `gold/api_call_audit` no Spark e recalculadas as estatísticas a partir da duração de cada response. A referência independente usou a biblioteca padrão do Python sobre o JSON original, com números decimais e a posição `ceil(p × n)` na lista ordenada, sem interpolação. O Spark usou `percentile_approx` com `accuracy=10000`. Os percentis apresentados coincidiram nesta amostra.

| Estatística | Segundos |
|---|---:|
| Mínimo | 0,007603739 |
| Máximo | 574,294566537 |
| Média | 2,969096579 |
| Mediana | 0,233451592 |
| P90 | 0,870842394 |
| P95 | 1,373411364 |
| P99 | 4,831635362 |
| P99,9 | 503,173000402 |

| Limiar estrito | Chamadas | Segundos acumulados | Participação nos 13.803,329996762 s |
|---|---:|---:|---:|
| Acima de 10 s | 41 | 12.019,587903086 | 87,0775% |
| Acima de 30 s | 40 | 12.002,071365189 | 86,9506% |
| Acima de 60 s | 40 | 12.002,071365189 | 86,9506% |

A concentração do tempo acumulado nas chamadas longas explica a média acima do p95. A duração vem de `integration.in.duration`, em segundos. Na referência decimal, `endTime − startTime − duration` variou entre −0,691 e +0,707 µs. O Spark confirmou zero pares acima de 1 µs de diferença absoluta. Foram observadas 4.530 divergências de host entre request e response. O dump permite contar essas divergências. Sua causa permanece indeterminada.

## DAG

```mermaid
flowchart TB
    Source{"validate_source<br/>Landing legível e imutável"} --> Bronze["ingest_bronze<br/>Preservar ocorrências"]
    Bronze --> Request["transform_requests<br/>Silver request"]
    Bronze --> Response["transform_responses<br/>Silver response"]
    Request --> Silver{"validate_silver<br/>Contrato e linhagem"}
    Response --> Silver
    Silver --> Gold["build_gold<br/>Auditoria e métricas diárias"]
    Gold -->|"Recibo das versões Delta"| Quality{"validate_gold<br/>Snapshots e reconciliação"}
    Quality -->|"Sucesso no mesmo run"| Serving["publish_serving<br/>Banco DuckDB"]
    classDef process fill:#EAF2FF,stroke:#24529A,color:#0F2142
    classDef gate fill:#FFF1D6,stroke:#8A5A00,color:#3D2800
    classDef out fill:#E5F6EC,stroke:#24724C,color:#122D20
    class Bronze,Request,Response,Gold process
    class Source,Silver,Quality gate
    class Serving out
```

`api_events_pipeline` usa LocalExecutor, acionamento manual, UTC, `catchup=False`, uma execução ativa e duas tarefas ativas por DAG. Cada tarefa tem dois retries com um minuto de intervalo e timeout de 15 minutos. O timeout da execução completa é de 45 minutos. As tags são `data-engineering`, `medallion`, `pyspark` e `delta-lake`.

O scheduler interpreta a DAG no ambiente do Airflow e executa as tarefas com `PYSPARK_PYTHON`. A Gold usa `pipefail` para propagar falhas da CLI através do filtro de logs.

| Gate | Verificação |
|---|---|
| `validate_source` | Presença das configurações de runtime, arquivo regular, bytes legíveis e não vazios, SHA-256 e capacidade de escrita nos destinos. |
| `validate_silver` | Existência das duas tabelas, chave `transaction` única e preenchida, tipo e ambiente corretos, contagens de candidatos e chaves reconciliadas com a Bronze elegível. |
| `validate_gold` | Existência das saídas, versões esperadas, reconciliação dos pares e órfãos e soma de `total_calls`. |

`build_gold` transmite por XCom as duas versões Silver e as duas versões Gold. O recibo pertence ao run atual, inclusive no replay em que os metadados Delta conservam a última escrita. O filtro separa os retornos de carro do progresso do Spark para recuperar a linha JSON. O gate lê as versões fixadas e confirma os snapshots.

As duas tarefas Silver escrevem em destinos independentes. O paralelismo global do Compose é dois por padrão e cada SparkSession usa `local[2]` e heap de 1 GiB, configuráveis. Os dois processos JVM competem por CPU e memória da mesma VM. A limitação `max_active_runs=1` só coordena execuções desta DAG. CLIs externas podem escrever nas tabelas, por isso a validação Gold compara as versões observadas com as recebidas da CLI.

## Evidências de recuperação

Na versão com sete tarefas, o progresso do Spark ocultou o recibo depois da escrita da Gold. A separação dos retornos de carro permitiu a recuperação na terceira tentativa, seguida pelo gate Gold. A DAG atual conserva esse tratamento.

Em uma cópia isolada, a entrada vazia esgotou as três tentativas de `validate_source`. As seis tarefas dependentes ficaram em `upstream_failed`, sem tentativas ou commits Delta. Após restaurar a entrada e usar `airflow tasks clear`, a origem e a Bronze passaram. O run expirou durante a retomada da Silver.

O novo run `stage6_replay_verified` aprovou as sete tarefas na primeira tentativa e preservou versões e contagens. A recuperação integral no mesmo run ficou sem demonstração. A reprodução do pipeline com oito tarefas está no relatório final. [Validação e replay](final_validation.md)
