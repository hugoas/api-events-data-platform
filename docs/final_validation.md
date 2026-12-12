# Reprodução e revisão final

## Ambiente isolado

A reprodução usa Docker Desktop em Windows, backend Linux, Docker Engine 29.1.3 e Compose 5.0.1. O projeto `api-events-final-check` começou sem volumes. A imagem foi reconstruída com `--no-cache`, em tag isolada. O Compose criou volumes novos para lake, metadados e logs. A Landing original foi montada somente para leitura. O lake do projeto original foi inspecionado em montagem somente leitura.

| Verificação | Resultado observado |
|---|---|
| Inicialização | `airflow-init` encerrou com código 0. PostgreSQL, scheduler e webserver ficaram saudáveis. |
| Interface | Login local autenticado retornou HTTP 200 em `/home`. |
| Ambiente | Python 3.11.11, Java Temurin 17.0.21.1, Airflow 2.10.5 e PostgreSQL 16.11. |
| Pipeline | PySpark 3.5.3, Delta Lake 3.2.1, DuckDB 1.4.4, Pytest 8.3.5 e Py4J 0.10.9.7. |
| Dependências | Resolução em modo de simulação passou no build. Os dois `pip check` do ambiente isolado passaram. |
| DAG | Zero erros de importação. Os três testes DagBag foram aprovados no interpretador do Airflow em 0,965 s. |
| Regressão | 26 testes aprovados em 539,32 s no ambiente do pipeline. Os três casos específicos do Airflow foram pulados nessa suíte e passaram na execução DagBag. |
| Diagramas | Os três blocos Mermaid renderizaram localmente no navegador. O roteiro de publicação contém 8 tarefas e 8 dependências. |
| Entrada | O SHA-256 do dump no host e na montagem somente leitura coincidiu com `1a6ea0a3f52400b55cb75075e5db5667ec2a591c21cf348b203ac533a6caa0bf`. |

## Primeira execução e resultados SQL

O run `stage9_clean_first` executou as oito tarefas na primeira tentativa em 767,489 s. A regressão rodou no mesmo ambiente durante parte desse intervalo. As Silver se sobrepuseram por 105,776 s. A tarefa `publish_serving` durou 35,177 s, dos quais 27,440 s medidos pelo publicador após a SparkSession.

O DuckDB recém-criado tinha 1.323.008 bytes e o ID de publicação `ff4a163ce1b34c0ebe9b92f3e16f3fce`. Os fingerprints de conteúdo das duas tabelas e das views coincidiram com os do banco da Etapa 8. O gate aprovou as fontes Gold em versão 0.

| Consulta | Resultado na reprodução limpa |
|---|---|
| Volume por dia | 2.251 em 26/07/2026 e 2.398 em 27/07. Não houve chamadas com competência em 28/07. |
| Status HTTP | 200 com 3.571, 201 com 239, 204 com 100, 400 com 216, 401 com 121, 404 com 202, 429 com 125, 500 com 55 e 503 com 20. |
| Sucesso | 3.910 de 4.649 (84,1041%). |
| Erros | 664 chamadas 4xx e 75 chamadas 5xx. |
| HTTP 429 | 40 `segundo`, 40 `minuto` e 45 `hora`. |
| Latência | 4.649 durações válidas, média de 2,969096579 s. P95 discreto de 1,373411364 s, contínuo de 1,373248370 s e aproximado DuckDB de 1,384382739 s. |
| Empresas | Os três maiores volumes foram 32, 31 e 30 chamadas. |
| Recurso, método e versão | 15 combinações. `Pedidos`, `GET`, `v3` liderou com 593 chamadas. |
| Órfãos | 114 de 4.763 requests e 49 de 4.698 responses. |
| Passagem de meia-noite | 19 pares de 26 para 27/07 e 11 de 27 para 28/07. |
| Cauda acima de 60 s | 40 chamadas, com 86,9506% da duração válida acumulada. |

## Replay e preservação

O run `stage9_clean_replay` executou as oito tarefas na primeira tentativa em 492,880 s. As Silver se sobrepuseram por 89,391 s. O Airflow executou `publish_serving` após o gate Gold em 29,799 s. O publicador mediu 22,000 s após a SparkSession e retornou `unchanged`. As 11 consultas do replay produziram os mesmos resultados, com tolerância de `1e-9` nas colunas de ponto flutuante.

| Tabela | Linhas | Histórico após primeira execução e replay |
|---|---:|---|
| `bronze/events` | 10.000 | `WRITE` v0 e `MERGE` v1 |
| `silver/api_request` | 4.763 | `WRITE` v0 |
| `silver/api_response` | 4.698 | `WRITE` v0 |
| `gold/api_call_audit` | 4.812 | `WRITE` v0 |
| `gold/api_daily_metrics` | 4.244 | `WRITE` v0 |

Cada fingerprint Delta incorpora os caminhos relativos e hashes dos arquivos físicos da tabela, incluindo `_delta_log`. Os cinco permaneceram idênticos. O DuckDB manteve o ID de publicação, a proveniência, as cardinalidades e o SHA-256 `002857033a2b3bd8da8fa48c45edfd8c5f0b40766b6107ee519cabc697b948c6`. O dump, o enunciado, o AGENTS.md e os fingerprints do lake e DuckDB do projeto original conservaram os hashes iniciais.

## Qualidade após o replay

O gate `all` executou **53 regras e aprovou 53** em **88,179 s**, com zero falhas bloqueantes, zero warnings e zero regras puladas. O ID do relatório é `ecfe7e1b7af445438031219d62cceea5`. Depois do gate, os fingerprints de origem e da reprodução continuaram idênticos aos respectivos valores anteriores à validação. As mensagens do runtime sobre ausência de `ps`, fallback Hadoop e tamanho de tarefas Spark apareceram na execução concluída. As contagens do relatório são das regras do catálogo.

## Validação do perfilador

Uma fixture confirmou a seleção do evento mais recente e o desempate pela posição no arquivo, em acordo com a Silver. O relatório das 10.000 linhas permaneceu igual ao da política anterior, pois o dump não tem grupos divergentes. [Profiling](data_profiling.md)

## Regressão da revisão de publicação

A imagem revisada foi executada em um projeto Compose com volumes novos. Os 26 testes do pipeline passaram em 549,43 s. Os três testes específicos de Airflow passaram no interpretador do scheduler em 0,903 s. O login local, a importação da DAG e os dois `pip check` passaram.

A comparação das árvores sintáticas dos 23 arquivos Python com a Etapa 9 identificou somente a remoção dos dois imports sem uso. SQL, Dockerfile, Compose e dependências têm o mesmo conteúdo, comparado após a normalização de quebras de linha.

O run `stage10_clean_first` aprovou as oito tarefas na primeira tentativa em 734,542 s. Os ramos Silver se sobrepuseram por 201,403 s. A publicação levou 43,888 s na tarefa Airflow e 33,342 s após a SparkSession.

As cinco tabelas Delta reproduziram as contagens e versões da Etapa 9. Os fingerprints lógicos do DuckDB e os resultados das 11 consultas coincidiram com a referência. O banco recém-publicado ocupou 1.060.864 bytes, ante 1.323.008 bytes na Etapa 9.

O `PRAGMA database_size` mostrou quatro blocos usados de 262.144 bytes na nova publicação e cinco na referência. A tabela `api_call_audit` passou de dois blocos persistidos para um, com mais um segmento FSST e um segmento não comprimido a menos. Essa diferença é do armazenamento físico da nova publicação.

O replay `stage10_clean_replay` aprovou as oito tarefas na primeira tentativa em 455,587 s. O Serving retornou `unchanged` em 29,356 s na tarefa Airflow. Os cinco fingerprints Delta, as versões, as 11 consultas e o SHA-256 `1d14f1704f322904679b2c26133a8a265ccdb664279568cfba2c20a0232944af` do DuckDB permaneceram iguais entre os dois runs. Os arquivos de entrada e o lake original conservaram seus hashes.

Após o replay, `stage10_final_dq` aprovou as 53 regras em 130,569 s, com zero falhas bloqueantes, avisos ou regras puladas. O relatório é `all-11b30a3108864cb7a03f8fdcc0316d03.json`. A conferência posterior encontrou o mesmo estado para as tabelas Delta e o DuckDB.

## Git, pacote e segurança

O conjunto versionado contém código, configuração de exemplo, testes, SQL e documentação. O dump, o enunciado fornecido, credenciais e dados de execução ficam na cópia local. Para reproduzir, use o dataset autorizado e o Quick Start. [Instruções de reprodução](../README.md#1-gerar-o-pipeline-obrigatório)

As credenciais locais vêm do gerador e das variáveis do ambiente. O webserver fica em loopback. O serviço PostgreSQL usa a rede interna do Compose, e o Serving consome um banco somente leitura para a CLI de consultas. O build usa checksums para os artefatos JVM. O `pip check` valida compatibilidade instalada. A imagem mantém o Airflow 2.10.5 requerido no desafio, dentro da série cujo suporte oficial encerrou em 22/04/2026. [Ciclo de suporte do Airflow](https://airflow.apache.org/docs/apache-airflow/stable/installation/supported-versions.html)

A conferência examinou 111.768 bytes de logs das tarefas e 163.078 bytes de logs dos serviços. Foram encontradas zero correspondências com as credenciais geradas, as transações e os IPs do dump. A verificação está limitada aos logs das execuções isoladas e aos padrões examinados.

A revisão de publicação repetiu a conferência sobre 113.092 bytes de logs das tarefas e 160.127 bytes de logs dos serviços, também com zero correspondências. A auditoria dos arquivos elegíveis ao Git verificou credenciais locais, formatos de tokens, transações, IPs, identificadores de empresa e hosts do dump, além de caminhos absolutos da máquina.

## Reproduzir com volumes novos

Em uma sessão PowerShell dedicada, gere o `.env` conforme o README e selecione uma porta local livre. Um novo nome de projeto Compose cria volumes próprios. Aguarde o primeiro run concluir antes de disparar o segundo.

```powershell
$env:AIRFLOW_PORT = '18089'
$reviewArgs = @('compose', '-p', 'api-events-review')
docker @reviewArgs build --no-cache
docker @reviewArgs up -d --wait --wait-timeout 360
docker @reviewArgs exec -T airflow-scheduler airflow dags unpause api_events_pipeline
docker @reviewArgs exec -T airflow-scheduler airflow dags trigger -r review_first api_events_pipeline
docker @reviewArgs exec -T airflow-scheduler airflow dags list-runs -d api_events_pipeline -o table
```

Depois de cada run concluído, compare o SHA-256 da publicação e as versões nos logs estruturados de Bronze, Silver e Gold. Os relatórios DQ e o banco ficam no volume `lake`.

```powershell
docker @reviewArgs exec -T airflow-scheduler sha256sum /opt/airflow/lake/serving/api_analytics.duckdb
```

```powershell
docker @reviewArgs exec -T airflow-scheduler airflow dags trigger -r review_replay api_events_pipeline
docker @reviewArgs exec -T airflow-scheduler airflow dags list-runs -d api_events_pipeline -o table
```

Depois que o replay terminar em `success`, verifique qualidade e consultas. O teste da DAG usa o Python do Airflow e a regressão usa o ambiente virtual do pipeline.

```powershell
docker @reviewArgs exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m src.data_quality all --run-id review_quality
docker @reviewArgs exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m src.serving query
docker @reviewArgs exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m pytest -q -p no:cacheprovider
docker @reviewArgs exec -T airflow-scheduler python -m unittest discover -s tests -p test_dag.py -v
```

`docker @reviewArgs down` encerra os serviços e mantém as evidências nos volumes da reprodução. Use a [interface do Airflow](http://127.0.0.1:18089) para examinar os dois runs.
