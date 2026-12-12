# API Events Data Platform

Pipeline batch que transforma eventos JSON Lines da API em métricas diárias. A Bronze preserva as ocorrências, a Silver tipa requests e responses e a Gold correlaciona a chamada. O Airflow executa o pipeline e o replay. [Requisitos do desafio e evidências](docs/requirements_traceability.md)

## 1. Gerar o pipeline obrigatório

### Quick Start no Windows

Use Docker Desktop em modo Linux, Docker Compose e Python 3.11 no PowerShell. Obtenha o dump autorizado separadamente e coloque-o na raiz como `eventos_api_10k (1).json`. Para outro nome, ajuste `DATASET_PATH` no `.env` com caminho relativo à raiz.

Execute na raiz do projeto. O gerador cria credenciais locais aleatórias uma única vez. Preserve o `.env` entre reinicializações para manter as credenciais dos volumes existentes. Se a porta 8080 estiver em uso, altere `AIRFLOW_PORT` no `.env` antes de subir os serviços.

```powershell
python scripts/create_local_env.py
docker compose config --quiet
docker compose build
docker compose up -d --wait --wait-timeout 360
docker compose ps -a
docker compose exec -T airflow-scheduler airflow dags unpause api_events_pipeline
docker compose exec -T airflow-scheduler airflow dags trigger -r local_first api_events_pipeline
docker compose exec -T airflow-scheduler airflow dags list-runs -d api_events_pipeline -o table
```

Use `py -3.11` se `python` resolver para o alias da Microsoft Store. O `airflow-init` deve terminar em `Exited (0)`, com PostgreSQL, scheduler e webserver saudáveis. Entre com as credenciais do `.env` e aguarde o run ficar em `success` no **Grid**. [Interface do Airflow](http://127.0.0.1:8080)

Para testar o replay, dispare a mesma DAG com outro identificador depois de concluir o primeiro run. `docker compose down` para os serviços e preserva os volumes.

```powershell
docker compose exec -T airflow-scheduler airflow dags trigger -r local_replay api_events_pipeline
docker compose exec -T airflow-scheduler airflow dags list-runs -d api_events_pipeline -o table
```

As saídas das camadas usam o volume `lake`, montado em `/opt/airflow/lake`. A Landing e o diretório de DAGs são montados para leitura. Para inspecionar os dados, use Spark com o caminho Delta ou as consultas DuckDB da seção de bônus.

| Camada | Caminho no volume | Grão e partição |
|---|---|---|
| Bronze | `bronze/events` | Uma ocorrência física por linha. Partição por `event_date`. |
| Silver | `silver/api_request`, `silver/api_response` | Uma transação de produção por tipo. Partição por `event_date`. |
| Gold | `gold/api_call_audit` | Uma transação, com situação da correlação. |
| Gold | `gold/api_daily_metrics` | Nove dimensões, incluindo a competência do request. Partição por `data`. |

### Execução das camadas sem Airflow

Com a imagem construída e o `.env` preparado, execute as quatro CLIs na ordem abaixo. Elas usam os mesmos caminhos persistidos da DAG.

```powershell
$pipelineArgs = @('compose', 'run', '--rm', '--no-deps', '--entrypoint', '/opt/pipeline-venv/bin/python', 'airflow-scheduler')
docker @pipelineArgs -m src.bronze
docker @pipelineArgs -m src.silver api_request
docker @pipelineArgs -m src.silver api_response
docker @pipelineArgs -m src.gold
```

### Arquitetura, contratos e reprocessamento

```mermaid
flowchart LR
    Landing["Landing<br/>Arquivo JSON Lines"] --> Bronze["Bronze Delta<br/>Ocorrências e linhagem"]
    Bronze --> Requests["Silver Delta<br/>api_request"]
    Bronze --> Responses["Silver Delta<br/>api_response"]
    Requests --> Audit["Gold Delta<br/>api_call_audit"]
    Responses --> Audit
    Audit --> Metrics["Gold Delta<br/>api_daily_metrics"]
    Audit --> Gate{"Gate Gold"}
    Metrics --> Gate
    Gate --> Serving["Serving opcional<br/>DuckDB"]
    classDef lake fill:#EAF2FF,stroke:#24529A,color:#0F2142
    classDef validation fill:#FFF1D6,stroke:#8A5A00,color:#3D2800
    classDef consumer fill:#E5F6EC,stroke:#24724C,color:#122D20
    class Bronze,Requests,Responses,Audit,Metrics lake
    class Gate validation
    class Serving consumer
```

- **Bronze.** Preserva os bytes de cada linha, inclusive inválidas e duplicadas, e registra a validação. A identidade combina o SHA-256 do arquivo com o número da linha. Reexecutar o mesmo arquivo conserva as ocorrências existentes. O hash do evento permite medir duplicatas sem colapsá-las.
- **Silver.** Usa schemas explícitos para request e response, filtra `environment = 'api'` e mantém dimensões opcionais nulas. A deduplicação ordena cada `transaction` dentro de cada tipo por timestamp do evento decrescente e por hash do arquivo, número da linha e ID estável crescentes. Contabiliza duplicatas exatas, equivalentes e variantes divergentes. O `MERGE` grava transações com mudanças.
- **Gold.** O `FULL OUTER JOIN` por `transaction` identifica pares e os dois tipos de órfãos. Só os pares compõem as métricas. A data local do request define a competência, inclusive quando a response cai em outro dia. Dimensões de negócio vêm do request. O status amigável inclui a janela do 429, quando válida, e usa `Não mapeado` para códigos fora do catálogo. A latência vem de `integration.in.duration` e é confrontada com os epochs. A média e o p95 usam somente durações válidas. A Gold compara o resultado com a versão publicada antes de gravar.

O dicionário detalha os campos, tipos, nulabilidade, métricas, identidades e condições de reprocessamento. [Contratos das camadas](docs/data_dictionary.md)

### Stack e orquestração

| Elemento | Versão e papel |
|---|---|
| Python e Java | Python 3.11 e Java 17 no contêiner |
| Transformação e armazenamento | PySpark 3.5.3, Delta Lake 3.2.1 e volume Docker como abstração local do S3 |
| Orquestração | Airflow 2.10.5 com LocalExecutor e PostgreSQL 16.11 para metadados |
| Ambiente e testes | Docker Compose, Pytest 8.3.5 e distribuição via Git ou ZIP |
| Serving | DuckDB 1.4.4 no ambiente do pipeline |

O Airflow usa as constraints da imagem oficial para Python 3.11. O pipeline usa outro ambiente Python para manter PySpark 3.5.3 com dependências fixadas em `requirements.txt`. O build simula a resolução antes da instalação, executa `pip check` e verifica os SHA-256 dos JARs Delta. O Spark roda em UTC, com padrão `local[2]`, heap de 1 GiB e quatro partições de shuffle, configuráveis no `.env`. [Constraints do Airflow](https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt) · [Compatibilidade Delta e Spark](https://docs.delta.io/releases/)

A DAG é manual, com um run ativo, dois ramos Silver em paralelo, retries, timeouts e logs estruturados. Os gates validam a origem, a Silver e a Gold. O recibo XCom leva apenas as quatro versões Delta das tabelas Silver e Gold. A publicação DuckDB depende da validação Gold do mesmo run. [Diagrama das oito tarefas e operação](docs/architecture.md)

## 2. Resultados e anomalias observadas

| Camada ou indicador | Resultado |
|---|---|
| Entrada e Bronze | 10.000 ocorrências, zero inválidas, 50 duplicatas exatas excedentes preservadas |
| Candidatos Silver | 9.508 linhas de produção, 492 de homologação filtradas |
| Silver final | 4.763 requests e 4.698 responses, com 47 ocorrências excedentes em produção |
| Gold de auditoria | 4.812 transações, 4.649 pares, 114 requests órfãos e 49 responses órfãs |
| Gold de métricas | 4.244 grupos, com 2.251 chamadas em 26/07/2026, 2.398 em 27/07 e zero em 28/07 |
| Distribuição HTTP dos pares | 3.910 chamadas 2xx, 664 chamadas 4xx e 75 chamadas 5xx |
| Rate limit | 125 chamadas HTTP 429, com 40 `segundo`, 40 `minuto` e 45 `hora` |
| Latência global | Média de 2,969096579 s, p95 discreto de 1,373411364 s com a referência independente |
| Anomalias e exceções | 30 pares entre datas distintas, 4.530 pares com host diferente e 40 chamadas acima de 60 s |

Os 40 pares acima de 60 s concentraram 86,95% da duração válida acumulada. Duplicatas, nulos opcionais e diferenças de host têm tratamento explícito. Os órfãos conservam a direção na auditoria. A divergência de host é observável no dump e sua causa permanece indeterminada. [Profiling independente](docs/data_profiling.md) · [Evidências da reprodução final](docs/final_validation.md)

## 3. Bônus e verificações

### Data Quality

O catálogo tem 53 regras que cobrem origem, preservação de bytes, schema, chaves, nulabilidade, reconciliação, versões e validade temporal. Uma falha em regra `ERROR` bloqueia o gate. Os relatórios JSON persistem em `quality_reports`. Os 163 órfãos aparecem na reconciliação aprovada. Os avisos dependem das condições do catálogo. [Catálogo e interpretação dos resultados](docs/data_quality.md)

```powershell
docker compose exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m src.data_quality all --run-id local_quality
docker compose exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m pytest -q -p no:cacheprovider
docker compose exec -T airflow-scheduler python -m unittest discover -s tests -p test_dag.py -v
docker compose exec -T airflow-scheduler python -m pip check
docker compose exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m pip check
```

### Serving DuckDB

A tarefa `publish_serving` lê as versões Gold aprovadas. As tabelas e os metadados ficam em `serving/api_analytics.duckdb` no volume. O consumidor roda as 11 consultas em modo somente leitura sem iniciar o Spark. A configuração `SERVING_DB_PATH` permite trocar o destino. [Consultas](sql/queries.sql) · [Schema e publicação](docs/serving.md)

```powershell
docker compose exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m src.serving query
```

Para publicar fora da DAG, execute `-m src.data_quality gold --run-id local_serving` e depois `-m src.serving publish`, usando o mesmo interpretador e o mesmo volume. A CLI exige um relatório compatível com as identidades e versões atuais. O arquivo é reutilizado se já contém o mesmo snapshot, contrato e conteúdo verificado.

## 4. Estrutura e rastreabilidade

| Caminho | Conteúdo |
|---|---|
| `src/` | Contratos, regras de negócio, validações e CLIs |
| `dags/` | DAG e dependências entre tarefas |
| `tests/` | Testes unitários, de integração, infraestrutura e DagBag |
| `scripts/` | Profiling com biblioteca padrão, configuração e inicialização local |
| `sql/` | Views e consultas reproduzíveis |
| `data/` | Diretórios de referência. Os artefatos do pipeline são gerados no volume. |
| `docs/` | Modelagem, evidências, rastreabilidade, desenho de produção e defesa técnica |

A matriz relaciona os requisitos do enunciado a código, testes e evidências. [Matriz de rastreabilidade](docs/requirements_traceability.md) · [Defesa técnica](docs/technical_defense.md)

## 5. Limitações e trade-offs

- O pipeline é batch local. Cada Silver lê integralmente o snapshot Bronze elegível, e a Gold recompõe a auditoria e os agregados. Um replay sem commits ainda faz trabalho de leitura e comparação.
- A auditoria e as métricas Gold têm commits Delta independentes. A validação e o recibo coordenam a leitura do par no Serving. Uma falha entre writes pode exigir reexecução.
- Validações completas custam leituras e recomputações. O Docker compartilha CPU e memória entre os jobs Spark. O build usa tags das imagens base, portanto a reprodutibilidade do resultado é distinta da identidade binária da imagem.
- Kafka real e benchmark distribuído estão fora da implementação local. A recuperação completa no mesmo run do Airflow ficou parcialmente demonstrada. O replay bem-sucedido usa um novo run.
- A publicação DuckDB requer espaço temporário para o Parquet e o banco candidato. A troca com leitor ativo foi demonstrada no volume Linux do Docker. A montagem em filesystem Windows com leitor ativo ficou sem validação.
- O p95 Spark é aproximado. A coincidência com o percentil discreto neste dump é uma observação empírica.
- O Airflow 2.10.5 é a versão fixada para o desafio. A série 2 encerrou o suporte oficial em abril de 2026. A interface do ambiente de avaliação está restrita ao loopback. [Ciclo de suporte do Airflow](https://airflow.apache.org/docs/apache-airflow/stable/installation/supported-versions.html)

## 6. Respostas arquiteturais

1. **Bilhões de eventos por dia.** Ingeriria Kafka com Spark Structured Streaming em batches curtos, checkpoints duráveis e identidade por offset na Bronze. O correlator manteria estado limitado por transação, com uma rota persistida para atrasos. A Gold publicaria mudanças validadas para um Serving dimensionado por volume, latência e concorrência.
2. **Incremental e dados atrasados.** Usaria deltas por versão para obter as chaves alteradas, buscaria os dois lados por transação e atualizaria a auditoria. Recalcularia os grupos antigo e novo pela competência do request, incluindo latência e p95 a partir do detalhe. Eventos além da janela entrariam em reconciliação direcionada.
3. **Evolução de schemas.** A Bronze guardaria o payload original e a versão do contrato. A Silver normalizaria versões compatíveis para um schema canônico e observaria conflitos de nomes e tipos. Mudanças incompatíveis teriam migração e publicação versionada, com período de convivência para consumidores Gold e Serving.

As três propostas e seus critérios de operação estão detalhados no desenho futuro. [Arquitetura de produção](docs/production_architecture.md)
