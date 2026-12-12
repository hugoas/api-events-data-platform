# Data Quality do pipeline

Os gates da DAG e a CLI usam o mesmo catálogo. A validação emite JSON em `DQ_REPORT_DIR`, cujo padrão é `<DATA_LAKE_ROOT>/quality_reports`. O diretório precisa ficar separado das tabelas de negócio. Cada tentativa usa um `report_id` próprio e mantém o `run_id` do Airflow ou da CLI. A publicação local usa um arquivo temporário e um link com nome exclusivo. Relatórios de execuções anteriores ficam disponíveis.

Cada resultado informa ID da regra, camada, tabela, dimensão, severidade, status, valor observado, expectativa, registros afetados quando quantificáveis, horário UTC, identificação da execução, versões avaliadas e mensagem. `affected_records` pode representar diferenças de multiconjunto, grupos ou ocorrências conforme a regra. Os resultados apresentam agregados e metadados técnicos. A distribuição usa categorias de ambiente e tipo conhecidas.

| Severidade | Efeito |
|---|---|
| `ERROR` | `FAIL` ou `NOT_RUN` bloqueia a execução. |
| `WARNING` | `FAIL` sinaliza uma anomalia e permite que o gate prossiga. |
| `INFO` | Registra indicadores como duplicatas conservadas, concentração de chamadas longas e divergências de host. |

`PASS` e `FAIL` representam uma avaliação executada. `NOT_RUN` indica que um pré-requisito ou uma ação de leitura impediu a avaliação. A CLI retorna código 1 se o gate for bloqueado ou se o relatório não puder ser publicado. A ausência de falhas bloqueantes produz código 0.

## Catálogo e rastreabilidade

Os IDs completos das regras de tabela são `<camada>.<tabela>.<regra>`. As regras comuns de disponibilidade, schema e partição são instanciadas para cinco tabelas. Nas referências abaixo, “CLI” indica a conferência da regra sobre as tabelas do dataset original.

| Regra | Camada | Dimensão | Severidade | Comportamento esperado | Teste ou verificação |
|---|---|---|---|---|---|
| `landing.source` | Landing | Disponibilidade | ERROR | Exige configuração, arquivo legível com conteúdo e destinos acessíveis. | `test_source_cli_exit_and_report`, gate Airflow |
| `availability`, `schema`, `partition` | Bronze, Silver e Gold | Disponibilidade, schema e layout | ERROR | Carrega Delta, compara nomes e tipos e confirma as partições físicas do contrato. | CLI, regressões de persistência |
| `identity` | Bronze | Unicidade | ERROR | Rejeita `record_id` nulo ou repetido. | CLI, `test_bronze_ingestion` |
| `metadata`, `hashes` | Bronze | Completude e integridade | ERROR | Confere linha, lote, fonte, ingestão, validação, formato SHA-256 e hashes derivados. | CLI, `test_physical_lines`, `test_bronze_ingestion` |
| `preservation` | Bronze | Integridade | ERROR | Compara posições e hashes de cada linha do arquivo configurado com seu lote Bronze. | CLI, `test_bronze_ingestion` |
| `invalid` | Bronze | Validade | WARNING | Quantifica inválidos preservados. | CLI, `test_parser_isolates_invalid_payloads` |
| `distribution`, `duplicates` | Bronze | Distribuição | INFO | Publica contagens e duplicatas exatas por conteúdo de arquivo. | CLI, `test_bronze_ingestion` |
| `transaction`, `production` | Silver | Unicidade e validade | ERROR | Exige chave preenchida e única, ambiente `api` e tipo correspondente. | CLI, `test_silver_delta_lifecycle` |
| `lineage`, `reconciliation` | Silver | Integridade e reconciliação | ERROR | Vincula sobreviventes à Bronze elegível e compara contadores e chaves por transação. | CLI, `test_silver_delta_lifecycle` |
| `nullable`, `anonymous` | Silver | Completude e integridade | ERROR | Compara opcionais com o payload original tipado e preserva usuário 0 no request. | CLI, `test_silver_delta_lifecycle` |
| `temporal` | Silver | Validade | ERROR | Exige timestamp, data civil e epoch preenchidos. A linhagem compara data e instante com a Bronze. | CLI, `test_silver_delta_lifecycle` |
| `conflicts`, `rate_limit` | Silver | Consistência e validade | WARNING | Sinaliza payload divergente e períodos inesperados de rate limit. | CLI, `test_semantic_hash`, `test_silver_delta_lifecycle` |
| `transaction`, `reconciliation` | Gold audit | Unicidade e reconciliação | ERROR | Exige unicidade e reconcilia pares e ambos os tipos de órfão com a Silver. | CLI, `test_invalid_silver_keys`, `test_gold_delta_lifecycle` |
| `lineage`, `temporal` | Gold audit | Integridade e consistência | ERROR | Confere vínculo, classe, dimensões, instantes, epochs e duração de cada ocorrência contra a correlação da Silver. | CLI, `test_gold_delta_lifecycle`, `test_gold_metrics_and_duration_quality` |
| `invalid_duration`, `unmapped_status`, `rate_limit` | Gold audit | Validade | WARNING | Sinaliza latência imprópria, HTTP desconhecido e períodos 429 inválidos. | CLI, `test_http_labels`, `test_gold_metrics_and_duration_quality` |
| `hosts`, `long_calls` | Gold audit | Consistência e distribuição | INFO | Quantifica divergências de host e concentração da duração válida acima de 10, 30 e 60 segundos. | CLI, investigação da [Gold](architecture.md#validação-complementar-da-gold) |
| `grain`, `positive_calls`, `reconciliation`, `latency` | Gold metrics | Unicidade, validade e reconciliação | ERROR | Exige grão único com nulos opcionais, contagem positiva e coerente com cada grupo pareado, e métricas de duração válidas. | `test_negative_gold_metrics`, CLI |
| `gold.snapshots` | Gold | Atualidade | ERROR | Compara versões fixadas com o recibo da DAG ou com a proveniência dos commits Gold. | `test_snapshot_compatibility`, CLI, gate Airflow |

| Camada | ERROR | WARNING | INFO | Total |
|---|---:|---:|---:|---:|
| Landing | 1 | 0 | 0 | 1 |
| Bronze | 7 | 1 | 2 | 10 |
| Silver | 19 | 3 | 0 | 22 |
| Gold | 15 | 3 | 2 | 20 |
| **Total** | **42** | **7** | **4** | **53** |

Um grupo com média acima do p95 pode ser válido. O gate verifica que grupos com durações válidas tenham média e p95 finitos e não negativos e que grupos sem amostras válidas tenham ambos os campos nulos. Os outliers permanecem nos dados. O gate de auditoria usa a função de correlação da Gold para comparar o resultado persistido com a Silver. Assim, o contrato da regra de segundos e tolerância fica em um único lugar.

## Execução e limites

A DAG mantém sete tarefas. `validate_source` roda o gate Landing, `validate_silver` roda Bronze e Silver e `validate_gold` roda Gold. A Gold lê a Silver para reconciliar e vincular seus registros. O recibo já transmitido pela DAG contém apenas versões. Histórico, payloads e relatórios ficam fora do XCom.

A CLI `all` avalia as mesmas tabelas e usa os metadados Delta da Gold quando não recebe um recibo de publicação. Uma reexecução sem commits pode manter metadados históricos quando a Silver muda e a Gold permanece equivalente. Nesse caso o relatório standalone aponta a diferença de proveniência, e o gate orquestrado compara o recibo do run atual. Cada leitura usa uma versão fixada por tabela. A verificação da Landing cobre o arquivo configurado, com eventuais lotes Bronze adicionais conferidos pelas regras gerais.

Se uma Gold standalone tiver sido publicada com `--duration-tolerance` customizado, use o mesmo valor em `GOLD_DURATION_TOLERANCE` na validação. Na DAG, a construção e a validação usam a mesma configuração de ambiente.

As verificações completas fazem leituras, agrupamentos e comparações de multiconjunto. São adequadas ao volume deste desafio. Para volumes maiores, as verificações por arquivo podem usar manifestos pré-calculados e os checks de reconciliação podem operar por lote afetado. A consistência por snapshots observados e a comparação de commits dão evidência local. Escritores externos e múltiplas tabelas Delta continuam exigindo coordenação operacional.

## Evidências do dataset original

A execução de referência da CLI `all` aprovou **53 de 53 regras** em **218,608 s**, sem falhas, avisos ou regras puladas. Os fingerprints das cinco tabelas Delta foram preservados. [Reconciliação e reprodução final](final_validation.md)

Trecho do relatório `all-a7fe9780015946328f2f04557bea509c.json`:

```json
{
  "run_id": "stage7-original",
  "gate": "all",
  "source_versions": {
    "bronze.events": 1,
    "silver.api_request": 0,
    "silver.api_response": 0,
    "gold.api_call_audit": 0,
    "gold.api_daily_metrics": 0
  },
  "summary": {
    "executed": 53,
    "passed": 53,
    "blocking_failures": 0,
    "warnings": 0,
    "not_run": 0,
    "blocking_not_run": 0
  }
}
```

As fixtures confirmaram bloqueio para entrada vazia, grão Gold duplicado com dimensões nulas, contagem zero, latência negativa, reconciliação incorreta e recibo defasado. A recuperação da fixture com entrada vazia produziu outro relatório e retornou código 0.

| Fixture Bronze isolada | Código de saída | Evidência |
|---|---:|---|
| Duas ocorrências inválidas preservadas | 0 | 9 de 10 aprovadas e 1 warning. |
| Arquivo da fixture alterado após ingestão | 1 | 1 erro em `preservation` e o warning pelos inválidos conservados. |
| Tabela Delta ausente | 1 | 1 falha em disponibilidade e 9 regras com `NOT_RUN`. |

Trecho do relatório da fixture com tabela ausente:

```json
{
  "run_id": "stage7-delta-unavailable",
  "gate": "bronze",
  "summary": {
    "executed": 1,
    "passed": 0,
    "blocking_failures": 1,
    "warnings": 0,
    "not_run": 9,
    "blocking_not_run": 6
  }
}
```

## Evidências do scheduler

O LocalExecutor completou `stage7_gates_first` e `stage7_gates_replay`, com as sete tarefas em `success` na primeira tentativa de cada run. O intervalo entre a primeira tarefa e a conclusão da última foi **388,402 s** na primeira execução e **349,507 s** no replay. Os dois runs partiram dos snapshots existentes no volume isolado.

| Gate | Regras aprovadas por run | Primeira execução | Replay |
|---|---:|---:|---:|
| `validate_source` | 1 | 0,066 s | 0,064 s |
| `validate_silver` | 32 | 96,620 s | 71,356 s |
| `validate_gold` | 20 | 55,012 s | 71,535 s |

As Silver se sobrepuseram por 113,713 s e 91,028 s. Os relatórios de ambos os runs tiveram zero falhas, avisos ou regras puladas. Os runs preservaram a Bronze em v1 e as Silver e Gold em v0. [Evidência do pipeline completo](final_validation.md)
