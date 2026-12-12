# Arquitetura futura de produção

O desenho abaixo responde às três perguntas do desafio. Dimensionamento, latência, retenção e políticas de correção são hipóteses propostas para validar com distribuição real de tráfego e acordos de produto.

```mermaid
flowchart TB
    subgraph Ingestion["Ingestão contínua"]
        Producers["API pública"] --> Kafka["Kafka<br/>chave de transação e offsets"]
        Kafka --> Bronze["Spark Structured Streaming<br/>Bronze Delta em S3"]
        IngestCheckpoint[("Checkpoint durável")] <--> Bronze
    end

    subgraph Processing["Processamento incremental"]
        Bronze --> Silver["Silver Delta<br/>contrato canônico por tipo"]
        Silver --> Changed["Chaves alteradas por versão"]
        Changed --> Corr["Correlator distribuído<br/>estado limitado por transação"]
        Corr <--> State[("Estado e índice persistidos")]
        Silver --> Late["Reconciliação de atrasos<br/>e backfill por chave"]
        Late --> Corr
        Corr --> Audit["Gold Delta<br/>auditoria por transação"]
        Audit --> Daily["Agregação de grupos impactados"]
    end

    subgraph Publication["Publicação e consumo"]
        Audit --> Gate{"Qualidade e reconciliação"}
        Daily --> Gate
        Gate --> Manifest[("Manifesto de versões aprovadas")]
        Manifest --> Serving["Serving analítico<br/>consumo concorrente"]
    end

    classDef stream fill:#EAF2FF,stroke:#24529A,color:#0F2142
    classDef storage fill:#F0EAFF,stroke:#6245A1,color:#241443
    classDef checks fill:#FFF1D6,stroke:#8A5A00,color:#3D2800
    classDef out fill:#E5F6EC,stroke:#24724C,color:#122D20
    class Producers,Kafka,Bronze,Silver,Changed,Corr,Late,Audit,Daily stream
    class IngestCheckpoint,State,Manifest storage
    class Gate checks
    class Serving out
```

## 1. Bilhões de eventos por dia com latência de minutos

### Ingestão, capacidade e recuperação

- A API produz os dois tipos de evento no Kafka com a mesma chave de correlação e um identificador da ocorrência de negócio, quando disponível. Fixaria a identidade no contrato com o backend. `transaction` tem escopo global no desafio. Se a população real tiver colisões entre ambientes ou locatários, usaria uma chave composta formalizada no produtor e nos dois transformadores.
- O Spark Structured Streaming lê em microbatches curtos e persiste o envelope inteiro na Bronze em object storage. Guarda tópico, partição, offset, versão de schema, horários de produção e ingestão e bytes originais. A tupla de origem identifica a mensagem dentro da geração do tópico. Um retry do produtor em dois offsets ainda pode gerar duas ocorrências de negócio e exige deduplicação na Silver. Checkpoints guardam offsets e estado. Escritas personalizadas em `foreachBatch` precisam ser idempotentes pela identidade da origem e pelo progresso durável. [Integração Spark e Kafka](https://spark.apache.org/docs/3.5.3/structured-streaming-kafka-integration.html) · [Checkpoints no Structured Streaming](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html)
- Com 3 bilhões de eventos por dia, a média seria de cerca de 34,7 mil/s. Um cenário de pico de 5 vezes a média exigiria aproximadamente 174 mil/s, e um payload médio de 0,5 a 1 kB produziria 1,5 a 3 TB/dia antes de compressão, retenção e replicação. Esses números são hipóteses de planejamento. Mediria distribuição por partição e por chave, bytes comprimidos, taxa de chegada, p99 de duração de batch e replay da pior janela. Usaria a capacidade efetiva medida por partição e a margem de recuperação para estimar o paralelismo de Kafka e Spark.
- Particionaria o lake por data de evento ou ingestão, conforme a camada e o padrão de leitura. Hora na Bronze só entraria se os volumes e a poda justificassem. Usaria limite de entrada por trigger, compactação e tamanho-alvo de arquivos medidos para controlar arquivos pequenos. A chave de transação serviria para distribuição e busca, com análise de skew antes de escolher qualquer layout físico.

### Correlação, latência e Serving

Separaria o fluxo quente de correlação do caminho de recuperação. O fluxo quente consulta ou mantém por chave o último request elegível, a última response elegível, o estado do par e a versão do vencedor. As duas direções podem chegar primeiro. A seleção de variantes usa uma ordem total estável. A janela de evento e watermarks limitam o estado em memória, com atraso tolerado calibrado pelo histórico de chegada. Origem de eventos, atraso no Kafka e idade de estado medem fenômenos diferentes. Uma janela ampla aumenta custo e atrasa a classificação final de órfãos.

Para definir um SLO inicial, separaria frescor do dado provisório após a chegada da response e prazo de acerto para eventos tardios. Um objetivo candidato seria publicar 99% dos pares elegíveis em até cinco minutos após a ingestão do segundo lado. Orçaria esse prazo entre lag do Kafka, processamento, gate e carga no Serving. Mediria percentis de frescor, taxa além da janela, tamanho do estado, idade do registro pendente mais antigo, backlog, commits e divergência dos agregados. Backfills teriam prioridade e capacidade próprias para proteger o fluxo quente.

A publicação fixa as versões das duas Gold e promove um manifesto após as verificações. Consumidores leem as versões referenciadas pelo manifesto aprovado. Isso permite recuperar um write parcial por reexecução e promoção idempotente. Para consultas concorrentes, escolheria um engine analítico dimensionado pelo perfil observado. Uma opção é publicar agregados e dimensões por atualização idempotente em um warehouse, além de manter o detalhe em Delta para auditoria. O Airflow coordena compactação, backfills e reconciliações periódicas. O fluxo contínuo mantém seus checkpoints próprios.

## 2. Incrementalidade e eventos atrasados

1. **Registrar o progresso.** Consuma o Change Data Feed da Silver por intervalos de versão inclusivos, a partir da última versão confirmada de cada tabela, ou persista uma fila de chaves alteradas acoplada à origem. Em atualizações e deletes, capture a chave do estado anterior e do novo. Registre o par de versões consultado no lote. Ajuste retenção dos feeds, logs e arquivos para cobrir a interrupção máxima prevista e os backfills em curso. Monitore lacunas. [Delta Lake Change Data Feed](https://docs.delta.io/delta-change-data-feed/)
2. **Resolver somente as chaves impactadas.** Para cada transação alterada, busque os vencedores das duas Silver em versões fixadas, usando estado ou índice por chave. O calendário serve à competência e à leitura otimizada. A chave identifica a correlação. Um response recebido horas depois pode fechar um request do dia anterior. Um request tardio pode corrigir um estado que só tinha response.
3. **Atualizar o detalhe e rever os grupos.** Use uma versão de entrada ou identidade de lote para aplicar alterações idempotentes à auditoria. Compare o estado anterior e o novo. Enfileire a união dos grupos afetados, incluindo datas e dimensões antigas quando o vencedor muda. Contagem e soma permitem correções aditivas sob controle de versões. Para publicar a média, leve também a contagem de durações válidas. Para o p95, recompute a partir do detalhe dos grupos afetados ou reconstrua os sketches correspondentes. Percentis agregados não permitem subtrair uma chamada nem recuperar o percentil da união.
4. **Corrigir a rota fria.** Quando o watermark expira, o estado quente pode ser evicto. Preserve ocorrências e identificadores no lake. Direcione chaves fora da janela a uma rotina de reconciliação indexada e registre idade, prioridade e resultado. Se o feed já estiver fora da retenção, reconstrua as chaves e partições impactadas a partir da Bronze retida e das métricas de lacuna. Valide o efeito no detalhe, nos grupos e nos consumidores antes de marcar o lote como concluído.
5. **Promover resultado coerente.** Os commits do detalhe e dos agregados são independentes. Publique o manifesto com uma única atualização condicional e registre o intervalo de entrada, as versões de destino e a aprovação. Se ocorrer falha depois do primeiro commit, a retomada aplica os mesmos deltas e só avança o progresso do consumidor após a promoção válida.

Exemplo. Um request de 26/07 às 23h59 pode ter uma response ingerida na madrugada de 27/07. Quando a response chega, a auditoria muda de órfão para par e o grupo de 26/07 ganha a chamada. Se uma correção posterior muda a competência para 27/07, ambos os grupos participam da recomputação. O horário original do request define o dia de negócio, mesmo com instantes armazenados em UTC.

O watermark limita o estado de operação. A garantia de correção para atrasos além dele depende da retenção e da reconciliação de chaves. A política com múltiplos watermarks deve ser testada com atrasos assimétricos e períodos sem tráfego de uma direção. [Semântica de joins e watermarks do Spark](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html)

## 3. Evolução de schemas

| Mudança | Tratamento proposto |
|---|---|
| Coluna opcional nova | Permitir na Bronze bruta. Aceitar no contrato canônico da Silver como campo anulável após teste de compatibilidade. Usar backfill quando a semântica exigir histórico. |
| Renomeação de campo no produtor | Suportar as duas versões por um período. Normalizar os aliases para o campo canônico. Se ambos vierem preenchidos e divergirem, sinalizar conflito. Medir adoção antes de encerrar a leitura antiga. |
| Mudança de tipo, escala, unidade ou obrigatoriedade | Criar versão de contrato. Validar a conversão de forma explícita, separar ocorrências incompatíveis para investigação e manter a Bronze reprocessável. Comparar saída antiga e nova em paralelo. |
| Remoção ou alteração de semântica consumida | Publicar a versão nova da Gold e do Serving, com janela de migração, rollback por manifesto e comunicação aos consumidores. Verificar tabelas, agregações e views contratadas. |

Exigiria identidade do produtor, versão de schema e compatibilidade automática antes do deploy. A Bronze guarda bytes e a versão declarada, permitindo interpretação posterior. A Silver expõe um schema canônico por versão e erros com códigos de regra e contagens, com acesso restrito ao detalhe. A Gold e o Serving evoluem por contratos explícitos, com testes de nulabilidade, conversão, chaves, dimensões e consultas. As métricas de rollout incluem volume por versão, rejeições, conflitos entre aliases e regressões de cardinalidade.

A evolução de schema Delta seria habilitada só para a alteração aprovada. Antes de renomear ou excluir uma coluna física, validaria o protocolo, os leitores, os checkpoints, o Change Data Feed e o intervalo de versões do backfill. A convivência por projeções versionadas mantém o contrato dos consumidores durante a transição. [Evolução em tabelas Delta](https://docs.delta.io/delta-batch/) · [Delta column mapping](https://docs.delta.io/delta-column-mapping/)
