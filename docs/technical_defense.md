# Defesa técnica

## Abertura de dois minutos

**0:00–0:30.** O desafio pede transformar eventos de request e response da API em métricas diárias. Comecei pela rastreabilidade. Na Bronze, guardo os bytes de cada ocorrência e a identidade do arquivo e da linha. Repetir um arquivo conserva a tabela e mantém duplicatas físicas para auditoria. As dez mil linhas originais ficam disponíveis para reconciliar o restante do pipeline.

**0:30–1:00.** A Silver normaliza o contrato por tipo, aceita só produção e preserva nulos opcionais. Cada transação tem um vencedor escolhido por uma ordenação estável. Na Gold, o `FULL OUTER JOIN` por transação materializa pares e órfãos. A competência vem da data local do request. Encontrei 4.649 pares, 114 requests órfãos, 49 responses órfãs e 30 pares que cruzaram a meia-noite.

**1:00–1:30.** A auditoria explica o que chegou e a métrica diária resume as chamadas concluídas. Para a latência, valido a duração reportada contra os epochs. O p95 Spark é aproximado. Para o global no DuckDB, aplico o percentil discreto aos pares válidos e comparo com a referência independente. O gate aprovou 53 regras na reprodução completa.

**1:30–2:00.** O Airflow roda as duas Silver em paralelo e passa as versões Gold pelo XCom. A publicação cria um DuckDB candidato a partir dessas versões. A execução limpa e o replay verificaram as mesmas versões e fingerprints. A escala exigiria trocar o processamento integral por estado indexado por transação, versão de progresso e reconciliação das chaves que chegaram fora da janela.

## Decisões e trade-offs

| Decisão | Motivação | Custo ou limite |
|---|---|---|
| Delta com partição diária, Spark local | Expõe tipagem, histórico e `MERGE` com um ambiente que cabe em Docker | Custo fixo da JVM e reavaliação local completa |
| Preservar ocorrência na Bronze e deduplicar na Silver | Separa verdade de ingestão do contrato de negócio e facilita replay | Armazena duplicatas e calcula contadores de auditoria |
| Vencedor mais recente com desempate estável | Permite processar a mesma entrada em ordens diferentes e observar variantes | A semântica de atualização precisa ser confirmada com o produtor |
| `FULL OUTER JOIN` na auditoria | Dá visibilidade aos dois tipos de órfãos e a casos entre dias | Shuffle e custo de correlação completa no lote |
| Hora do evento em UTC e data local de negócio | Mantém comparabilidade temporal e competência esperada | O contrato precisa explicitar política de fusos em expansão geográfica |
| Duas Gold com gate e recibo de versões | Separa detalhe auditável e agregados e fixa a origem do Serving | Commits independentes exigem reexecução após uma publicação parcial |
| DuckDB candidato no mesmo volume | Permite consultar sem Spark e verificar rollback preservando o arquivo anterior | Espaço temporário e exigência de filesystem compatível com a troca |
| DQ por regra e severidade | Permite bloquear perda de integridade e observar distribuições | Validação completa aumenta o tempo do run |

## Perguntas prováveis

**Por que o p95 ficou abaixo da média?** Quarenta chamadas acima de 60 s concentraram cerca de 87% da duração total válida. A cauda puxa a média. O p95 representa uma posição na distribuição e reage de outra forma. O p95 global deve partir das durações individuais da população válida.

**Qual é a unidade de idempotência?** Na Bronze é a ocorrência identificada por hash do arquivo e posição. Na Silver é o estado da transação por tipo, incluindo vencedor e contadores. Na Gold é o conteúdo reconciliado por tabela. No DuckDB é o par de versões e identidades aprovado, o contrato e os fingerprints do conteúdo.

**Como distinguir duplicata de variante divergente?** O hash de bytes mede repetição física. O hash semântico elimina diferenças de representação, como ordem de chaves. Conteúdo semântico diferente na mesma chave é variante. A Silver preserva a linhagem do vencedor e a Bronze permite consultar as ocorrências.

**O que acontece se a Gold falhar entre as duas escritas?** Um snapshot pode avançar antes do outro. A tarefa falha e o Serving espera o gate. A nova execução refaz a comparação e grava as saídas divergentes. Um consumidor de produção pode seguir um manifesto aprovado para ver um par de versões coerente.

**Como impedir um falso órfão se o response demorar horas?** Tratar a classificação inicial como provisória, localizar pelo ID da transação quando o segundo lado chegar e recalcular o grupo original do request. A janela quente limita memória. A reconciliação direcionada trata as chaves além dela dentro da retenção estabelecida.

**O que você demonstrou sobre recuperação?** O replay completo em um novo run preservou os dados e fingerprints. O gate bloqueou a publicação quando recebeu versões incorretas, e a troca do DuckDB preservou a versão anterior na falha injetada. Recuperar o mesmo run Airflow até o fim e trocar um arquivo com leitor ativo em filesystem Windows ficaram sem demonstração integral.

**Qual seria o primeiro experimento de produção?** Medir a curva de atraso, skew por transação, throughput por partição, bytes comprimidos e custo de estado. Rodar uma carga representativa com picos e recuperação para validar o orçamento de latência e a retenção.

## Roteiro de demonstração

1. Abra o Grid do Airflow e mostre as duas Silver em paralelo, o gate Gold e a publicação.
2. Mostre a matriz de reconciliação e o relatório das 53 regras. Escolha um exemplo de órfão pelo total e um caso que cruza a meia-noite.
3. Execute as consultas de volume diário e latência no DuckDB. Compare o p95 discreto com a série de referência.
4. Mostre as versões Delta e o fingerprint do DuckDB após o replay.

Os tempos, contagens e limites observados estão reunidos no relatório da reprodução. [Evidências](final_validation.md) · [Arquitetura futura](production_architecture.md)
