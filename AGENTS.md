# Diretrizes do projeto

- Use `teste_engenheiro_de_dados_senior.md` como fonte primária do desafio e preserve os arquivos de entrada.
- Comunique-se em português brasileiro. Use inglês em nomes de arquivos, funções, classes e variáveis. Preserve os nomes de campos definidos no contrato de dados.
- Siga a ordem acordada de implementação. Ao concluir cada etapa, execute as verificações pertinentes, relate os resultados reais e aguarde aprovação para avançar.
- Use Python 3.11, PySpark 3.5.3, Delta Lake 3.2.1, Airflow 2.10.5, Docker Compose, DuckDB, Pytest e Git. Valide a compatibilidade das dependências antes de instalar.
- Separe regras de negócio, armazenamento e orquestração. Use schemas explícitos, type hints, docstrings, configurações externas e logs estruturados. Nunca grave credenciais ou payloads de eventos em logs.
- Mantenha a Landing imutável. Preserve na Bronze cada ocorrência original, inclusive duplicatas e registros inválidos, com rastreabilidade de arquivo, lote e evento.
- Na Silver, mantenha apenas produção, preserve nulos opcionais e deduplique deterministicamente por transação dentro de cada tipo de evento.
- Na Gold, correlacione por `transaction`, use a data do request como competência e reconcilie as métricas de chamadas pareadas e ambos os tipos de órfãos.
- Execute testes unitários e de integração para regras de negócio, reprocessamento, qualidade e reconciliação entre camadas. Diferencie resultados observados, resultados esperados e verificações pendentes.
- Mantenha a geração das saídas reproduzível. Documente decisões, anomalias medidas, execução local e as três perguntas do enunciado no README.
