-- 01 Volume diário. Datas sem chamadas não geram grupos.
SELECT data, sum(total_calls) AS calls
FROM api_daily_metrics GROUP BY data ORDER BY data;

-- 02 Distribuição por código e descrição oficial da Gold.
SELECT httpStatusCode, status_code, count(*) AS calls
FROM matched_calls GROUP BY ALL ORDER BY httpStatusCode, status_code;

-- 03 Taxa de sucesso sobre todas as chamadas concluídas.
SELECT count(*) FILTER (WHERE httpStatusCode BETWEEN 200 AND 299) AS success_calls,
       count(*) AS matched_calls,
       100.0 * count(*) FILTER (WHERE httpStatusCode BETWEEN 200 AND 299)
             / nullif(count(*), 0) AS success_percent
FROM matched_calls;

-- 04 Erros 4xx e 5xx por classe e código.
SELECT CASE WHEN httpStatusCode < 500 THEN '4xx' ELSE '5xx' END AS error_class,
       httpStatusCode, count(*) AS calls
FROM matched_calls WHERE httpStatusCode BETWEEN 400 AND 599
GROUP BY ALL ORDER BY error_class, httpStatusCode;

-- 05 Rate limit entre chamadas concluídas, com janela original.
SELECT period, count(*) AS calls, 100.0 * count(*) / sum(count(*)) OVER () AS share_percent
FROM matched_calls WHERE httpStatusCode = 429 GROUP BY period ORDER BY period;

-- 06 Estatísticas globais diretamente sobre durações válidas dos pares.
SELECT * FROM global_latency;

-- 07 Empresas com maior volume. Remova LIMIT para a distribuição completa.
SELECT idEmpresa, sum(total_calls) AS calls FROM api_daily_metrics
GROUP BY idEmpresa ORDER BY calls DESC, idEmpresa LIMIT 10;

-- 08 Volume por recurso, método e versão.
SELECT resource, method, api_version, sum(total_calls) AS calls
FROM api_daily_metrics GROUP BY ALL ORDER BY calls DESC, resource, method, api_version;

-- 09 Órfãos em relação ao universo da própria direção.
SELECT direction, orphans, events, 100.0 * orphans / nullif(events, 0) AS orphan_percent
FROM (
    SELECT 'request' AS direction, count(*) FILTER (WHERE correlation_status = 'REQUEST_ONLY') AS orphans,
           count(*) FILTER (WHERE correlation_status IN ('MATCHED', 'REQUEST_ONLY')) AS events
    FROM api_call_audit
    UNION ALL
    SELECT 'response', count(*) FILTER (WHERE correlation_status = 'RESPONSE_ONLY'),
           count(*) FILTER (WHERE correlation_status IN ('MATCHED', 'RESPONSE_ONLY'))
    FROM api_call_audit
) ORDER BY direction;

-- 10 Pares entre datas locais distintas.
SELECT data, response_date, count(*) AS calls
FROM matched_calls WHERE crosses_midnight GROUP BY ALL ORDER BY data, response_date;

-- 11 Cauda da latência sobre durações válidas das chamadas concluídas.
SELECT count(*) FILTER (WHERE duration > 60) AS long_calls, count(*) AS valid_calls,
       sum(duration) FILTER (WHERE duration > 60) AS long_seconds, sum(duration) AS total_seconds,
       100.0 * coalesce(sum(duration) FILTER (WHERE duration > 60), 0)
             / nullif(sum(duration), 0) AS duration_share_percent
FROM matched_calls WHERE duration_quality = 'VALID';
