-- Previsão de FOB mensal (camada ML). Uma linha por mês previsto e série (TOTAL + top 5 produtos),
-- horizonte de 6 meses, só da execução mais recente do notebook de scoring.
-- O realizado não mora aqui: o relatório compara com fct_exportacao quando o mês fecha.
select
    cast(p.ano_mes as varchar(7)) as ano_mes,
    cast(p.serie as varchar(50)) as serie,
    cast(p.co_ncm as varchar(8)) as co_ncm,
    cast(p.valor_previsto_usd as float) as valor_previsto_usd,
    cast(p.limite_inferior_usd as float) as limite_inferior_usd,
    cast(p.limite_superior_usd as float) as limite_superior_usd,
    cast(p.modelo as varchar(20)) as modelo,
    cast(p.smape_backtest as float) as smape_backtest,
    cast(p.run_id as varchar(36)) as run_id,
    cast(p.carga_em as datetime2(6)) as treinado_em
from {{ source('ml', 'ml_previsao_fob') }} as p
where try_cast(p.carga_em as datetime2(6)) = (
    select max(try_cast(m.carga_em as datetime2(6)))
    from {{ source('ml', 'ml_previsao_fob') }} as m
)
