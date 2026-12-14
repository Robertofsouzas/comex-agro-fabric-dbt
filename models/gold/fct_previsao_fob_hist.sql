-- Histórico de previsões de FOB (camada ML, fase 4). TODAS as execuções do notebook,
-- uma linha por run, mês previsto e série. A fct_previsao_fob continua só com a run
-- mais recente (é a que o relatório lê); esta guarda o passado para medir acerto e
-- detectar anomalia quando o mês previsto fecha.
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
