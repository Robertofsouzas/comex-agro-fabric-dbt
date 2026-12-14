-- Anomalia da previsão (camada ML, fase 4). Para cada mês já fechado e série,
-- pega a previsão mais recente feita ANTES do fechamento daquele mês (a última
-- run que ainda previa o mês) e compara com o realizado da fct_exportacao.
-- flag_anomalia = 1 quando o realizado caiu fora do intervalo de 80% previsto.
with previsto as (
    select
        h.*,
        row_number() over (
            partition by h.ano_mes, h.serie
            order by h.treinado_em desc
        ) as rn
    from {{ ref('fct_previsao_fob_hist') }} as h
),
realizado as (
    select ano_mes, cast(null as varchar(8)) as co_ncm, sum(valor_fob_usd) as realizado_usd
    from {{ ref('fct_exportacao') }}
    group by ano_mes
    union all
    select ano_mes, co_ncm, sum(valor_fob_usd) as realizado_usd
    from {{ ref('fct_exportacao') }}
    group by ano_mes, co_ncm
)
select
    p.ano_mes,
    p.serie,
    p.co_ncm,
    p.valor_previsto_usd,
    p.limite_inferior_usd,
    p.limite_superior_usd,
    cast(r.realizado_usd as float) as realizado_usd,
    cast((r.realizado_usd - p.valor_previsto_usd) / nullif(p.valor_previsto_usd, 0) as float) as desvio_pct,
    cast(case
        when r.realizado_usd < p.limite_inferior_usd then 1
        when r.realizado_usd > p.limite_superior_usd then 1
        else 0
    end as bit) as flag_anomalia,
    p.modelo,
    p.run_id,
    p.treinado_em
from previsto as p
inner join realizado as r
    on r.ano_mes = p.ano_mes
    and (
        (p.co_ncm is null and r.co_ncm is null)
        or r.co_ncm = p.co_ncm
    )
where p.rn = 1
