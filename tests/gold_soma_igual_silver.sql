-- Linhas erradas: meses em que o fato do gold não tem as mesmas linhas, o mesmo valor e o mesmo peso do silver.
-- A junção é completa dos dois lados: mês que falta ou que sobra no fato também aparece.
select
    coalesce(s.ano_mes, f.ano_mes) as ano_mes,
    s.linhas as linhas_silver,
    f.linhas as linhas_fato,
    s.fob as fob_silver,
    f.fob as fob_fato,
    s.kg as kg_silver,
    f.kg as kg_fato
from (
    select ano_mes, count_big(*) as linhas, sum(valor_fob_usd) as fob, sum(peso_kg) as kg
    from {{ ref('silver_exportacao') }} as e
    group by ano_mes
) as s
full outer join (
    select ano_mes, count_big(*) as linhas, sum(valor_fob_usd) as fob, sum(peso_kg) as kg
    from {{ ref('fct_exportacao') }} as g
    group by ano_mes
) as f
    on f.ano_mes = s.ano_mes
where
    s.ano_mes is null
    or f.ano_mes is null
    or s.linhas <> f.linhas
    or s.fob <> f.fob
    or s.kg <> f.kg
