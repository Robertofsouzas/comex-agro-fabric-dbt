-- Linhas erradas: meses em que o detalhe arrumado (silver_exportacao) não tem as mesmas linhas, o mesmo valor ou o
-- mesmo peso do detalhe contado em silver_conferencia, antes das junções. Pega linha duplicada ou perdida em junção.
-- Mês sem detalhe nos dois lados não aparece aqui: quem acusa é conferencia_total_bate.
select
    coalesce(c.ano_mes, e.ano_mes) as ano_mes,
    c.linhas_detalhe,
    e.linhas as linhas_exportacao,
    c.fob_detalhe,
    e.fob as fob_exportacao,
    c.kg_detalhe,
    e.kg as kg_exportacao
from {{ ref('silver_conferencia') }} as c
full outer join (
    select
        x.ano_mes,
        count(*) as linhas,
        sum(x.valor_fob_usd) as fob,
        sum(x.peso_kg) as kg
    from {{ ref('silver_exportacao') }} as x
    group by x.ano_mes
) as e
    on e.ano_mes = c.ano_mes
where
    c.ano_mes is null
    or c.linhas_detalhe <> coalesce(e.linhas, 0)
    or coalesce(c.fob_detalhe, 0) <> coalesce(e.fob, 0)
    or coalesce(c.kg_detalhe, 0) <> coalesce(e.kg, 0)
