-- Linhas erradas: meses em que o fato não veio inteiro da carga atual (a de silver_conferencia).
-- Pega o mês que ficou com a carga antiga mesmo quando os números não mudaram, o mês que falta e o que sobra.
select
    coalesce(c.ano_mes, f.ano_mes) as ano_mes,
    c.run_id as run_id_atual,
    f.menor as menor_run_id_no_fato,
    f.maior as maior_run_id_no_fato
from (
    select ano_mes, run_id
    from {{ ref('silver_conferencia') }} as x
) as c
full outer join (
    select ano_mes, min(run_id) as menor, max(run_id) as maior
    from {{ ref('fct_exportacao') }} as g
    group by ano_mes
) as f
    on f.ano_mes = c.ano_mes
where
    c.ano_mes is null
    or f.ano_mes is null
    or f.menor <> c.run_id
    or f.maior <> c.run_id
