-- Linhas erradas na previsão: grão duplicado (ano_mes + série), intervalo fora de ordem
-- ou valor previsto negativo. Qualquer linha devolvida reprova o teste.
select
    ano_mes,
    serie,
    count(*) as linhas
from {{ ref('fct_previsao_fob') }}
group by ano_mes, serie
having count(*) > 1
union all
select
    ano_mes,
    serie,
    1 as linhas
from {{ ref('fct_previsao_fob') }}
where valor_previsto_usd < 0
    or limite_inferior_usd > valor_previsto_usd
    or limite_superior_usd < valor_previsto_usd
