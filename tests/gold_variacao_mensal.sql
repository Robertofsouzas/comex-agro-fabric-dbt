{{ config(severity='warn') }}
-- Aviso: meses cujo valor ficou mais de 30% acima ou abaixo do mesmo mês do ano anterior.
-- Contra o mês anterior, a safra faria o aviso disparar todo mês de março. Sem divisão: não há conta com zero.
select
    a.ano_mes,
    a.fob as fob_mes,
    b.fob as fob_mesmo_mes_ano_anterior
from (
    select ano_mes, sum(valor_fob_usd) as fob
    from {{ ref('fct_exportacao') }} as g
    group by ano_mes
) as a
inner join (
    select ano_mes, sum(valor_fob_usd) as fob
    from {{ ref('fct_exportacao') }} as h
    group by ano_mes
) as b
    on b.ano_mes = concat(cast(cast(left(a.ano_mes, 4) as int) - 1 as varchar(4)), right(a.ano_mes, 3))
where abs(a.fob - b.fob) * 100 > b.fob * 30
