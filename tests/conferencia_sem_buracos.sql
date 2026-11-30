-- Linhas erradas: meses depois dos quais falta o mês seguinte (exceto o último carregado).
-- Sem CTE: o dbt embrulha o teste em outra consulta, e o adaptador do Fabric limita CTE aninhada.
select
    a.ano_mes,
    convert(varchar(7), dateadd(month, 1, cast(concat(a.ano_mes, '-01') as date)), 126) as primeiro_mes_ausente
from {{ ref('silver_conferencia') }} as a
where
    a.ano_mes < (select max(u.ano_mes) from {{ ref('silver_conferencia') }} as u)
    and not exists (
        select 1
        from {{ ref('silver_conferencia') }} as b
        where b.ano_mes = convert(varchar(7), dateadd(month, 1, cast(concat(a.ano_mes, '-01') as date)), 126)
    )
