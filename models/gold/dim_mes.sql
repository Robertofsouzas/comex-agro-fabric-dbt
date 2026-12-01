-- Meses carregados, com uma data (dia 1) para o relatório comparar períodos.
select
    cast(c.ano_mes as varchar(7)) as ano_mes,
    cast(concat(c.ano_mes, '-01') as date) as dt_mes,
    cast(left(c.ano_mes, 4) as int) as ano,
    cast(right(c.ano_mes, 2) as int) as mes,
    (cast(right(c.ano_mes, 2) as int) + 2) / 3 as trimestre
from {{ ref('silver_conferencia') }} as c
