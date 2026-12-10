-- depends_on: {{ ref('silver_conferencia') }}
-- Países de destino.
-- Um registro por código, com o nome do mês mais recente.
-- no_pais_curto: nome curto para rótulos de gráfico.
select
    cast(x.co_pais as varchar(3)) as co_pais,
    cast(ltrim(rtrim(x.no_pais)) as varchar(60)) as no_pais,
    cast(
        case x.co_pais
            when '249' then 'EUA'
            when '573' then 'Países Baixos'
            when '244' then 'Emirados Árabes'
            else ltrim(rtrim(x.no_pais))
        end as varchar(60)
    ) as no_pais_curto
from (
    select
        co_pais,
        no_pais,
        row_number() over (partition by co_pais order by ano_mes desc, no_pais) as ordem
    from {{ ref('silver_exportacao') }} as e
) as x
where x.ordem = 1
