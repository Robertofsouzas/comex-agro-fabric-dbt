-- depends_on: {{ ref('silver_conferencia') }}
-- Vias de transporte.
-- Um registro por código, com o nome do mês mais recente.
select
    cast(x.co_via as varchar(2)) as co_via,
    cast(ltrim(rtrim(x.no_via)) as varchar(40)) as no_via
from (
    select
        co_via,
        no_via,
        row_number() over (partition by co_via order by ano_mes desc, no_via) as ordem
    from {{ ref('silver_exportacao') }} as e
) as x
where x.ordem = 1
