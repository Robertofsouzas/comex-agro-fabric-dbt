-- depends_on: {{ ref('silver_conferencia') }}
-- Unidades da Receita Federal por onde a carga saiu.
-- Um registro por código, com o nome do mês mais recente.
select
    cast(x.co_urf as varchar(7)) as co_urf,
    cast(ltrim(rtrim(x.no_urf)) as varchar(80)) as no_urf
from (
    select
        co_urf,
        no_urf,
        row_number() over (partition by co_urf order by ano_mes desc, no_urf) as ordem
    from {{ ref('silver_exportacao') }} as e
) as x
where x.ordem = 1
