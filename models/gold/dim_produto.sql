-- depends_on: {{ ref('silver_conferencia') }}
-- Produtos (NCM). O capítulo são os 2 primeiros dígitos do código.
-- Um registro por código, com o nome do mês mais recente.
select
    cast(x.co_ncm as varchar(8)) as co_ncm,
    cast(ltrim(rtrim(x.no_ncm)) as varchar(300)) as no_ncm,
    cast(left(x.co_ncm, 2) as varchar(2)) as co_capitulo
from (
    select
        co_ncm,
        no_ncm,
        row_number() over (partition by co_ncm order by ano_mes desc, no_ncm) as ordem
    from {{ ref('silver_exportacao') }} as e
) as x
where x.ordem = 1
