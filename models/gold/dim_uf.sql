-- depends_on: {{ ref('silver_conferencia') }}
-- Unidades da federação de origem. Os códigos da fonte não são os do IBGE.
-- Um registro por código, com o nome do mês mais recente.
select
    cast(x.co_uf as varchar(2)) as co_uf,
    cast(x.sg_uf as varchar(2)) as sg_uf,
    cast(ltrim(rtrim(x.no_uf)) as varchar(30)) as no_uf
from (
    select
        co_uf,
        sg_uf,
        no_uf,
        row_number() over (partition by co_uf order by ano_mes desc, sg_uf) as ordem
    from {{ ref('silver_exportacao') }} as e
) as x
where x.ordem = 1
