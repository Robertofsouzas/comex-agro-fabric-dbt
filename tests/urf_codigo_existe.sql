-- Linhas erradas: URF do detalhe cujo código (7 primeiros caracteres) não existe na carga mais recente da auxiliar.
-- Confere o código escrito no próprio nome, sem depender da junção por nome feita no silver.
select distinct
    e.no_urf
from {{ ref('silver_exportacao') }} as e
where not exists (
    select 1
    from {{ source('bronze', 'bronze_urf') }} as u
    where
        try_cast(u.carga_em as datetime2(6)) = (
            select max(try_cast(m.carga_em as datetime2(6)))
            from {{ source('bronze', 'bronze_urf') }} as m
        )
        and u.[id] = left(e.no_urf, 7)
)
