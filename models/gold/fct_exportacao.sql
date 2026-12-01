{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='ano_mes') }}
-- depends_on: {{ ref('silver_conferencia') }}
-- Fato das exportações. Uma linha por mês, produto, país, UF, via e URF.
-- Incremental por mês: entram os meses cuja carga atual ainda não está gravada, sempre INTEIROS, e o mês antigo é
-- apagado antes (delete+insert). Com merge, um mês recarregado com menos linhas deixaria linhas velhas para trás.
select
    cast(e.ano_mes as varchar(7)) as ano_mes,
    cast(e.co_ncm as varchar(8)) as co_ncm,
    cast(e.co_pais as varchar(3)) as co_pais,
    cast(e.co_uf as varchar(2)) as co_uf,
    cast(e.co_via as varchar(2)) as co_via,
    cast(e.co_urf as varchar(7)) as co_urf,
    e.valor_fob_usd,
    e.peso_kg,
    cast(e.run_id as varchar(36)) as run_id
from {{ ref('silver_exportacao') }} as e
{% if is_incremental() %}
where e.ano_mes in (
    select c.ano_mes
    from {{ ref('silver_conferencia') }} as c
    where not exists (
        select 1
        from {{ this }} as f
        where f.ano_mes = c.ano_mes
            and f.run_id = c.run_id
    )
)
{% endif %}
