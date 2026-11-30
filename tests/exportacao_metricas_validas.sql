-- Linhas erradas: valor ou peso vazio (inclui texto que não virou número no silver) ou negativo.
select
    e.ano_mes,
    e.run_id,
    e.co_ncm,
    e.no_pais,
    e.no_uf,
    e.no_via,
    e.no_urf,
    e.valor_fob_usd,
    e.peso_kg
from {{ ref('silver_exportacao') }} as e
where
    e.valor_fob_usd is null
    or e.peso_kg is null
    or e.valor_fob_usd < 0
    or e.peso_kg < 0
