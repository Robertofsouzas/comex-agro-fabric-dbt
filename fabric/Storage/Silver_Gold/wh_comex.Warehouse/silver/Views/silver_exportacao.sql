create view [silver].[silver_exportacao] as -- Detalhe da carga atual de cada mês, com os números convertidos e os códigos de país, UF, via e URF.
-- A carga atual vem de silver_conferencia, para existir uma única regra.
-- Os códigos entram por junção à esquerda, pelo nome, na carga mais recente de cada tabela auxiliar: um nome sem par
-- fica com código vazio, e o teste acusa. Uma junção interna sumiria com a linha sem avisar.
-- try_cast: texto que não é número vira vazio, e o teste de métricas acusa.
select
    e.ref_mes as ano_mes,
    e.run_id,
    e.coNcm as co_ncm,
    e.ncm as no_ncm,
    p.[id] as co_pais,
    e.country as no_pais,
    u.[id] as co_uf,
    u.uf as sg_uf,
    e.state as no_uf,
    v.[id] as co_via,
    e.via as no_via,
    r.[id] as co_urf,
    e.urf as no_urf,
    try_cast(e.metricFOB as bigint) as valor_fob_usd,
    try_cast(e.metricKG as bigint) as peso_kg
from [wh_comex].[silver].[silver_conferencia] as c
inner join [lh_comex].[dbo].[bronze_exportacao] as e
    on e.run_id = c.run_id
    and e.ref_mes = c.ano_mes

left join (
    select x.*
    from [lh_comex].[dbo].[bronze_pais] as x
    where try_cast(x.carga_em as datetime2(6)) = (
        select max(try_cast(m.carga_em as datetime2(6)))
        from [lh_comex].[dbo].[bronze_pais] as m
    )
) as p
    on p.[text] = e.country

left join (
    select x.*
    from [lh_comex].[dbo].[bronze_uf] as x
    where try_cast(x.carga_em as datetime2(6)) = (
        select max(try_cast(m.carga_em as datetime2(6)))
        from [lh_comex].[dbo].[bronze_uf] as m
    )
) as u
    on u.[text] = e.state

left join (
    select x.*
    from [lh_comex].[dbo].[bronze_via] as x
    where try_cast(x.carga_em as datetime2(6)) = (
        select max(try_cast(m.carga_em as datetime2(6)))
        from [lh_comex].[dbo].[bronze_via] as m
    )
) as v
    on v.[text] = e.via

left join (
    select x.*
    from [lh_comex].[dbo].[bronze_urf] as x
    where try_cast(x.carga_em as datetime2(6)) = (
        select max(try_cast(m.carga_em as datetime2(6)))
        from [lh_comex].[dbo].[bronze_urf] as m
    )
) as r
    on r.[text] = e.urf
;

GO