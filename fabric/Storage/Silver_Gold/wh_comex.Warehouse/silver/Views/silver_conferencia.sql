create view [silver].[silver_conferencia] as -- Um registro por mês: a carga atual (a mais recente em bronze_totais) e a soma do detalhe dela.
-- É aqui, e só aqui, que se decide qual é a carga atual de cada mês.
-- A data vem como texto e é convertida antes de ordenar: como texto, "...27Z" parece mais novo que "...27.5Z".
-- O detalhe entra por junção à esquerda: um mês com total e sem detalhe aparece com 0 linhas, e o teste acusa.
select
    a.ref_mes as ano_mes,
    a.run_id,
    a.carga_em,
    count(e.run_id) as linhas_detalhe,
    a.fob_total,
    sum(try_cast(e.metricFOB as bigint)) as fob_detalhe,
    a.kg_total,
    sum(try_cast(e.metricKG as bigint)) as kg_detalhe
from (
    select
        t.ref_mes,
        t.run_id,
        try_cast(t.carga_em as datetime2(6)) as carga_em,
        try_cast(t.metricFOB as bigint) as fob_total,
        try_cast(t.metricKG as bigint) as kg_total,
        row_number() over (
            partition by t.ref_mes
            order by try_cast(t.carga_em as datetime2(6)) desc, t.run_id desc
        ) as ordem
    from [lh_comex].[dbo].[bronze_totais] as t
) as a
left join [lh_comex].[dbo].[bronze_exportacao] as e
    on e.run_id = a.run_id
    and e.ref_mes = a.ref_mes
where a.ordem = 1
group by
    a.ref_mes,
    a.run_id,
    a.carga_em,
    a.fob_total,
    a.kg_total;

GO