-- Linhas erradas: combinações do grão que aparecem mais de uma vez.
-- Nomes sem código viram código nulo e podem aparecer aqui também; o teste exportacao_nome_sem_codigo diz quais são.
select
    e.ano_mes,
    e.co_ncm,
    e.co_pais,
    e.co_uf,
    e.co_via,
    e.co_urf,
    count(*) as linhas
from {{ ref('silver_exportacao') }} as e
group by
    e.ano_mes,
    e.co_ncm,
    e.co_pais,
    e.co_uf,
    e.co_via,
    e.co_urf
having count(*) > 1
