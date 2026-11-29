-- Linhas erradas, em cada tabela auxiliar:
-- 1) nome repetido na carga mais recente (com o mesmo código ou não): duplicaria linhas na junção do silver;
-- 2) carimbo de carga que não vira data e hora: sem isso a carga mais recente poderia ficar vazia sem aviso.
-- A data é convertida antes de comparar: como texto, "...27Z" parece mais novo que "...27.5Z".
{% for tabela in ['bronze_pais', 'bronze_uf', 'bronze_via', 'bronze_urf'] %}
select
    '{{ tabela }}' as tabela,
    'nome repetido' as problema,
    a.[text] as valor,
    count(*) as linhas
from {{ source('bronze', tabela) }} as a
where
    try_cast(a.carga_em as datetime2(6)) = (
        select max(try_cast(m.carga_em as datetime2(6)))
        from {{ source('bronze', tabela) }} as m
    )
group by a.[text]
having count(*) > 1
union all
select
    '{{ tabela }}' as tabela,
    'carga_em ilegivel' as problema,
    i.carga_em as valor,
    count(*) as linhas
from {{ source('bronze', tabela) }} as i
where try_cast(i.carga_em as datetime2(6)) is null
group by i.carga_em
{% if not loop.last %}union all{% endif %}
{% endfor %}
