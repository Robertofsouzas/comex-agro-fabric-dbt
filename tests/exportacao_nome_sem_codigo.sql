-- Linhas erradas: nomes do detalhe que não acharam código nas tabelas auxiliares.
{% for tabela in ['pais', 'uf', 'via', 'urf'] %}
select distinct
    '{{ tabela }}' as tabela,
    e.no_{{ tabela }} as nome
from {{ ref('silver_exportacao') }} as e
where e.co_{{ tabela }} is null
{% if not loop.last %}union all{% endif %}
{% endfor %}
