-- Linhas erradas: meses em que o total ou o detalhe faltam, o total não é positivo ou as somas diferem.
-- Os testes de nulo vêm primeiro porque, em SQL, comparar com nulo não devolve verdadeiro.
select
    c.ano_mes,
    c.run_id,
    c.linhas_detalhe,
    c.fob_total,
    c.fob_detalhe,
    c.kg_total,
    c.kg_detalhe
from {{ ref('silver_conferencia') }} as c
where
    c.fob_total is null
    or c.kg_total is null
    or c.fob_total <= 0
    or c.kg_total <= 0
    or c.linhas_detalhe is null
    or c.linhas_detalhe = 0
    or c.fob_detalhe is null
    or c.kg_detalhe is null
    or c.fob_detalhe <> c.fob_total
    or c.kg_detalhe <> c.kg_total
