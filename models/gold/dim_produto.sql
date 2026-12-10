-- depends_on: {{ ref('silver_conferencia') }}
-- Produtos (NCM). O capítulo são os 2 primeiros dígitos do código.
-- Um registro por código, com o nome do mês mais recente.
-- no_ncm_curto: nome curto para rótulos de gráfico (o nome NCM é longo e trunca).
select
    cast(x.co_ncm as varchar(8)) as co_ncm,
    cast(ltrim(rtrim(x.no_ncm)) as varchar(300)) as no_ncm,
    cast(left(x.co_ncm, 2) as varchar(2)) as co_capitulo,
    cast(
        case x.co_ncm
            when '12019000' then 'Soja em grão'
            when '10059010' then 'Milho em grão'
            when '09011110' then 'Café não torrado'
            when '17011400' then 'Açúcar de cana'
            when '17019900' then 'Outros açúcares'
            when '02023000' then 'Carne bovina congelada'
            when '02013000' then 'Carne bovina fresca'
            when '23040090' then 'Farelo de soja'
            when '23040010' then 'Farinha de soja'
            when '02071400' then 'Frango em pedaços'
            when '02071200' then 'Frango inteiro'
            when '02071220' then 'Frango inteiro'
            when '02071422' then 'Peito de frango'
            when '02071423' then 'Coxa de frango'
            when '02071413' then 'Asa de frango'
            when '02109911' then 'Carne de frango'
            when '15071000' then 'Óleo de soja'
            when '02032900' then 'Carne suína congelada'
            when '24012030' then 'Tabaco'
            when '20091900' then 'Suco de laranja'
            when '20091200' then 'Suco de laranja'
            when '20091100' then 'Suco de laranja'
            when '21011110' then 'Café solúvel'
            when '10019900' then 'Trigo'
            when '16025000' then 'Conserva bovina'
            when '01022990' then 'Bovinos vivos'
            when '22071010' then 'Álcool etílico'
            when '22071090' then 'Álcool etílico'
            when '12024200' then 'Amendoim'
            when '09041100' then 'Pimenta'
            else ltrim(rtrim(x.no_ncm))
        end as varchar(60)
    ) as no_ncm_curto
from (
    select
        co_ncm,
        no_ncm,
        row_number() over (partition by co_ncm order by ano_mes desc, no_ncm) as ordem
    from {{ ref('silver_exportacao') }} as e
) as x
where x.ordem = 1
