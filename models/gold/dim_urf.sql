-- depends_on: {{ ref('silver_conferencia') }}
-- Unidades da Receita Federal por onde a carga saiu.
-- Um registro por código, com o nome do mês mais recente.
-- no_urf_curto: nome curto para rótulos de gráfico (tira o código e o prefixo ALF/IRF).
select
    cast(x.co_urf as varchar(7)) as co_urf,
    cast(ltrim(rtrim(x.no_urf)) as varchar(80)) as no_urf,
    cast(
        case x.co_urf
            when '0817800' then 'Porto de Santos'
            when '0917800' then 'Porto de Paranaguá'
            when '1017700' then 'Porto de Rio Grande'
            when '0317903' then 'São Luís'
            when '0217800' then 'Belém'
            when '0927700' then 'Porto de São Francisco do Sul'
            when '0927800' then 'Itajaí'
            when '0517800' then 'Salvador'
            when '0227600' then 'Porto de Manaus'
            when '0717600' then 'Porto do Rio de Janeiro'
            when '0727600' then 'Porto de Vitória'
            when '1017503' then 'São Borja'
            when '0927502' then 'Imbituba'
            when '0210200' then 'Santarém'
            when '0817600' then 'Aeroporto de Guarulhos'
            when '0440151' then 'Maceió'
            when '1017701' then 'Chuí'
            when '1017500' then 'Uruguaiana'
            when '0917500' then 'Foz do Iguaçu'
            when '0717800' then 'Porto de Itaguaí'
            when '0817700' then 'Aeroporto de Viracopos'
            when '0147600' then 'Corumbá'
            when '0417900' then 'Recife'
            when '0317900' then 'Fortaleza'
            when '0147800' then 'Ponta Porã'
            else ltrim(rtrim(x.no_urf))
        end as varchar(60)
    ) as no_urf_curto
from (
    select
        co_urf,
        no_urf,
        row_number() over (partition by co_urf order by ano_mes desc, no_urf) as ordem
    from {{ ref('silver_exportacao') }} as e
) as x
where x.ordem = 1
