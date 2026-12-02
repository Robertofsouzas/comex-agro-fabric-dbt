-- Linhas erradas: textos do silver maiores que a coluna do gold. A conversão cortaria sem avisar.
-- datalength conta bytes, como o tamanho do varchar: uma letra acentuada ocupa mais de um.
-- Os tamanhos são os mesmos dos modelos em models/gold; mudou lá, muda aqui.
select distinct
    e.co_ncm,
    e.co_pais,
    e.co_uf,
    e.co_via,
    e.co_urf
from {{ ref('silver_exportacao') }} as e
where
    len(e.ano_mes) > 7
    or datalength(e.run_id) > 36
    or datalength(e.co_ncm) > 8
    or datalength(e.co_pais) > 3
    or datalength(e.co_uf) > 2
    or datalength(e.sg_uf) > 2
    or datalength(e.co_via) > 2
    or datalength(e.co_urf) > 7
    or datalength(ltrim(rtrim(e.no_ncm))) > 300
    or datalength(ltrim(rtrim(e.no_pais))) > 60
    or datalength(ltrim(rtrim(e.no_uf))) > 30
    or datalength(ltrim(rtrim(e.no_via))) > 40
    or datalength(ltrim(rtrim(e.no_urf))) > 80
