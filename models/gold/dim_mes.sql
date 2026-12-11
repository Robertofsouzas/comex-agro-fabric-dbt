-- Meses carregados mais 6 meses futuros (horizonte da previsão ML), com uma data (dia 1)
-- para o relatório comparar períodos e plotar realizado x previsto na mesma régua.
-- Os meses futuros não têm exportação: as medidas de realizado ficam em branco neles.
with limites as (
    select
        cast(concat(min(ano_mes), '-01') as date) as dt_ini,
        cast(concat(max(ano_mes), '-01') as date) as dt_fim
    from {{ ref('silver_conferencia') }}
),
deslocamentos as (
    select n
    from (values
        (0), (1), (2), (3), (4), (5), (6), (7), (8), (9),
        (10), (11), (12), (13), (14), (15), (16), (17), (18), (19),
        (20), (21), (22), (23), (24), (25), (26), (27), (28), (29),
        (30), (31), (32), (33), (34), (35), (36), (37), (38), (39),
        (40), (41), (42), (43), (44), (45), (46), (47), (48), (49),
        (50), (51), (52), (53), (54), (55), (56), (57), (58), (59),
        (60), (61), (62), (63), (64), (65), (66), (67), (68), (69),
        (70), (71), (72), (73), (74), (75), (76), (77), (78), (79),
        (80), (81), (82), (83), (84), (85), (86), (87), (88), (89),
        (90), (91), (92), (93), (94), (95), (96), (97), (98), (99),
        (100), (101), (102), (103), (104), (105), (106), (107), (108), (109),
        (110), (111), (112), (113), (114), (115), (116), (117), (118), (119)
    ) as v (n)
),
serie as (
    select dateadd(month, d.n, l.dt_ini) as dt_mes
    from limites as l
    cross join deslocamentos as d
    where dateadd(month, d.n, l.dt_ini) <= dateadd(month, 6, l.dt_fim)
)
select
    cast(format(dt_mes, 'yyyy-MM') as varchar(7)) as ano_mes,
    dt_mes,
    year(dt_mes) as ano,
    month(dt_mes) as mes,
    (month(dt_mes) + 2) / 3 as trimestre
from serie
