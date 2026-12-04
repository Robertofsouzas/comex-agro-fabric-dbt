CREATE TABLE [gold].[fct_exportacao] (
    [ano_mes]       VARCHAR (7)  NULL,
    [co_ncm]        VARCHAR (8)  NULL,
    [co_pais]       VARCHAR (3)  NULL,
    [co_uf]         VARCHAR (2)  NULL,
    [co_via]        VARCHAR (2)  NULL,
    [co_urf]        VARCHAR (7)  NULL,
    [valor_fob_usd] BIGINT       NULL,
    [peso_kg]       BIGINT       NULL,
    [run_id]        VARCHAR (36) NULL
);


GO