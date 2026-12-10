# comex-agro-fabric-dbt

**English** · [Português](README.md)

End-to-end data engineering project on **Microsoft Fabric**: from the **Comex Stat API (MDIC)** to a **star model in the Warehouse** transformed by **dbt**, with a **medallion** architecture (bronze, silver, gold), three environments (**feature, dev, prod**) and controlled promotion via **Git, pull request and deployment pipeline**. The data is public (Secex/MDIC).

The `pl_comex_carga` pipeline is **parameter-driven** (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) and walks month by month with an `Until` loop. The chapter list comes from the `capitulos_agro` seed (table `dbo.capitulos_agro` in the Warehouse) and the 4 auxiliary tables (country, state, via, URF) come from a hardcoded array in the `p_auxiliares` parameter. To load a new month, the API just needs to publish it — the pipeline already handles incrementality without touching code.

## What is delivered

| Step | Deliverable | Where |
|---|---|---|
| Ingestion and layers | Bronze (Lakehouse), Silver and **Gold** (star model) | `fabric/`, `models/` |
| Quality | 40 tests — 12 singular + 28 generic (keys, Silver↔Gold reconciliation, monthly variance, untruncated text) | `tests/`, `models/*/_*.yml` |
| Orchestration | Pipeline `pl_comex_carga` with monthly `Until` loop, idempotent, incremental | `fabric/Processing/Pipelines/pl_comex_carga.DataPipeline/` |
| Per-environment config | **Variable Library** `vl_comex` with 5 variables and 3 value sets (`feature`, `dev`, `prd`), one per environment, outside Git | in Fabric (outside Git) |
| Transformation | **dbt job** `dbtj_comex` (one per environment, outside Git) reading `trabalho` (feature), `main` (dev) and `release` (prd) from GitHub | `models/`, `dbt_project.yml` |
| Environments | feature, dev and prod with Git, PR and deployment pipeline | see section 9 |
| Semantic model | `sm_comex_directlake` (Direct Lake, star schema, 23 DAX measures), one per environment | see section 6 |
| Report | `rpt_comex` (5 pages, storytelling, green + ice white) | see section 7 |
| CI/CD automation | Automatic PR validation (R1–R4, R6–R10 + dbt parse); deploy with approval and OIDC designed, implementation pending (see §11) | `.github/workflows/`, `tools/` |

---

## 1. Data architecture

![Medallion architecture: Comex Stat API, Data Factory (monthly pipeline), Bronze Lakehouse, Silver/Gold Warehouse, dbt job star model](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/arquitetura-medalhao.svg)

The `pl_comex_carga` pipeline is parameter-driven (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) and walks month by month with an `Until` loop.

| Layer | What it stores | How it is built |
|---|---|---|
| **Bronze** | Raw API data (JSON → Delta), partitioned by `ano_mes` | `pl_comex_carga` → Copy activity (REST → Delta) + idempotent `MERGE` by composite key |
| **Silver** | Clean views: `silver_exportacao`, `silver_conferencia` | `VIEW` over `lh_comex.dbo.bronze_*` with `try_cast`, left join by name on auxiliary tables and code normalization |
| **Gold** | Star model: `fct_exportacao` + `dim_mes`, `dim_pais`, `dim_produto`, `dim_uf`, `dim_urf`, `dim_via` | `fct_exportacao` incremental `delete+insert` by `ano_mes`; dimensions `table` (full rebuild on every build) |

Reusable incremental-load functions live in the dbt models. The `MERGE` in Bronze guarantees idempotency; the `delete+insert` in Gold guarantees safe reprocessing of the month.

---

## 2. Data source: Comex Stat API (MDIC)

| Attribute | Detail |
|---|---|
| **Endpoint** | `https://api-comexstat.mdic.gov.br/general?language=pt` (POST) and `…/general/dates/updated` (GET) |
| **Parameters** | JSON body: `flow=export`, `monthDetail=true`, `period={from,to}`, `filters=[{filter:chapter, values:[01–24]}]`, `details=[ncm,country,state,via,urf]`, `metrics=[metricFOB,metricKG]` |
| **Pagination** | No pagination — the API returns the whole month in a single response (verified: detail sum = total, ch. 01, Oct/2026) |
| **Scope** | Chapters 01 to 24 of the Harmonized System (HS) |
| **Publication** | Monthly (~day 5–10 of the following month) |
| **Rate limit** | Not documented; `delay` between calls |

The pipeline queries `https://api-comexstat.mdic.gov.br/general/dates/updated` to learn the latest published month before running.

---

## 3. Orchestration: Pipeline `pl_comex_carga`

![Detailed flow of the pl_comex_carga pipeline: parameters, Until loop month by month, API extraction, Bronze MERGE, Silver VIEWs, Gold dbt build](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/orquestracao-pipeline.svg)

The pipeline is **parameter-driven** (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) and walks month by month with an `Until` loop.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `p_mes_inicial` | String (YYYY-MM) | 3 months total (end − 2 months) | Period start (if empty, computes 2 months before the end) |
| `p_mes_final` | String (YYYY-MM) | Month before the current one | Period end (if empty, uses the latest month published by the API) |
| `p_atualizar_capitulos` | Boolean | `false` | If `true`, runs `dbt build capitulos_agro` before extraction |
| `p_auxiliares` | Array | 4 hardcoded tables | Country, State, Via, URF — fixed URLs and mappings in the pipeline |

**How incrementality works:**
- No parameters: loads the **3 latest published months** (default)
- With parameters: loads the exact requested period
- The chapter list comes from the `capitulos_agro` seed (table `dbo.capitulos_agro` in the Warehouse, populated via dbt)
- The 4 auxiliary tables come from the hardcoded `p_auxiliares` array in the pipeline
- Each month is **idempotent**: `MERGE` in Bronze, `DELETE+INSERT` in Gold — re-running does not duplicate

### Automatic scheduling: Pipeline `pl_comex_agenda`

The monthly load is **automatic** — nobody needs to run the pipeline by hand every month. The `pl_comex_agenda` pipeline checks the API and triggers the load only when a new month is published.

**How it works:**
- The agenda queries the Comex Stat API `general/dates/updated` endpoint and compares the latest published month with a marker stored in the Lakehouse (`controle/`).
- If there is a new month, it calls `pl_comex_carga` with the new month's period; if not, it ends without loading anything.
- At the end, `pl_comex_carga` runs dbt, and the semantic model (Direct Lake) already sees the new data — the report updates on its own, with no manual refresh.

**Schedule (dev and production):** days **4, 7 and 10** of each month, at **10:30 (UTC-03:00) Brasília**, monthly recurrence. Three schedules because the portal accepts only one day of the month per schedule. Comex Stat publishes the new month in the first days of the following month (November/2026 was published on 04/12/2026), so the three days cover the usual publication window. Each environment loads the data straight from the API, on its own — data does not flow from dev to production; the deployment pipeline (`pl_deploy_comex`) only moves definitions, not data.

**Email notification:** when a new month is loaded, the pipeline sends an email (Resend, free tier) to `rfstechs.analytics@gmail.com`; if the load fails, it reports the error too. The Resend API key lives in the Variable Library (`vl_comex`, variable `resend_key`) — the real value is set only in the workspace (dev/prod), never in Git.

---

## 4. Transformation with dbt

![dbt — the versioned transformation: what dbt is, the Silver → Gold flow, and why it matters](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/dbt-transformacao.svg)

**dbt (data build tool)** is the tool that transforms the Silver views into the Gold star model. Each model is a SQL file (`SELECT`) versioned in Git; dbt compiles these models, resolves dependencies with `ref()`, and creates the tables and views in the Warehouse. None of the transformation logic hides in the database — everything lives in `models/`, reviewed by pull request.

| Layer | Models | Materialization | Strategy |
|---|---|---|---|
| **Silver** | `silver_exportacao`, `silver_conferencia` | `view` | Clean views over Bronze: `try_cast`, left join by name on the auxiliary tables, code normalization |
| **Gold** | `fct_exportacao` | `table` (incremental) | `delete+insert` by `ano_mes` — the old month is deleted before inserting, so re-running neither duplicates nor leaves stale rows |
| **Gold** | `dim_mes`, `dim_pais`, `dim_produto`, `dim_uf`, `dim_urf`, `dim_via` | `table` (full rebuild) | One row per code, with the most recent month's name (`ROW_NUMBER()`); `no_*_curto` via `CASE` by code |

**Why dbt matters here:**
- **Versioned:** every change to the transformation is a commit and a reviewed PR — the logic does not live loose in the Warehouse.
- **Tested:** **40 tests** (12 singular + 28 generic) run on every build and block bad data before it reaches the report. The singular tests were written before Gold (they failed first, then passed).
- **Idempotent:** `delete+insert` by month and `MERGE` in Bronze make re-running a month safe (see section 8).
- **Lineage:** `ref()` builds the dependency graph — you can see what depends on what without guessing.
- **Seed:** the chapter list (`capitulos_agro`) is a dbt seed, populated by `dbt seed` and read by the pipeline.

The `dbtj_comex` job (one per environment, outside Git) runs dbt reading the environment's branch: feature reads `trabalho`, dev reads `main`, prod reads `release`.

---

## 5. Data model (Gold)

### Fact: `fct_exportacao`

Grain: **month × product × country × state × via × URF**

| Column | Type | Description |
|---|---|---|
| `ano_mes` | `VARCHAR(7)` | YYYY-MM (FK `dim_mes`) |
| `co_ncm` | `VARCHAR(8)` | NCM code (FK `dim_produto`) |
| `co_pais` | `VARCHAR(3)` | Country code (FK `dim_pais`) |
| `co_uf` | `VARCHAR(2)` | State code in the source (FK `dim_uf`) |
| `co_via` | `VARCHAR(2)` | Via code (FK `dim_via`) |
| `co_urf` | `VARCHAR(7)` | URF code (FK `dim_urf`) |
| `valor_fob_usd` | `BIGINT` | FOB value in USD (integer; the API returns no cents) |
| `peso_kg` | `BIGINT` | Net weight in kg |
| `run_id` | `VARCHAR(36)` | Pipeline run that produced the month |

**Composite natural key:** `(ano_mes, co_ncm, co_pais, co_uf, co_via, co_urf)` — the Warehouse does not enforce keys; the tests do the checking.

**Incremental strategy:** `delete+insert` by `ano_mes`
```sql
DELETE FROM gold.fct_exportacao WHERE ano_mes = @mes_atual;
INSERT INTO gold.fct_exportacao (...) SELECT ... FROM silver_exportacao WHERE ano_mes = @mes_atual;
```
> **Why not `MERGE`?** Tests show that `MERGE` on Silver/Gold **does not remove rows deleted at the source**. `DELETE+INSERT` guarantees full month idempotency.

### Dimensions

| Table | Key | Strategy | Main attributes |
|---|---|---|---|
| `dim_mes` | `ano_mes` (YYYY-MM) | `table` (full rebuild) | `dt_mes`, `ano`, `mes`, `trimestre` |
| `dim_pais` | `co_pais` | `table` (full rebuild) | `no_pais` |
| `dim_produto` | `co_ncm` | `table` (full rebuild) | `no_ncm`, `co_capitulo` |
| `dim_uf` | `co_uf` | `table` (full rebuild) | `sg_uf`, `no_uf` |
| `dim_urf` | `co_urf` | `table` (full rebuild) | `no_urf` |
| `dim_via` | `co_via` | `table` (full rebuild) | `no_via` |

> **No surrogate keys:** keys are the source's natural codes. The `ROW_NUMBER()` in dbt only deduplicates names — the most recent month's name wins (implicit SCD1, no history).

---

## 6. Semantic model (Direct Lake) — `sm_comex_directlake`

![Semantic model sm_comex_directlake: fact fct_exportacao in the center, six dimensions around it, reading directly from the Warehouse via Direct Lake](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/modelo-semantico.svg)

The semantic model is Gold's consumption layer: a **Direct Lake star model** over `wh_comex`, without importing data — Power BI reads directly from the Warehouse (OneLake), so the report is always up to date. One model per environment, versioned in Git at `fabric/Environment/sm_comex_directlake.SemanticModel/`.

| Table | Role | Key | Columns |
|---|---|---|---|
| `fct_exportacao` | Fact (2,362,201 rows) | composite (month × product × country × state × via × URF) | `valor_fob_usd`, `peso_kg`, `run_id` |
| `dim_mes` | Time — **date table** | `ano_mes` | `dt_mes`, `ano`, `mes`, `trimestre` |
| `dim_pais` | Country | `co_pais` | `no_pais`, `no_pais_curto` |
| `dim_produto` | Product (NCM) | `co_ncm` | `no_ncm`, `co_capitulo`, `no_ncm_curto` |
| `dim_uf` | Origin state | `co_uf` | `sg_uf`, `no_uf` |
| `dim_urf` | URF (port/border) | `co_urf` | `no_urf`, `no_urf_curto` |
| `dim_via` | Transport via | `co_via` | `no_via` |

**Relationships:** 6, all 1:N and active (dimension → fact). Natural source keys, no surrogate keys. `dim_mes` is marked as a **date table**, which enables YoY via `SAMEPERIODLASTYEAR`.

**Short names:** the `no_*_curto` columns (e.g. "Soja em grão", "EUA", "Porto de Santos") live in dbt Gold and feed the report axes, so labels fit without truncating. They are `CASE` by code, with fallback to the full name.

**Per-environment connection:** the model points to the environment's Warehouse through the `p_workspace_id` and `p_warehouse_id` parameters (in `expressions.tmdl`). Each environment has its own — the deployment pipeline does not remap this source automatically, so the fix is applied via API after deploy.

**DAX measures (23):**

| Group | Measures |
|---|---|
| Value, weight and price | `Valor FOB`, `Peso Total (kg)`, `Preço Médio US$/kg`, `Valor FOB (Bi)`, `Nº de Países`, `Nº de Produtos`, `Dados até` |
| YoY | `Valor FOB Ano Anterior`, `Variação YoY`, `Texto YoY`, `Peso Ano Anterior`, `Variação YoY Peso`, `Texto YoY Peso`, `Preço Médio Ano Anterior`, `Variação YoY Preço Médio`, `Texto YoY Preço Médio` |
| Dynamic highlight | `FOB Melhor Mês`, `Título Mensal`, `Texto Melhor Mês` |
| Decomposition | `Variação FOB YoY (Bi)`, `Variação FOB YoY (Bi) Abs` |
| (not used in the report) | `Texto Subtítulo P1`, `Preço Melhor Ano` |

**Validated totals (same in all three environments):** FOB US$ 691,541,496,949 · weight 1,111,292,243,325 kg · US$ 0.62/kg · 2,362,201 rows · data through 2026-10 · 240 countries · 1,250 products. YoY: 2023 +8%, 2024 −5%, 2025 +4%, 2026 +5% (Jan–Oct 2025).

---

## 7. Report — `rpt_comex`

The report is the project's final product: a **5-page Power BI report (1280×720)**, in green + ice white, with storytelling — each page answers a business question with a direct, descriptive title, and the largest bar in each chart is highlighted (light gray) so the eye goes straight to the point. Versioned in Git at `fabric/relatorio/rpt_comex.Report/`.

**Live report (production):** [rpt_comex in Microsoft Fabric](https://app.fabric.microsoft.com/groups/74d8aee7-a4ca-49c6-aabe-3152227ea6d8/reports/38734e28-5bdc-408b-8ee6-40bbc3bc50cb) — requires access to the `ws_comex_prd` workspace.

**Automated:** the monthly load runs on its own (see section 3) — when a new month is published by the API, the report starts showing it with no manual intervention. The "Data through" card is dynamic and always shows the latest loaded month.

The report UI is in Brazilian Portuguese; the headlines below are translated into English.

**Palette:** background `#F7FAF7` · green `#2D6A4F` · deep green `#1B4332` · highlight (largest bar) `#D9D9D9` · negative `#C0392B` · gold (selected year chip only) `#E9C46A`.

**How to read it:** each page has a year filter at the top (the selected year shows in gold) and a "Data through 2026-11" card. The YoY cards follow the filtered year (red when negative); the page-1 YoY variance chart ignores the filter and shows all years, for comparison. The diverging bars (pages 2 and 3) show gains to the right (green) and losses to the left (red), in US$ billions — with no total bar, because the total would sum only the 10 displayed.

### Page 1 — Result

![Page 1 — Result: KPIs, monthly FOB, YoY variance and drivers](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p1-resultado.png)

**"China leads destinations and soybeans dominate agribusiness exports"** — In 2026, agribusiness has accumulated US$ 691.5 billion in exports, up 5% vs Jan–Oct 2025.

- **KPIs:** FOB Value, Total Weight, Average Price US$/kg and No. of Countries, with each one's YoY just below (red when negative).
- **FOB by month:** line chart with a gray highlight column on the best month — only when a year is filtered; with no filter, there is no column, and the title shows the best year (2023, US$ 145.7 Bi).
- **FOB by year and YoY Variance:** FOB columns by year with the YoY line (8.0% · −5.0% · 4.3% · 5.2%). The largest column is gray. This chart ignores the year filter.
- **Drivers (Top 5):** products and countries by FOB value — they respond to the filtered year and to clicking a month, to see what drove a highlight.

### Page 2 — Products

![Page 2 — Products: Top 10 products and YoY variance by product](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p2-produtos.png)

**"Soybeans lead exports, while coffee and meat gain strength in 2025"** — Soybeans concentrate the largest export value, coffee grows 57% and meat advances 13%, while sugar and soybeans face falling prices.

- **Top 10 products (NCM) by FOB value:** horizontal bars with short names; the largest bar is gray.
- **YoY Variance by product (US$ Bi):** diverging bars — gains to the right (green), losses to the left (red), ordered from largest gain to largest loss. The chart follows the filtered year: filtering 2024, soybeans −10.3 Bi and corn −5.4 Bi drive the drop, and coffee +4.0 Bi offsets part of it.
- **Footer recommendation:** coffee (+57% in 2025) and meat (+13%) drive value — prioritize these products in prospecting; soybeans and sugar got cheaper in the year.

### Page 3 — Countries

![Page 3 — Countries: Top 10 countries and YoY variance by country](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p3-paises.png)

**"China concentrates a third of exports"** — China leads with US$ 233.8 billion in the period — 34% of all value. The top 10 destinations total 57%.

- **Top 10 destination countries by FOB value:** horizontal bars with short names (USA, Netherlands, United Arab Emirates); the largest bar is gray.
- **YoY Variance by country (US$ Bi):** diverging bars. The chart follows the filtered year: filtering 2024, China −11.7 Bi drives the drop, and USA +1.6 Bi and Egypt +1.5 Bi offset part of it.
- **Footer recommendation:** China concentrates 34% of value (US$ 48.9 billion in 2025 alone) — diversify destinations to reduce dependence on a single market.

### Page 4 — Origin and Logistics

![Page 4 — Origin and Logistics: state, transport via and URF](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p4-origem-logistica.png)

**"Santos ships 43% and MT leads origin"** — Almost everything leaves by sea (96%) and through few ports: Santos is 43% of FOB in 2025. MT is the largest origin (US$ 26.1 billion).

- **FOB value by origin state:** Mato Grosso leads (US$ 26.1 billion), followed by SP, MG, PR, RS and GO.
- **FOB value by transport via:** maritime 96% (US$ 138.3 billion); road and air are residual — air, however, has the highest average price (US$ 5.97/kg).
- **FOB value by URF:** Santos 43%, Paranaguá 16%, Rio Grande — concentration in few ports.

### Page 5 — Price and Seasonality

![Page 5 — Price and Seasonality: average price by year and monthly seasonality by year](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p5-preco-sazonalidade.png)

**"2022 had the best average price of the period"** — From US$ 0.75/kg in Jan to US$ 0.53 in Aug 2025: the drop is a mix effect, not a price drop — soybeans, corn and sugar totaled 68% of value.

- **Average price (US$/kg) by year:** vertical columns by year (2022–2026); 2022, the best average price (US$ 0.68/kg), is gray; the others are green.
- **Seasonality — FOB value by month of year:** one line per year (2022–2026), to compare the harvest shape across years. Value labels stay only on the Y axis, to avoid clutter.
- **Reading:** the mid-year average-price drop is a mix effect — when soybeans (cheap, US$ 0.41/kg) dominate shipments, the average price falls even with no drop in product prices.

---

## 8. Quality and resilience

- **Quality as tests:** the 12 singular tests were written **before** Gold (they failed first and passed after) and run in any environment. There are **40 tests** in total: 12 singular + 28 generic (`models/gold/_gold.yml`).
- **Idempotent loads:** re-running the same month does not duplicate data (Bronze `MERGE`, Gold `DELETE+INSERT`).
- **Retry** on the API's REST calls (2 attempts with backoff). Fabric activities (Bronze MERGE, dbt job) have no retry — re-running the month is idempotent and covers the failure.
- **Acceptance evidence (to be recorded with the `dbt test` output):**
  1. **Reprocessing** — re-run an already loaded month without duplicating data (Bronze `MERGE`, Gold `DELETE+INSERT`); coverage: 40 tests (12 singular + 28 generic)
  2. **Edited total** — manually change FOB in the fact: divergence detected by `conferencia_total_bate`
  3. **Recovery** — restore backup `antes-deploy-3` in prd: data intact, equal to dev

### Tests

| Category | Tests | Severity |
|---|---|---|
| **Silver** | `conferencia_total_bate`, `conferencia_sem_buracos`, `exportacao_soma_igual_conferencia`, `exportacao_grao_unico`, `exportacao_metricas_validas`, `exportacao_nome_sem_codigo`, `auxiliar_um_codigo_por_nome`, `urf_codigo_existe` | `error` / `warn` |
| **Gold** | `gold_soma_igual_silver`, `gold_texto_sem_corte`, `gold_mes_desatualizado`, `gold_variacao_mensal` | `error` / `warn` |

---

## 9. Environments and change flow

![Change flow: feature (trabalho branch), pull request, main on GitHub, updateFromGit in dev, deployment with a note via the pipeline to prod. Fixes in production are also born in a branch.](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/ambientes-fluxo.svg)

| Workspace | Git branch | dbt job | Warehouse | Variable Library |
|---|---|---|---|---|
| `ws_comex_feature` | `trabalho` | own (outside Git) | own (outside Git) | `feature` value set |
| `ws_comex_dev` | `main` | own (outside Git) | own (outside Git) | `dev` value set |
| `ws_comex_prd` | — (no Git) | own (outside Git) | own (outside Git) | `prd` value set |

- **Feature:** where each person develops, tied to their own branch (`trabalho`). Nothing goes directly to `main`.
- **Dev:** tied to `main`. Receives what was approved in the pull request via `updateFromGit`.
- **Prod:** **has no Git**. It only receives changes through the **deployment pipeline** `pl_deploy_comex` (dev → prod, in the portal) — by selective deploy and with a **note** (what, why, commit, verification). The pipeline promotes the Lakehouse and the load pipeline; the dbt job and Warehouse are one per environment and are not deployed. Automating this deploy (a button in GitHub Actions) is part of the CD to be implemented (section 11).
- Git stores **definitions** (pipeline, Lakehouse, dbt models, seeds, tests), never the **data**. Each environment fills itself by running its own pipeline.
- Fixed something in production? The fix is also born in a branch, goes through the pull request and dev, and only then reaches prod.

---

## 10. Per-environment parameterization

![Per-environment parameterization: Git stores neutral definitions; feature, dev and prod each receive their own value set in the Variable Library, the dbt job parameters and their own data](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/parametrizacao.svg)

The code is the same in all three environments; what changes is the **configuration**, which never stays hardcoded:

- **Pipeline:** the **Variable Library** (`vl_comex`) has one value set per environment (`feature`, `dev`, `prd`). The active value set is a workspace setting and **does not go into Git**.
- **dbt job:** one `dbtj_comex` per environment (outside Git), reading `main`/`release`/`trabalho` straight from GitHub. The `profiles.yml` is generated at runtime pointing to the environment's `wh_comex` via `vl_comex.wh_endpoint`.
- **Data:** each environment runs its own pipeline and its own dbt build. Data never passes through Git.

### `vl_comex` variables

| Name | Type | Description | Default (invalid on purpose) |
|---|---|---|---|
| `wh_id` | Guid | ID of the environment's `wh_comex` | `00000000-0000-0000-0000-000000000000` |
| `wh_endpoint` | String | SQL endpoint of `wh_comex` | `definir.invalid` |
| `dbtj_id` | Guid | ID of the environment's `dbtj_comex` | `00000000-0000-0000-0000-000000000000` |
| `lh_endpoint_id` | Guid | ID of the `lh_comex` SQL endpoint | `00000000-0000-0000-0000-000000000000` |
| `carga_id` | Guid | ID of the environment's `pl_comex_carga` | `00000000-0000-0000-0000-000000000000` |

> **The default is invalid on purpose:** a workspace with the default value set fails instead of reading/writing wrong. Proven on Nov 26 in trabalho: the dbt job failed (`ItemNotFound`) and the query also failed (`definir.invalid` does not resolve), without changing anything.

---

## 11. CI/CD automation

![CI/CD: the pull request passes validar-pr and the main rule; the deploy button passes prod environment approval, passwordless OIDC login and the deployment pipeline](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/cicd-fluxo.svg)

Automation today has **one gate**: nothing enters `main` without a green check. The second gate — deploy to prod with approval — is designed in the CD section below and **not yet implemented**. Git and the deployment pipeline (section 9) remain the path; GitHub Actions only automates and records that path.

### CI: validation on every pull request (`.github/workflows/validar-pr.yml`)

| Rule | What it checks | Why |
|---|---|---|
| R1 | Secrets in text (password, client secret, token, account key, SAS, private key) | The repository is public |
| R2 | Valid JSON (`.json`, `.pbir`, `.pbism`, `.platform`) | Broken JSON stops Fabric from updating from Git |
| R3 | Zeroed `workspaceId` in pipelines | A hardcoded ID would point prod at dev |
| R4 | GUID only where allowed (justified exceptions in code) | Same risk as R3, in any file |
| R5 | Seeds with parameterized `$(SourceDatabase)` | The real database name never enters the repository |
| R6 | Measure named like a column and `VAR` with a reserved word | Two TMDL errors that already caught us |
| R7 | Tenant ID in the repository | The tenant identifies the account; never enters the public repo |
| R8 | Fabric SQL endpoint in the repository | The endpoint exposes the environment; the connection goes through the Variable Library |
| R9 | `profiles.yml` outside `ci/` | Only the fake CI profile (`ci.invalid`) may exist |
| R10 | Committed environment item (`.Warehouse`, `.DataBuildToolJob`) | One per environment, outside Git |
| **dbt-parse** | `dbt parse --profiles-dir ci` | Reads the project without connecting to the database; same versions as the Fabric dbt job runtime 1.0 |

> R5 is intentionally vague: it was a rule from the previous project.

The workflow runs with read-only permission and **no secrets**, triggers on `pull_request` (never `pull_request_target`) and uses actions pinned by commit SHA. The `main` rule (ruleset) requires a pull request and a green `validar-pr` check, and blocks deletion and force push.

### CD: deploy button — documented design, implementation pending (`.github/workflows/implantar-prod.yml`)

> **Status:** the `implantar-prod.yml` workflow and the `tools/implantar.py` script **do not exist yet** in this repository. The `pl_deploy_comex` deployment pipeline **exists**, and deploying to production today is manual, through it, in the portal (section 9). Below is the design to implement (automating this deploy via GitHub Actions).

1. **Actions → implantar-prod → Run workflow**, with `itens` (`name:Type`), `motivo` and `modo` (`verificar` or `implantar`).
2. The GitHub `prod` environment requires the reviewer's **approval** and only accepts the `release` branch.
3. The job signs into Azure via **OIDC**, with no stored password: Entra trusts the GitHub token for that repository and environment. The app has no client secret or certificate.
4. `tools/implantar.py` (to be implemented) will call the `pl_deploy_comex` pipeline API (Dev to Prod) only for the requested items, with a **note** carrying the reason, the `release` commit, who triggered it and who approved it.

**Two modes:** `verificar` checks login, access, pipeline and items **without deploying**; `implantar` performs the deploy.

**What practice taught us** (and is in the tests or rules):
- The deploy simulation (`validateOnly`) **does not work** on this account: the API answered `InvalidOptions`. That is why the safe mode is `verificar`.
- A role granted only to a **group** did not apply to the service principal: it needed the role directly (Admin on the pipeline, Contributor on the workspaces).
- The federated credential uses GitHub's **immutable** subject format (with the numeric owner and repository IDs), which prevents a recreated repository with the same name from inheriting access.
- The tracking URL the API returns may point to another host; the script tracks by operation ID, and the token only travels to `api.fabric.microsoft.com`.
- Whoever triggers and whoever approves today is the **same person** (solo project). Approval is a confirmation gate, not a second review.
- **Items NOT deployed:** `wh_comex`, `dbtj_comex`, `vl_comex` (one per environment, outside Git), `lh_comex` (born empty when linked to Git).

---

## 12. How to create a new environment

1. **Create the workspace** in the Fabric capacity.
2. **Link to Git** (dev and feature) or **receive via the deployment pipeline** (prod).
3. **Activate the Variable Library value set** for the environment (`feature`, `dev` or `prd`).
4. **Run the `pl_comex_carga` pipeline** with the desired period parameters.
5. **Run the dbt build** in the environment's job.
6. **Check quality** with the 40 tests (`dbt test` in the job).

---

## 13. Security and good practices

- Public repository: **no passwords, tokens, connection strings or real system names**.
- Least privilege: few administrators; each access with an owner and a reason.
- Connection to the Comex Stat API needs no authentication (public).
- Every production deployment has a note and a record in `docs/registro.md` (private repository).
- **Exception approved on Nov 25, 2026** for this repository: files in `fabric/` may contain workspace, item, connection IDs and the Warehouse SQL endpoint. Secrets, tokens, tenant ID, personal emails and real client data **remain forbidden**. Details in `docs/seguranca.md`.

---

## 14. Repository structure

![Repository structure: .github, ci, fabric, macros, models, seeds, tests, tools, docs](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/estrutura-repositorio.svg)

```
comex-agro-fabric-dbt/
├── .github/workflows/       # CI (validar-pr.yml); CD (implantar-prod.yml) — to be implemented
├── ci/                      # Fake profiles.yml for dbt parse
├── fabric/                  # Fabric item definitions (exported via API)
│   ├── Processing/Pipelines/
│   │   └── pl_comex_carga.DataPipeline/
│   ├── Storage/Bronze/
│   │   └── lh_comex.Lakehouse/
│   └── README.md
├── macros/                  # Custom dbt macros
├── models/
│   ├── fontes.yml           # Sources (6 bronze tables)
│   ├── silver/              # Clean views + _silver.yml
│   └── gold/                # Star model + _gold.yml
├── seeds/
│   └── capitulos_agro.csv   # Chapters 01-24 (HS)
├── tests/                   # 12 singular tests (error/warn)
├── tools/
│   ├── validar_repo.py      # Checker R1–R4, R6–R10 (R5 vague)
│   ├── implantar.py         # Deploy via API — to be implemented
│   └── test_validar_repo.py # Checker tests
├── docs/
│   ├── img/                 # README SVG diagrams (incl. modelo-semantico.svg and report screenshots)
│   └── seguranca.md         # GUID exception and secret rules
├── dbt_project.yml
├── LICENSE                  # MIT
├── README.md                # Portuguese version
└── README.en.md             # (README.md — Portuguese version)
```

---

## 15. Execution metrics (FT1 test capacity, Brazil South)

| Step | What is verified |
|---|---|
| Historical load | 58 months (Jan/2022–Oct/2026), 6 source tables → bronze, silver, gold (15 tables in the Warehouse) |
| dbt build (full gold) | 56 nodes (9 models + 1 seed + 6 sources + 40 tests) |
| Tests | 40 (12 singular + 28 generic) |

> Durations and processed rows (e.g. 2.36M rows in the fact) do not yet have a log stored in the repo — they will be recorded on the next run.

> Consumption measured in the **Fabric Capacity Metrics app** (CU consumption, throttling, query duration).

---

## Official documentation

- [Fabric Git integration](https://learn.microsoft.com/fabric/cicd/git-integration/intro-to-git-integration)
- [Deployment pipelines](https://learn.microsoft.com/fabric/cicd/deployment-pipelines/intro-to-deployment-pipelines)
- [Deployment rules](https://learn.microsoft.com/fabric/cicd/deployment-pipelines/create-rules)
- [Variable Libraries](https://learn.microsoft.com/fabric/cicd/variable-library/variable-library-overview)
- [Deploy Stage Content (API)](https://learn.microsoft.com/rest/api/fabric/core/deployment-pipelines/deploy-stage-content)
- [Identity federation for GitHub Actions](https://learn.microsoft.com/entra/workload-id/workload-identity-federation-create-trust) and [immutable subjects](https://learn.microsoft.com/entra/workload-id/workload-identities-github-immutable-subjects)
- [dbt job in Fabric](https://learn.microsoft.com/fabric/data-factory/dbt-job-overview)
- [Medallion architecture](https://learn.microsoft.com/fabric/onelake/onelake-medallion-lakehouse-architecture)
- [Comex Stat API](https://api-comexstat.mdic.gov.br/)

---

## License

MIT — free use for study and portfolio. **Comex Stat API data is public (Secex/MDIC).**

---

## Author

**Roberto Fonseca de Souza** — Data Engineer
- GitHub: [@Robertofsouzas](https://github.com/Robertofsouzas)
- LinkedIn: [roberto-fonseca-de-souza](https://www.linkedin.com/in/roberto-fonseca-de-souza/)
- Studying DP-600 + professional portfolio

---

> **Note:** This repository is the **public version** (portfolio). Deploy records, decisions and execution evidence live in the author's private repository.
