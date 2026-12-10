# comex-agro-fabric-dbt

**Português** · [English](README.en.md)

Projeto de engenharia de dados no **Microsoft Fabric**, de ponta a ponta: da API **Comex Stat (MDIC)** até um **modelo estrela no Warehouse** transformado por **dbt**, com arquitetura **medalhão** (bronze, silver, gold), três ambientes (**feature, dev, prod**) e promoção controlada por **Git, pull request e pipeline de implantação**. Os dados são públicos (Secex/MDIC).

O pipeline `pl_comex_carga` é **guiado por parâmetros** (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) e percorre mês a mês com um laço `Until`. A lista de capítulos vem do seed `capitulos_agro` (tabela `dbo.capitulos_agro` no Warehouse) e as 4 tabelas auxiliares (país, UF, via, URF) vêm de um array hardcoded no parâmetro `p_auxiliares`. Para carregar um mês novo, basta a API publicar — o pipeline já lida com a incrementalidade sem mexer em código.

## O que está entregue

| Etapa | Entrega | Onde está |
|---|---|---|
| Ingestão e camadas | Bronze (Lakehouse), Silver e **Gold** (modelo em estrela) | `fabric/`, `models/` |
| Qualidade | 40 testes — 12 singulares + 28 genéricos (chaves, reconciliação Silver↔Gold, variação mensal, texto sem corte) | `tests/`, `models/*/_*.yml` |
| Orquestração | Pipeline `pl_comex_carga` com laço `Until` mensal, idempotente, incremental | `fabric/Processing/Pipelines/pl_comex_carga.DataPipeline/` |
| Configuração por ambiente | **Variable Library** `vl_comex` com 5 variáveis e 3 conjuntos (`feature`, `dev`, `prd`), um por ambiente, fora do Git | no Fabric (fora do Git) |
| Transformação | **dbt job** `dbtj_comex` (um por ambiente, fora do Git) lendo `trabalho` (feature), `main` (dev) e `release` (prd) do GitHub | `models/`, `dbt_project.yml` |
| Ambientes | feature, dev e prod com Git, PR e pipeline de implantação | veja seção 9 |
| Modelo semântico | `sm_comex_directlake` (Direct Lake, estrela, 23 medidas DAX), um por ambiente | veja seção 6 |
| Relatório | `rpt_comex` (5 páginas, storytelling, verde + branco gelo) | veja seção 7 |
| Automação de CI/CD | Validação automática dos PRs (R1–R4, R6–R10 + dbt parse); deploy com aprovação e OIDC desenhado, implementação pendente (ver §11) | `.github/workflows/`, `tools/` |

---

## 1. Arquitetura de dados

![Arquitetura medalhão: API Comex Stat, Data Factory (pipeline mensal), Lakehouse Bronze, Warehouse Silver/Gold, dbt job modelo estrela](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/arquitetura-medalhao.svg)

O pipeline `pl_comex_carga` é guiado por parâmetros (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) e percorre mês a mês com um laço `Until`.

| Camada | O que guarda | Como é feita |
|---|---|---|
| **Bronze** | Dados brutos da API (JSON → Delta), particionados por `ano_mes` | `pl_comex_carga` → atividade Copy (REST → Delta) + `MERGE` idempotente por chave composta |
| **Silver** | Views limpas: `silver_exportacao`, `silver_conferencia` | `VIEW` sobre `lh_comex.dbo.bronze_*` com `try_cast`, junção à esquerda por nome nas tabelas auxiliares e normalização de códigos |
| **Gold** | Modelo em estrela: `fct_exportacao` + `dim_mes`, `dim_pais`, `dim_produto`, `dim_uf`, `dim_urf`, `dim_via` | `fct_exportacao` incremental `delete+insert` por `ano_mes`; dimensões `table` (rebuild total a cada build) |

Funções reutilizáveis de carga incremental ficam nos modelos dbt. O `MERGE` no Bronze garante idempotência; o `delete+insert` no Gold garante reprocessamento seguro do mês.

---

## 2. Fonte de dados: API Comex Stat (MDIC)

| Atributo | Detalhe |
|---|---|
| **Endpoint** | `https://api-comexstat.mdic.gov.br/general?language=pt` (POST) e `…/general/dates/updated` (GET) |
| **Parâmetros** | Corpo JSON: `flow=export`, `monthDetail=true`, `period={from,to}`, `filters=[{filter:chapter, values:[01–24]}]`, `details=[ncm,country,state,via,urf]`, `metrics=[metricFOB,metricKG]` |
| **Paginação** | Sem paginação — a API devolve o mês inteiro numa só resposta (verificado: detalhe soma = total, cap. 01, out/2026) |
| **Recorte** | Capítulos 01 a 24 do Sistema Harmonizado (SH) |
| **Publicação** | Mensal (~dia 5–10 do mês seguinte) |
| **Rate limit** | Não documentado; `delay` entre chamadas |

O pipeline consulta `https://api-comexstat.mdic.gov.br/general/dates/updated` para saber o último mês publicado antes de rodar.

---

## 3. Orquestração: Pipeline `pl_comex_carga`

![Fluxo detalhado do pipeline pl_comex_carga: parâmetros, loop Until mês a mês, extração API, Bronze MERGE, Silver VIEWs, Gold dbt build](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/orquestracao-pipeline.svg)

O pipeline é **guiado por parâmetros** (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) e percorre mês a mês com um laço `Until`.

| Parâmetro | Tipo | Default | Descrição |
|---|---|---|---|
| `p_mes_inicial` | String (YYYY-MM) | 3 meses no total (fim − 2 meses) | Início do período (se vazio, calcula 2 meses antes do fim) |
| `p_mes_final` | String (YYYY-MM) | Mês anterior ao atual | Fim do período (se vazio, usa último mês publicado pela API) |
| `p_atualizar_capitulos` | Boolean | `false` | Se `true`, roda `dbt build capitulos_agro` antes da extração |
| `p_auxiliares` | Array | 4 tabelas hardcoded | País, UF, Via, URF — URLs e mapeamentos fixos no pipeline |

**Como funciona a incrementalidade:**
- Sem parâmetros: carrega os **3 últimos meses publicados** (padrão)
- Com parâmetros: carrega o período exato pedido
- A lista de capítulos vem do seed `capitulos_agro` (tabela `dbo.capitulos_agro` no Warehouse, populada via dbt)
- As 4 tabelas auxiliares vêm do array `p_auxiliares` hardcoded no pipeline
- Cada mês é **idempotente**: `MERGE` no Bronze, `DELETE+INSERT` no Gold — re-rodar não duplica

### Agendamento automático: Pipeline `pl_comex_agenda`

A carga mensal é **automática** — ninguém precisa rodar o pipeline à mão todo mês. O pipeline `pl_comex_agenda` verifica a API e dispara a carga só quando há um mês novo publicado.

**Como funciona:**
- O agenda consulta o endpoint `general/dates/updated` da API Comex Stat e compara o último mês publicado com um marcador guardado no Lakehouse (`controle/`).
- Se há um mês novo, ele chama o `pl_comex_carga` com o período do mês novo; se não há, termina sem carregar nada.
- Ao final, o `pl_comex_carga` roda o dbt, e o modelo semântico (Direct Lake) já enxerga os dados novos — o relatório atualiza sozinho, sem refresh manual.

**Agendamento (dev e produção):** dias **4, 7 e 10** de cada mês, às **10:30 (UTC-03:00) Brasília**, recorrência mensal. São três agendamentos porque o portal só aceita um dia do mês por agendamento. O Comex Stat publica o mês novo nos primeiros dias do mês seguinte (novembro/2026 foi publicado em 04/12/2026), por isso os três dias cobrem a janela usual de publicação. Cada ambiente carrega os dados direto da API, sozinho — os dados não passam do dev para a produção; o pipeline de implantação (`pl_deploy_comex`) só move definições, não dados.

**Notificação por e-mail:** quando um mês novo é carregado, o pipeline avisa por e-mail (Resend, plano gratuito) para `rfstechs.analytics@gmail.com`; se a carga falhar, avisa o erro também. A chave da API do Resend fica na Variable Library (`vl_comex`, variável `resend_key`) — o valor real é definido só no workspace (dev/prod), nunca no Git.

---

## 4. Transformação com dbt

![dbt — a transformação versionada: o que é o dbt, o fluxo Silver → Gold e por que ele importa](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/dbt-transformacao.svg)

O **dbt (data build tool)** é a ferramenta que transforma as views Silver no modelo estrela Gold. Cada modelo é um arquivo SQL (`SELECT`) versionado no Git; o dbt compila esses modelos, resolve as dependências com `ref()` e cria as tabelas e views no Warehouse. Nada da lógica de transformação fica escondido no banco — tudo está em `models/`, revisado por pull request.

| Camada | Modelos | Materialização | Estratégia |
|---|---|---|---|
| **Silver** | `silver_exportacao`, `silver_conferencia` | `view` | Views limpas sobre o Bronze: `try_cast`, junção à esquerda por nome nas tabelas auxiliares, normalização de códigos |
| **Gold** | `fct_exportacao` | `table` (incremental) | `delete+insert` por `ano_mes` — o mês antigo é apagado antes de inserir, então re-rodar não duplica e não deixa linha velha |
| **Gold** | `dim_mes`, `dim_pais`, `dim_produto`, `dim_uf`, `dim_urf`, `dim_via` | `table` (rebuild total) | Uma linha por código, com o nome do mês mais recente (`ROW_NUMBER()`); `no_*_curto` via `CASE` por código |

**Por que o dbt importa aqui:**
- **Versionado:** cada mudança na transformação é um commit e um PR revisado — a lógica não vive solta no Warehouse.
- **Testado:** **40 testes** (12 singulares + 28 genéricos) rodam a cada build e barram dado ruim antes de chegar ao relatório. Os testes singulares foram escritos antes do Gold (falharam primeiro e passaram depois).
- **Idempotente:** `delete+insert` por mês e `MERGE` no Bronze garantem que re-rodar um mês é seguro (veja seção 8).
- **Linhagem:** `ref()` monta o grafo de dependências — dá para ver o que depende do quê sem adivinhar.
- **Seed:** a lista de capítulos (`capitulos_agro`) é um seed do dbt, populado por `dbt seed` e lido pelo pipeline.

O job `dbtj_comex` (um por ambiente, fora do Git) executa o dbt lendo a branch do ambiente: feature lê `trabalho`, dev lê `main`, prod lê `release`.

---

## 5. Modelo de dados (Gold)

### Fato: `fct_exportacao`

Granularidade: **mês × produto × país × UF × via × URF**

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano_mes` | `VARCHAR(7)` | AAAA-MM (FK `dim_mes`) |
| `co_ncm` | `VARCHAR(8)` | Código NCM (FK `dim_produto`) |
| `co_pais` | `VARCHAR(3)` | Código do país (FK `dim_pais`) |
| `co_uf` | `VARCHAR(2)` | Código da UF na fonte (FK `dim_uf`) |
| `co_via` | `VARCHAR(2)` | Código da via (FK `dim_via`) |
| `co_urf` | `VARCHAR(7)` | Código da URF (FK `dim_urf`) |
| `valor_fob_usd` | `BIGINT` | Valor FOB em USD (inteiro; a API não devolve centavos) |
| `peso_kg` | `BIGINT` | Peso líquido em kg |
| `run_id` | `VARCHAR(36)` | Execução do pipeline que originou o mês |

**Chave natural composta:** `(ano_mes, co_ncm, co_pais, co_uf, co_via, co_urf)` — o Warehouse não impõe chaves; quem confere são os testes.

**Estratégia incremental:** `delete+insert` por `ano_mes`
```sql
DELETE FROM gold.fct_exportacao WHERE ano_mes = @mes_atual;
INSERT INTO gold.fct_exportacao (...) SELECT ... FROM silver_exportacao WHERE ano_mes = @mes_atual;
```
> **Por que não `MERGE`?** Testes mostram que `MERGE` na Silver/Gold **não remove linhas apagadas na origem**. `DELETE+INSERT` garante idempotência total do mês.

### Dimensões

| Tabela | Chave | Estratégia | Atributos principais |
|---|---|---|---|
| `dim_mes` | `ano_mes` (AAAA-MM) | `table` (rebuild total) | `dt_mes`, `ano`, `mes`, `trimestre` |
| `dim_pais` | `co_pais` | `table` (rebuild total) | `no_pais` |
| `dim_produto` | `co_ncm` | `table` (rebuild total) | `no_ncm`, `co_capitulo` |
| `dim_uf` | `co_uf` | `table` (rebuild total) | `sg_uf`, `no_uf` |
| `dim_urf` | `co_urf` | `table` (rebuild total) | `no_urf` |
| `dim_via` | `co_via` | `table` (rebuild total) | `no_via` |

> **Sem surrogate keys:** as chaves são os códigos naturais da fonte. O `ROW_NUMBER()` no dbt serve só para deduplicar nomes — fica o nome do mês mais recente (SCD1 implícito, sem histórico).

---

## 6. Modelo semântico (Direct Lake) — `sm_comex_directlake`

![Modelo semântico sm_comex_directlake: fato fct_exportacao no centro, seis dimensões ao redor, lendo direto do Warehouse por Direct Lake](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/modelo-semantico.svg)

O modelo semântico é a camada de consumo do Gold: um **modelo estrela em Direct Lake** sobre o `wh_comex`, sem importar dados — o Power BI lê direto do Warehouse (OneLake), então o relatório está sempre atualizado. Um modelo por ambiente, versionado no Git em `fabric/Environment/sm_comex_directlake.SemanticModel/`.

| Tabela | Papel | Chave | Colunas |
|---|---|---|---|
| `fct_exportacao` | Fato (2.362.201 linhas) | composta (mês × produto × país × UF × via × URF) | `valor_fob_usd`, `peso_kg`, `run_id` |
| `dim_mes` | Tempo — **tabela de datas** | `ano_mes` | `dt_mes`, `ano`, `mes`, `trimestre` |
| `dim_pais` | País | `co_pais` | `no_pais`, `no_pais_curto` |
| `dim_produto` | Produto (NCM) | `co_ncm` | `no_ncm`, `co_capitulo`, `no_ncm_curto` |
| `dim_uf` | UF de origem | `co_uf` | `sg_uf`, `no_uf` |
| `dim_urf` | URF (porto/fronteira) | `co_urf` | `no_urf`, `no_urf_curto` |
| `dim_via` | Via de transporte | `co_via` | `no_via` |

**Relacionamentos:** 6, todos 1:N e ativos (dimensão → fato). Chaves naturais da fonte, sem surrogate keys. `dim_mes` está marcada como **tabela de datas**, o que habilita o YoY por `SAMEPERIODLASTYEAR`.

**Nomes curtos:** as colunas `no_*_curto` (ex.: "Soja em grão", "EUA", "Porto de Santos") vivem no dbt Gold e servem aos eixos do relatório, para os rótulos caberem sem truncar. São `CASE` por código, com fallback para o nome completo.

**Conexão por ambiente:** o modelo aponta para o Warehouse do ambiente pelos parâmetros `p_workspace_id` e `p_warehouse_id` (em `expressions.tmdl`). Cada ambiente tem os seus — o pipeline de implantação não remapeia essa fonte automaticamente, então a correção é feita por API após o deploy.

**Medidas DAX (23):**

| Grupo | Medidas |
|---|---|
| Valor, peso e preço | `Valor FOB`, `Peso Total (kg)`, `Preço Médio US$/kg`, `Valor FOB (Bi)`, `Nº de Países`, `Nº de Produtos`, `Dados até` |
| YoY | `Valor FOB Ano Anterior`, `Variação YoY`, `Texto YoY`, `Peso Ano Anterior`, `Variação YoY Peso`, `Texto YoY Peso`, `Preço Médio Ano Anterior`, `Variação YoY Preço Médio`, `Texto YoY Preço Médio` |
| Destaque dinâmico | `FOB Melhor Mês`, `Título Mensal`, `Texto Melhor Mês` |
| Decomposição | `Variação FOB YoY (Bi)`, `Variação FOB YoY (Bi) Abs` |
| (não usadas no relatório) | `Texto Subtítulo P1`, `Preço Melhor Ano` |

**Totais validados (iguais nos três ambientes):** FOB US$ 691.541.496.949 · peso 1.111.292.243.325 kg · US$ 0,62/kg · 2.362.201 linhas · dados até 2026-10 · 240 países · 1.250 produtos. YoY: 2023 +8%, 2024 −5%, 2025 +4%, 2026 +5% (jan–out/2025).

---

## 7. Relatório — `rpt_comex`

O relatório é o produto final do projeto: um **relatório Power BI de 5 páginas (1280×720)**, em verde + branco gelo, com storytelling — cada página responde uma pergunta de negócio com um título descritivo direto, e a maior barra de cada gráfico fica em destaque (cinza claro) para o olho ir direto ao ponto. Versionado no Git em `fabric/relatorio/rpt_comex.Report/`.

**Relatório ao vivo (produção):** [rpt_comex no Microsoft Fabric](https://app.fabric.microsoft.com/groups/74d8aee7-a4ca-49c6-aabe-3152227ea6d8/reports/38734e28-5bdc-408b-8ee6-40bbc3bc50cb) — requer acesso ao workspace `ws_comex_prd`.

**Automatizado:** a carga mensal roda sozinha (ver seção 3) — quando um mês novo é publicado pela API, o relatório passa a mostrá-lo sem intervenção manual. O cartão "Dados até" é dinâmico e sempre mostra o último mês carregado.

**Paleta:** fundo `#F7FAF7` · verde `#2D6A4F` · verde profundo `#1B4332` · destaque (maior barra) `#D9D9D9` · negativo `#C0392B` · dourado (só no chip do ano selecionado) `#E9C46A`.

**Como ler:** cada página tem um filtro de ano no topo (o ano selecionado aparece em dourado) e um cartão "Dados até 2026-11". Os cartões de YoY seguem o ano filtrado (vermelho quando negativo); o gráfico de variação YoY da página 1 ignora o filtro e mostra todos os anos, para comparar. As barras divergentes (páginas 2 e 3) mostram ganhos à direita (verde) e perdas à esquerda (vermelho), em US$ bilhões — sem barra de total, porque o total somaria só os 10 exibidos.

### Página 1 — Resultado

![Página 1 — Resultado: KPIs, FOB mensal, variação YoY e drivers](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p1-resultado.png)

**"China lidera os destinos e a soja em grão domina as exportações do agro"** — Em 2026, o agronegócio acumula US$ 691,5 bilhões em exportações, com crescimento de 5% frente a jan–out/2025.

- **KPIs:** Valor FOB, Peso Total, Preço Médio US$/kg e Nº de Países, com o YoY de cada um logo abaixo (vermelho quando negativo).
- **FOB por mês:** gráfico de linha com uma coluna de destaque cinza no melhor mês — só quando um ano está filtrado; sem filtro, não há coluna, e o título mostra o melhor ano (2023, US$ 145,7 Bi).
- **FOB por ano e Variação YoY:** colunas de FOB por ano com a linha de YoY (8,0% · −5,0% · 4,3% · 5,2%). A maior coluna fica cinza. Este gráfico ignora o filtro de ano.
- **Drivers (Top 5):** produtos e países por valor FOB — respondem ao ano filtrado e ao clique num mês, para ver o que puxou um destaque.

### Página 2 — Produtos

![Página 2 — Produtos: Top 10 produtos e variação YoY por produto](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p2-produtos.png)

**"Soja lidera as exportações, enquanto café e carnes ganham força em 2025"** — Soja concentra o maior valor exportado, café cresce 57% e carnes avançam 13%, enquanto açúcar e soja enfrentam queda de preços.

- **Top 10 produtos (NCM) por valor FOB:** barras horizontais com nomes curtos; a maior barra fica cinza.
- **Variação YoY por produto (US$ Bi):** barras divergentes — ganhos à direita (verde), perdas à esquerda (vermelho), ordenadas do maior ganho à maior perda. O gráfico segue o ano filtrado: filtrando 2024, soja −10,3 Bi e milho −5,4 Bi puxam a queda, e café +4,0 Bi compensa parte.
- **Recomendação no rodapé:** café (+57% em 2025) e carnes (+13%) puxam o valor — priorize esses produtos na prospecção; soja e açúcar baratearam no ano.

### Página 3 — Países

![Página 3 — Países: Top 10 países e variação YoY por país](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p3-paises.png)

**"China concentra um terço das exportações"** — A China lidera com US$ 233,8 bi no período — 34% de todo o valor. Os 10 maiores destinos somam 57% do total.

- **Top 10 países por valor FOB:** barras horizontais com nomes curtos (EUA, Países Baixos, Emirados Árabes); a maior barra fica cinza.
- **Variação YoY por país (US$ Bi):** barras divergentes. O gráfico segue o ano filtrado: filtrando 2024, China −11,7 Bi puxa a queda, e EUA +1,6 Bi e Egito +1,5 Bi compensam parte.
- **Recomendação no rodapé:** a China concentra 34% do valor (US$ 48,9 bi só em 2025) — diversifique destinos para reduzir a dependência de um só mercado.

### Página 4 — Origem e Logística

![Página 4 — Origem e Logística: UF, via de transporte e URF](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p4-origem-logistica.png)

**"Santos embarca 43% e MT lidera a origem"** — Quase tudo sai por mar (96%) e por poucos portos: Santos é 43% do FOB em 2025. MT é a maior origem (US$ 26,1 bi).

- **Valor FOB por UF:** Mato Grosso lidera (US$ 26,1 bi), seguido por SP, MG, PR, RS e GO.
- **Valor FOB por via:** marítima 96% (US$ 138,3 bi); rodoviária e aérea são residuais — a aérea, porém, tem o maior preço médio (US$ 5,97/kg).
- **Valor FOB por URF:** Santos 43%, Paranaguá 16%, Rio Grande — concentração em poucos portos.

### Página 5 — Preço e Sazonalidade

![Página 5 — Preço e Sazonalidade: preço médio por ano e sazonalidade mensal por ano](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/relatorio-p5-preco-sazonalidade.png)

**"2022 teve o melhor preço médio do período"** — De US$ 0,75/kg em jan para US$ 0,53 em ago/2025: a queda é efeito de mix, não de preço — soja, milho e açúcar somaram 68% do valor.

- **Preço médio (US$/kg) por ano:** colunas verticais por ano (2022–2026); 2022, o melhor preço médio (US$ 0,68/kg), fica cinza; os demais, verdes.
- **Sazonalidade — valor FOB por mês do ano:** uma linha por ano (2022–2026), para comparar o formato da safra entre anos. Os rótulos de valores ficam só no eixo Y, para não poluir.
- **Leitura:** a queda do preço médio no meio do ano é efeito de mix — quando a soja (barata, US$ 0,41/kg) domina o embarque, o preço médio cai mesmo sem queda de preço dos produtos.

---

## 8. Qualidade e resiliência

- **Qualidade como teste:** os 12 testes singulares foram escritos **antes** do Gold (falharam primeiro e passaram depois) e rodam em qualquer ambiente. Ao todo são **40 testes**: 12 singulares + 28 genéricos (`models/gold/_gold.yml`).
- **Cargas idempotentes:** rodar de novo o mesmo mês não duplica dados (Bronze `MERGE`, Gold `DELETE+INSERT`).
- **Retry** nas chamadas REST da API (2 tentativas com backoff). As atividades do Fabric (MERGE no Bronze, job dbt) não têm retry — a reexecução do mês é idempotente e cobre a falha.
- **Provas de aceite (a registrar com a saída do `dbt test`):**
  1. **Reprocessamento** — re-rodar mês já carregado sem duplicar dados (Bronze `MERGE`, Gold `DELETE+INSERT`); cobertura: 40 testes (12 singulares + 28 genéricos)
  2. **Total editado** — alterar FOB manualmente no fato: divergência detectada por `conferencia_total_bate`
  3. **Recuperação** — restaurar backup `antes-deploy-3` no prd: dados íntegros, iguais ao dev

### Testes

| Categoria | Testes | Severidade |
|---|---|---|
| **Silver** | `conferencia_total_bate`, `conferencia_sem_buracos`, `exportacao_soma_igual_conferencia`, `exportacao_grao_unico`, `exportacao_metricas_validas`, `exportacao_nome_sem_codigo`, `auxiliar_um_codigo_por_nome`, `urf_codigo_existe` | `error` / `warn` |
| **Gold** | `gold_soma_igual_silver`, `gold_texto_sem_corte`, `gold_mes_desatualizado`, `gold_variacao_mensal` | `error` / `warn` |

---

## 9. Ambientes e fluxo de mudança

![Fluxo de mudança: feature (branch trabalho), pull request, main no GitHub, updateFromGit no dev, implantação com nota no pipeline para prod. Correções em produção voltam a nascer numa branch.](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/ambientes-fluxo.svg)

| Workspace | Branch Git | dbt job | Warehouse | Variable Library |
|---|---|---|---|---|
| `ws_comex_feature` | `trabalho` | próprio (fora do Git) | próprio (fora do Git) | conjunto `feature` |
| `ws_comex_dev` | `main` | próprio (fora do Git) | próprio (fora do Git) | conjunto `dev` |
| `ws_comex_prd` | — (sem Git) | próprio (fora do Git) | próprio (fora do Git) | conjunto `prd` |

- **Feature:** onde cada pessoa desenvolve, ligada a uma branch própria (`trabalho`). Nada vai direto para a `main`.
- **Dev:** ligado à `main`. Recebe o que foi aprovado no pull request via `updateFromGit`.
- **Prod:** **não tem Git**. Só recebe mudanças pelo **pipeline de implantação** `pl_deploy_comex` (dev → prod, no portal) — por deploy seletivo e com **nota** (o quê, por quê, commit, verificação). O pipeline promove Lakehouse e pipeline de carga; dbt job e Warehouse são um por ambiente e não são implantados. A automação desse deploy (botão no GitHub Actions) faz parte do CD a implementar (seção 11).
- O Git guarda **definições** (pipeline, Lakehouse, modelos dbt, seeds, testes), nunca os **dados**. Cada ambiente se enche rodando o próprio pipeline.
- Corrigiu algo em produção? A correção também nasce numa branch, passa pelo pull request e pelo dev, e só então chega ao prod.

---

## 10. Parametrização por ambiente

![Parametrização por ambiente: o Git guarda definições neutras; feature, dev e prod recebem cada um o seu conjunto de valores na Variable Library, os parâmetros do dbt job e os próprios dados](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/parametrizacao.svg)

O código é o mesmo nos três ambientes; o que muda é a **configuração**, que nunca fica fixa no código:

- **Pipeline:** a **Variable Library** (`vl_comex`) tem um conjunto de valores por ambiente (`feature`, `dev`, `prd`). O conjunto ativo é uma configuração do workspace e **não vai no Git**.
- **dbt job:** um `dbtj_comex` por ambiente (fora do Git), lendo `main`/`release`/`trabalho` direto do GitHub. O `profiles.yml` é gerado em runtime apontando para o `wh_comex` do ambiente via `vl_comex.wh_endpoint`.
- **Dados:** cada ambiente roda o próprio pipeline e o próprio dbt build. Os dados nunca passam pelo Git.

### Variáveis da `vl_comex`

| Nome | Tipo | Descrição | Padrão (inválido de propósito) |
|---|---|---|---|
| `wh_id` | Guid | ID do `wh_comex` do ambiente | `00000000-0000-0000-0000-000000000000` |
| `wh_endpoint` | String | Endereço SQL do `wh_comex` | `definir.invalid` |
| `dbtj_id` | Guid | ID do `dbtj_comex` do ambiente | `00000000-0000-0000-0000-000000000000` |
| `lh_endpoint_id` | Guid | ID do endpoint SQL do `lh_comex` | `00000000-0000-0000-0000-000000000000` |
| `carga_id` | Guid | ID do `pl_comex_carga` do ambiente | `00000000-0000-0000-0000-000000000000` |

> **O padrão é inválido de propósito:** um workspace com o conjunto padrão falha em vez de ler/gravar errado. Provado em 26/11 no trabalho: o dbt job falhou (`ItemNotFound`) e a consulta também (`definir.invalid` não resolve), sem mudar nada.

---

## 11. Automação de CI/CD

![CI/CD: o pull request passa pelo validar-pr e pela regra da main; o botão de deploy passa pela aprovação do ambiente prod, login OIDC sem senha e o pipeline de implantação](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/cicd-fluxo.svg)

A automação tem hoje **um portão**: nada entra na `main` sem o check verde. O segundo portão — deploy em prod com aprovação — está desenhado na seção CD abaixo e **ainda não implementado**. O Git e o pipeline de implantação (seção 9) continuam sendo o caminho; o GitHub Actions só automatiza e registra esse caminho.

### CI: validação a cada pull request (`.github/workflows/validar-pr.yml`)

| Regra | O que verifica | Por quê |
|---|---|---|
| R1 | Segredos no texto (senha, client secret, token, chave de conta, SAS, chave privada) | O repositório é público |
| R2 | JSON válido (`.json`, `.pbir`, `.pbism`, `.platform`) | JSON quebrado impede o Fabric de atualizar a partir do Git |
| R3 | `workspaceId` zerado nos pipelines | Um ID fixo apontaria o prod para o dev |
| R4 | GUID só onde é permitido (exceções justificadas no código) | Mesmo risco do R3, em qualquer arquivo |
| R5 | Seeds com `$(SourceDatabase)` parametrizado | O nome real do banco nunca entra no repositório |
| R6 | Medida com nome de coluna e `VAR` com palavra reservada | Dois erros de TMDL que já nos pegaram |
| R7 | ID do tenant no repositório | O tenant identifica a conta; nunca entra no repo público |
| R8 | Endereço SQL do Fabric no repositório | O endpoint expõe o ambiente; a conexão vai pela Variable Library |
| R9 | `profiles.yml` fora de `ci/` | Só o perfil fictício da CI (`ci.invalid`) pode existir |
| R10 | Item de ambiente commitado (`.Warehouse`, `.DataBuildToolJob`) | Um por ambiente, fora do Git |
| **dbt-parse** | `dbt parse --profiles-dir ci` | Lê o projeto sem conectar no banco; mesmas versões do runtime 1.0 do dbt job no Fabric |

> R5 ficou vago de propósito: era uma regra do projeto anterior.

O workflow roda com permissão só de leitura e **sem nenhum segredo**, dispara em `pull_request` (nunca `pull_request_target`) e usa ações fixadas por SHA de commit. A regra da `main` (ruleset) exige pull request e o check `validar-pr` verde, e bloqueia exclusão e force push.

### CD: botão de deploy — desenho documentado, implementação pendente (`.github/workflows/implantar-prod.yml`)

> **Status:** o workflow `implantar-prod.yml` e o script `tools/implantar.py` **ainda não existem** neste repositório. O pipeline de implantação `pl_deploy_comex` **existe** e o deploy em produção hoje é manual, por ele, no portal (seção 9). Abaixo está o desenho a implementar (automatizar esse deploy pelo GitHub Actions).

1. **Actions → implantar-prod → Run workflow**, com `itens` (`nome:Tipo`), `motivo` e `modo` (`verificar` ou `implantar`).
2. O ambiente `prod` do GitHub exige a **aprovação** do revisor e só aceita a branch `release`.
3. O job entra no Azure por **OIDC**, sem senha guardada: o Entra confia no token do GitHub daquele repositório e ambiente. O app não tem client secret nem certificado.
4. `tools/implantar.py` (a implementar) chamará a API do pipeline `pl_deploy_comex` (Dev para Prod) só para os itens pedidos, com uma **nota** que traz o motivo, o commit da `release`, quem disparou e quem aprovou.

**Dois modos:** `verificar` confere login, acesso, pipeline e itens **sem implantar**; `implantar` faz o deploy.

**O que a prática ensinou** (e está nos testes ou nas regras):
- A simulação (`validateOnly`) do deploy **não funciona** nesta conta: a API respondeu `InvalidOptions`. Por isso o modo seguro é `verificar`.
- Papel dado só a um **grupo** não valia para a entidade de serviço: ela precisou do papel direto (Admin no pipeline, Contributor nos workspaces).
- A credencial federada usa o formato **imutável** do subject do GitHub (com os IDs numéricos do dono e do repositório), que evita que um repositório recriado com o mesmo nome herde o acesso.
- O endereço de acompanhamento que a API devolve pode apontar para outro host; o script acompanha pelo ID da operação, e o token só viaja para `api.fabric.microsoft.com`.
- Quem dispara e quem aprova hoje é a **mesma pessoa** (projeto solo). A aprovação é um portão de confirmação, não uma segunda revisão.
- **Itens NÃO implantados:** `wh_comex`, `dbtj_comex`, `vl_comex` (um por ambiente, fora do Git), `lh_comex` (nasce vazio ao ligar ao Git).

---

## 12. Como criar um ambiente novo

1. **Criar o workspace** na capacidade do Fabric.
2. **Ligar ao Git** (dev e feature) ou **receber pelo pipeline de implantação** (prod).
3. **Ativar o conjunto de valores** da Variable Library correspondente ao ambiente (`feature`, `dev` ou `prd`).
4. **Rodar o pipeline** `pl_comex_carga` com parâmetros do período desejado.
5. **Rodar o dbt build** no job do ambiente.
6. **Conferir a qualidade** com os 40 testes (`dbt test` no job).

---

## 13. Segurança e boas práticas

- Repositório público: **sem senhas, tokens, connection strings ou nomes de sistemas reais**.
- Privilégio mínimo: poucos administradores; cada acesso com dono e motivo.
- Conexão à API Comex Stat sem autenticação (pública).
- Toda implantação em produção tem nota e registro no `docs/registro.md` (repositório privado).
- **Exceção aprovada em 25/11/2026** para este repositório: arquivos em `fabric/` podem conter IDs de workspace, itens, conexões e endpoint SQL do Warehouse. Segredos, tokens, tenant ID, e-mails pessoais e dados reais de cliente **continuam proibidos**. Detalhes em `docs/seguranca.md`.

---

## 14. Estrutura do repositório

![Estrutura do repositório: .github, ci, fabric, macros, models, seeds, tests, tools, docs](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/estrutura-repositorio.svg)

```
comex-agro-fabric-dbt/
├── .github/workflows/       # CI (validar-pr.yml); CD (implantar-prod.yml) — a implementar
├── ci/                      # profiles.yml fictício para dbt parse
├── fabric/                  # Definições de itens Fabric (exportadas pela API)
│   ├── Processing/Pipelines/
│   │   └── pl_comex_carga.DataPipeline/
│   ├── Storage/Bronze/
│   │   └── lh_comex.Lakehouse/
│   └── README.md
├── macros/                  # Macros dbt customizadas
├── models/
│   ├── fontes.yml           # Sources (6 tabelas bronze)
│   ├── silver/              # Views limpas + _silver.yml
│   └── gold/                # Modelo estrela + _gold.yml
├── seeds/
│   └── capitulos_agro.csv   # Capítulos 01-24 (SH)
├── tests/                   # 12 testes singulares (error/warn)
├── tools/
│   ├── validar_repo.py      # Verificador R1–R4, R6–R10 (R5 vago)
│   ├── implantar.py         # Deploy via API — a implementar
│   └── test_validar_repo.py # Testes do verificador
├── docs/
│   ├── img/                 # Diagramas SVG do README (incl. modelo-semantico.svg e prints do relatório)
│   └── seguranca.md         # Exceção de GUIDs e regras de segredo
├── dbt_project.yml
├── LICENSE                  # MIT
├── README.md                # (README.en.md — English version)
└── README.en.md             # English version
```

---

## 15. Métricas de execução (capacidade de teste FT1, Brazil South)

| Etapa | O que está verificado |
|---|---|
| Carga histórica | 58 meses (jan/2022–out/2026), 6 tabelas fonte → bronze, silver, gold (15 tabelas no Warehouse) |
| dbt build (gold completo) | 56 nós (9 models + 1 seed + 6 sources + 40 testes) |
| Testes | 40 (12 singulares + 28 genéricos) |

> Durações e linhas processadas (ex.: 2,36M linhas no fato) ainda não têm log guardado no repo — serão registradas na próxima execução.

> Consumo medido no **Fabric Capacity Metrics app** (CU consumption, throttling, query duration).

---

## Documentação oficial

- [Integração Git do Fabric](https://learn.microsoft.com/fabric/cicd/git-integration/intro-to-git-integration)
- [Pipelines de implantação](https://learn.microsoft.com/fabric/cicd/deployment-pipelines/intro-to-deployment-pipelines)
- [Regras de implantação](https://learn.microsoft.com/fabric/cicd/deployment-pipelines/create-rules)
- [Variable Libraries](https://learn.microsoft.com/fabric/cicd/variable-library/variable-library-overview)
- [Deploy Stage Content (API)](https://learn.microsoft.com/rest/api/fabric/core/deployment-pipelines/deploy-stage-content)
- [Federação de identidade para GitHub Actions](https://learn.microsoft.com/entra/workload-id/workload-identity-federation-create-trust) e [subjects imutáveis](https://learn.microsoft.com/entra/workload-id/workload-identities-github-immutable-subjects)
- [dbt job no Fabric](https://learn.microsoft.com/fabric/data-factory/dbt-job-overview)
- [Arquitetura medalhão](https://learn.microsoft.com/fabric/onelake/onelake-medallion-lakehouse-architecture)
- [API Comex Stat](https://api-comexstat.mdic.gov.br/)

---

## Licença

MIT — uso livre para estudo e portfólio. **Dados da API Comex Stat são públicos (Secex/MDIC).**

---

## Autor

**Roberto Fonseca de Souza** — Engenheiro de Dados
- GitHub: [@Robertofsouzas](https://github.com/Robertofsouzas)
- LinkedIn: [roberto-fonseca-de-souza](https://www.linkedin.com/in/roberto-fonseca-de-souza/)
- Estudo DP-600 + portfólio profissional

---

> **Nota:** Este repositório é a **versão pública** (portfólio). Registros de deploy, decisões e evidências de execução ficam no repositório privado do autor.
