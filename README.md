# comex-agro-fabric-dbt

**Português**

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
| Ambientes | feature, dev e prod com Git, PR e pipeline de implantação | veja seção 6 |
| Automação de CI/CD | Validação automática dos PRs (R1–R4, R6–R10 + dbt parse); deploy com aprovação e OIDC desenhado, implementação pendente (ver §8) | `.github/workflows/`, `tools/` |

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

## 3. Modelo de dados (Gold)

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

## 4. Qualidade e resiliência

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

## 5. Orquestração: Pipeline `pl_comex_carga`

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

---

## 6. Ambientes e fluxo de mudança

![Fluxo de mudança: feature (branch trabalho), pull request, main no GitHub, updateFromGit no dev, implantação com nota no pipeline para prod. Correções em produção voltam a nascer numa branch.](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/ambientes-fluxo.svg)

| Workspace | Branch Git | dbt job | Warehouse | Variable Library |
|---|---|---|---|---|
| `ws_comex_feature` | `trabalho` | próprio (fora do Git) | próprio (fora do Git) | conjunto `feature` |
| `ws_comex_dev` | `main` | próprio (fora do Git) | próprio (fora do Git) | conjunto `dev` |
| `ws_comex_prd` | — (sem Git) | próprio (fora do Git) | próprio (fora do Git) | conjunto `prd` |

- **Feature:** onde cada pessoa desenvolve, ligada a uma branch própria (`trabalho`). Nada vai direto para a `main`.
- **Dev:** ligado à `main`. Recebe o que foi aprovado no pull request via `updateFromGit`.
- **Prod:** **não tem Git**. Só recebe mudanças pelo **pipeline de implantação** — hoje manual, no portal; o pipeline `pl_deploy_comex` ainda não existe e faz parte do CD a implementar (seção 8) — por deploy seletivo e com **nota** (o quê, por quê, commit, verificação).
- O Git guarda **definições** (pipeline, Lakehouse, modelos dbt, seeds, testes), nunca os **dados**. Cada ambiente se enche rodando o próprio pipeline.
- Corrigiu algo em produção? A correção também nasce numa branch, passa pelo pull request e pelo dev, e só então chega ao prod.

---

## 7. Parametrização por ambiente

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

## 8. Automação de CI/CD

![CI/CD: o pull request passa pelo validar-pr e pela regra da main; o botão de deploy passa pela aprovação do ambiente prod, login OIDC sem senha e o pipeline de implantação](https://github.com/Robertofsouzas/comex-agro-fabric-dbt/raw/main/docs/img/cicd-fluxo.svg)

A automação tem hoje **um portão**: nada entra na `main` sem o check verde. O segundo portão — deploy em prod com aprovação — está desenhado na seção CD abaixo e **ainda não implementado**. O Git e o pipeline de implantação (seção 6) continuam sendo o caminho; o GitHub Actions só automatiza e registra esse caminho.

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

> **Status:** o workflow `implantar-prod.yml` e o script `tools/implantar.py` **ainda não existem** neste repositório. O deploy em produção hoje é manual, pelo pipeline de implantação no portal (seção 6). Abaixo está o desenho a implementar.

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

## 9. Como criar um ambiente novo

1. **Criar o workspace** na capacidade do Fabric.
2. **Ligar ao Git** (dev e feature) ou **receber pelo pipeline de implantação** (prod).
3. **Ativar o conjunto de valores** da Variable Library correspondente ao ambiente (`feature`, `dev` ou `prd`).
4. **Rodar o pipeline** `pl_comex_carga` com parâmetros do período desejado.
5. **Rodar o dbt build** no job do ambiente.
6. **Conferir a qualidade** com os 40 testes (`dbt test` no job).

---

## 10. Segurança e boas práticas

- Repositório público: **sem senhas, tokens, connection strings ou nomes de sistemas reais**.
- Privilégio mínimo: poucos administradores; cada acesso com dono e motivo.
- Conexão à API Comex Stat sem autenticação (pública).
- Toda implantação em produção tem nota e registro no `docs/registro.md` (repositório privado).
- **Exceção aprovada em 25/11/2026** para este repositório: arquivos em `fabric/` podem conter IDs de workspace, itens, conexões e endpoint SQL do Warehouse. Segredos, tokens, tenant ID, e-mails pessoais e dados reais de cliente **continuam proibidos**. Detalhes em `docs/seguranca.md`.

---

## 11. Estrutura do repositório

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
│   ├── img/                 # Diagramas SVG do README
│   └── seguranca.md         # Exceção de GUIDs e regras de segredo
├── dbt_project.yml
├── LICENSE                  # MIT
└── README.md                # (README.en.md — a traduzir)
```

---

## 12. Métricas de execução (capacidade de teste FT1, Brazil South)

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
