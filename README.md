# comex-agro-fabric-dbt

**Português** · [English](README.en.md)

Projeto de engenharia de dados no **Microsoft Fabric**, de ponta a ponta: da API **Comex Stat (MDIC)** até um **modelo estrela no Warehouse** transformado por **dbt**, com arquitetura **medalhão** (bronze, silver, gold), três ambientes (**feature, dev, prod**) e promoção controlada por **Git, pull request e pipeline de implantação**. Os dados são públicos (Secex/MDIC).

O pipeline `pl_comex_carga` é **guiado por parâmetros** (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) e percorre mês a mês com um laço `Until`. A lista de capítulos vem do seed `capitulos_agro` (tabela `dbo.capitulos_agro` no Warehouse) e as 4 tabelas auxiliares (país, UF, via, URF) vêm de um array hardcoded no parâmetro `p_auxiliares`. Para carregar um mês novo, basta a API publicar — o pipeline já lida com a incrementalidade sem mexer em código.

## O que está entregue

| Etapa | Entrega | Onde está |
|---|---|---|
| Ingestão e camadas | Bronze (Lakehouse), Silver e **Gold** (modelo em estrela) | `fabric/`, `models/` |
| Qualidade | 12 testes singulares (chaves, reconciliação Silver↔Gold, variação mensal, texto sem corte) | `tests/`, `models/*/_*.yml` |
| Orquestração | Pipeline `pl_comex_carga` com laço `Until` mensal, idempotente, incremental | `fabric/DataPipeline/pl_comex_carga/` |
| Configuração por ambiente | **Variable Library** `vl_comex` com 5 variáveis e 3 conjuntos (`feature`, `dev`, `prd`) | `fabric/VariableLibrary/vl_comex/` |
| Transformação | **dbt job** `dbtj_comex` (um por ambiente, fora do Git) lendo `main`/`release` do GitHub | `models/`, `dbt_project.yml` |
| Ambientes | feature, dev e prod com Git, PR e pipeline de implantação | veja seção 6 |
| Automação de CI/CD | Validação automática dos PRs (R1–R6 + dbt parse) e deploy com aprovação, OIDC, sem segredo | `.github/workflows/`, `tools/` |

---

## 1. Arquitetura de dados

```mermaid
flowchart LR
    API[API Comex Stat] --> DF[Data Factory<br/>Pipeline pl_comex_carga]
    DF --> LH[Lakehouse lh_comex<br/>Bronze: JSON → Delta]
    LH --> WH[Warehouse wh_comex<br/>Silver: Views limpas]
    WH --> DBT[dbt job dbtj_comex<br/>Gold: Modelo estrela]
    DBT --> WH
```

O pipeline `pl_comex_carga` é guiado por parâmetros (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) e percorre mês a mês com um laço `Until`.

| Camada | O que guarda | Como é feita |
|---|---|---|
| **Bronze** | Dados brutos da API (JSON → Delta), particionados por `ano_mes` | `pl_comex_carga` → atividade Copy (REST → Delta) + `MERGE` idempotente por chave composta |
| **Silver** | Views limpas: `silver_exportacao`, `silver_conferencia` | `VIEW` sobre `lh_comex.dbo.bronze_*` com `CAST`, `TRIM`, `NULLIF`, normalização de códigos |
| **Gold** | Modelo em estrela: `fct_exportacao` + `dim_mes`, `dim_pais`, `dim_produto`, `dim_uf`, `dim_urf`, `dim_via` | dbt models incrementais `delete+insert` por `mes_id` |

Funções reutilizáveis de carga incremental ficam nos modelos dbt. O `MERGE` no Bronze garante idempotência; o `delete+insert` no Gold garante reprocessamento seguro do mês.

---

## 2. Fonte de dados: API Comex Stat (MDIC)

| Atributo | Detalhe |
|---|---|
| **Endpoint** | `https://api-comexstat.mdic.gov.br/general/data` |
| **Parâmetros** | `year`, `month`, `flow=export`, `details=country,state,via,urf,ncm` |
| **Paginação** | `limit=10000`, `offset` |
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
| `mes_id` | `INT` | YYYYMM (FK `dim_mes`) |
| `produto_id` | `INT` | FK `dim_produto` |
| `pais_id` | `INT` | FK `dim_pais` |
| `uf_id` | `INT` | FK `dim_uf` |
| `via_id` | `INT` | FK `dim_via` |
| `urf_id` | `INT` | FK `dim_urf` |
| `valor_fob_usd` | `DECIMAL(18,2)` | Valor FOB em USD |
| `peso_kg` | `BIGINT` | Peso líquido em kg |

**Chave primária composta:** `(mes_id, produto_id, pais_id, uf_id, via_id, urf_id)`

**Estratégia incremental:** `delete+insert` por `mes_id`
```sql
DELETE FROM gold.fct_exportacao WHERE mes_id = @mes_atual;
INSERT INTO gold.fct_exportacao (...) SELECT ... FROM silver_exportacao WHERE ano_mes = @mes_atual;
```
> **Por que não `MERGE`?** Testes mostram que `MERGE` na Silver/Gold **não remove linhas apagadas na origem**. `DELETE+INSERT` garante idempotência total do mês.

### Dimensões

| Tabela | Chave | Estratégia | Atributos principais |
|---|---|---|---|
| `dim_mes` | `mes_id` (YYYYMM) | `delete+insert` | `ano`, `mes`, `ano_mes`, `trimestre` |
| `dim_pais` | `pais_id` (surrogate) | `delete+insert` | `codigo_pais`, `nome_pais`, `bloco_economico` |
| `dim_produto` | `produto_id` (surrogate) | `delete+insert` | `capitulo`, `codigo_produto`, `nome_produto` |
| `dim_uf` | `uf_id` (surrogate) | `delete+insert` | `sigla_uf`, `nome_uf`, `regiao` |
| `dim_urf` | `urf_id` (surrogate) | `delete+insert` | `codigo_urf`, `nome_urf`, `uf_id` (FK) |
| `dim_via` | `via_id` (surrogate) | `delete+insert` | `codigo_via`, `nome_via` |

> **Surrogate keys:** `ROW_NUMBER() OVER (ORDER BY codigo)` no dbt — estáveis enquanto códigos MDIC não mudam.

---

## 4. Qualidade e resiliência

- **Qualidade como teste:** os 12 testes singulares foram escritos **antes** do Gold (falharam primeiro e passaram depois) e rodam em qualquer ambiente.
- **Cargas idempotentes:** rodar de novo o mesmo mês não duplica dados (Bronze `MERGE`, Gold `DELETE+INSERT`).
- **Retry** nas atividades que dependem de rede (API, Fabric) e `batchCount` para não estourar sessões.
- **Provas de aceite (B3):**
  1. **Reprocessamento** — re-rodar mês já carregado: 14/14 testes passam
  2. **Total editado** — alterar FOB manualmente no fato: 16/16 detectam divergência
  3. **Recuperação** — restaurar backup `antes-deploy-3` no prd: dados íntegros, iguais ao dev

### Testes

| Categoria | Testes | Severidade |
|---|---|---|
| **Silver** | `conferencia_total_bate`, `conferencia_sem_buracos`, `exportacao_soma_igual_conferencia`, `exportacao_grao_unico`, `exportacao_metricas_validas`, `exportacao_nome_sem_codigo`, `auxiliar_um_codigo_por_nome`, `urf_codigo_existe` | `error` / `warn` |
| **Gold** | `gold_soma_igual_silver`, `gold_texto_sem_corte`, `gold_mes_desatualizado`, `gold_variacao_mensal` | `error` / `warn` |

---

## 5. Orquestração: Pipeline `pl_comex_carga`

```mermaid
flowchart TD
    Start[Início] --> Params[Parâmetros: p_mes_inicial, p_mes_final, p_atualizar_capitulos]
    Params --> Valid{Período válido?}
    Valid -->|Não| Fail[Falha: período inválido]
    Valid -->|Sim| Capitulos[Se p_atualizar_capitulos: dbt build capitulos_agro]
    Capitulos --> Lista[Lookup: SELECT capitulo FROM dbo.capitulos_agro]
    Lista --> UltimoMes[Consulta API: último mês publicado]
    UltimoMes --> DefFim[define v_fim = p_mes_final OU último publicado]
    DefFim --> DefIni[define v_ini = p_mes_inicial OU 2 meses antes do fim]
    DefIni --> DefTotal[define v_n = qtd meses]
    DefTotal --> Zero[zera contador v_i = 0]
    Zero --> Loop{Until: v_i < v_n E sem erro}
    Loop -->|Sim| Mes[define v_mes = v_ini + v_i meses]
    Mes --> Extrai[POST API Comex Stat: mês + capítulos]
    Extrai --> SalvaJson[Guarda JSON bruto em Files/raw/AAAA/MM/]
    SalvaJson --> Bronze[Copy JSON → dbo.bronze_exportacao<br/>MERGE idempotente]
    Bronze --> Vazio{Linhas > 0?}
    Vazio -->|Não| FailMes[Falha: mês vazio]
    Vazio -->|Sim| TotalApi[POST API: total do mês]
    TotalApi --> TotalJson[Guarda total em Files/raw/AAAA/MM/]
    TotalJson --> TotalBronze[Copy → dbo.bronze_totais]
    TotalBronze --> Pausa[Wait 10s]
    Pausa --> Avanca[v_i = v_i + 1]
    Avanca --> Loop
    Loop -->|Não| Incompleto{v_i < v_n?}
    Incompleto -->|Sim| FailIncompleto[Falha: carga incompleta]
    Incompleto -->|Não| Aux[ForEach p_auxiliares: 4 tabelas auxiliares]
    Aux --> Endpoint[Refresh SQL Endpoint lh_comex]
    Endpoint --> FalhaEnd{Falhas no endpoint?}
    FalhaEnd -->|Sim| FailEndpoint
    FalhaEnd -->|Não| DBT[dbt build projeto completo]
    DBT --> Fim[Fim]
```

O pipeline é **guiado por parâmetros** (`p_mes_inicial`, `p_mes_final`, `p_atualizar_capitulos`) e percorre mês a mês com um laço `Until`.

| Parâmetro | Tipo | Default | Descrição |
|---|---|---|---|
| `p_mes_inicial` | String (YYYY-MM) | 3 meses atrás | Início do período (se vazio, calcula 2 meses antes do fim) |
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

```mermaid
flowchart LR
    Feature[ws_comex_feature<br/>branch trabalho] --> PR[Pull Request]
    PR --> Main[GitHub main]
    Main --> Dev[ws_comex_dev<br/>updateFromGit]
    Dev --> Deploy[Pipeline implantação<br/>pl_deploy_comex]
    Deploy --> Prod[ws_comex_prd<br/>sem Git]
    Prod -.-> Fix[Correção nasce em branch] -.-> PR
```

| Workspace | Branch Git | dbt job | Warehouse | Variable Library |
|---|---|---|---|---|
| `ws_comex_feature` | `trabalho` | próprio (fora do Git) | próprio (fora do Git) | conjunto `feature` |
| `ws_comex_dev` | `main` | próprio (fora do Git) | próprio (fora do Git) | conjunto `dev` |
| `ws_comex_prd` | — (sem Git) | próprio (fora do Git) | próprio (fora do Git) | conjunto `prd` |

- **Feature:** onde cada pessoa desenvolve, ligada a uma branch própria (`trabalho`). Nada vai direto para a `main`.
- **Dev:** ligado à `main`. Recebe o que foi aprovado no pull request via `updateFromGit`.
- **Prod:** **não tem Git**. Só recebe mudanças pelo **pipeline de implantação** (`pl_deploy_comex`), por deploy seletivo e com **nota** (o quê, por quê, commit, verificação).
- O Git guarda **definições** (pipeline, Lakehouse, modelos dbt, seeds, testes), nunca os **dados**. Cada ambiente se enche rodando o próprio pipeline.
- Corrigiu algo em produção? A correção também nasce numa branch, passa pelo pull request e pelo dev, e só então chega ao prod.

---

## 7. Parametrização por ambiente

```mermaid
flowchart LR
    Git[Git: definições neutras] --> VL[Variable Library vl_comex<br/>conjuntos: feature, dev, prd]
    Git --> DBT[dbt job: um por ambiente<br/>lê main/release/trabalho]
    Git --> Dados[Dados: cada ambiente<br/>roda próprio pipeline + dbt]
    VL --> Pipeline[Pipeline usa vl_comex.*]
    DBT --> Perfil[profiles.yml aponta<br/>para wh_comex do ambiente]
```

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

```mermaid
flowchart LR
    PR[Pull Request] --> CI[validar-pr.yml<br/>R1-R6 + dbt-parse]
    CI --> Green{Check verde?}
    Green -->|Sim| Main[main branch]
    Green -->|Não| Fix[Corrige e repete]
    Main --> Release[release branch]
    Release --> CD[implantar-prod.yml<br/>workflow_dispatch]
    CD --> Approve[Aprovação manual<br/>ambiente prod]
    Approve --> OIDC[Login OIDC<br/>sem segredo]
    OIDC --> Deploy[tools/implantar.py<br/>Deploy Stage Content API]
    Deploy --> Prod[ws_comex_prd<br/>pipeline pl_deploy_comex]
```

A automação tem **dois portões**: nada entra na `main` sem o check verde, e nada chega ao prod sem aprovação. O Git e o pipeline de implantação (seção 6) continuam sendo o caminho; o GitHub Actions só automatiza e registra esse caminho.

### CI: validação a cada pull request (`.github/workflows/validar-pr.yml`)

| Regra | O que verifica | Por quê |
|---|---|---|
| R1 | Segredos no texto (senha, client secret, token, chave de conta, SAS, chave privada) | O repositório é público |
| R2 | JSON válido (`.json`, `.pbir`, `.pbism`, `.platform`) | JSON quebrado impede o Fabric de atualizar a partir do Git |
| R3 | `workspaceId` zerado nos pipelines | Um ID fixo apontaria o prod para o dev |
| R4 | GUID só onde é permitido (exceções justificadas no código) | Mesmo risco do R3, em qualquer arquivo |
| R5 | Seeds com `$(SourceDatabase)` parametrizado | O nome real do banco nunca entra no repositório |
| R6 | Medida com nome de coluna e `VAR` com palavra reservada | Dois erros de TMDL que já nos pegaram |
| **dbt-parse** | `dbt parse --profiles-dir ci` | Lê o projeto sem conectar no banco; mesmas versões do runtime 1.0 do dbt job no Fabric |

O workflow roda com permissão só de leitura e **sem nenhum segredo**, dispara em `pull_request` (nunca `pull_request_target`) e usa ações fixadas por SHA de commit. A regra da `main` (ruleset) exige pull request e o check `validar-pr` verde, e bloqueia exclusão e force push.

### CD: botão de deploy (`.github/workflows/implantar-prod.yml`)

1. **Actions → implantar-prod → Run workflow**, com `itens` (`nome:Tipo`), `motivo` e `modo` (`verificar` ou `implantar`).
2. O ambiente `prod` do GitHub exige a **aprovação** do revisor e só aceita a branch `release`.
3. O job entra no Azure por **OIDC**, sem senha guardada: o Entra confia no token do GitHub daquele repositório e ambiente. O app não tem client secret nem certificado.
4. `tools/implantar.py` chama a API do pipeline `pl_deploy_comex` (Dev para Prod) só para os itens pedidos, com uma **nota** que traz o motivo, o commit da `release`, quem disparou e quem aprovou.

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
6. **Conferir a qualidade** com os 12 testes (`dbt test` no job).

---

## 10. Segurança e boas práticas

- Repositório público: **sem senhas, tokens, connection strings ou nomes de sistemas reais**.
- Privilégio mínimo: poucos administradores; cada acesso com dono e motivo.
- Conexão à API Comex Stat sem autenticação (pública).
- Toda implantação em produção tem nota e registro no `docs/registro.md` (repositório privado).
- **Exceção aprovada em 25/11/2026** para este repositório: arquivos em `fabric/` podem conter IDs de workspace, itens, conexões e endpoint SQL do Warehouse. Segredos, tokens, tenant ID, e-mails pessoais e dados reais de cliente **continuam proibidos**.

---

## 11. Estrutura do repositório

```mermaid
flowchart TD
    Root[comex-agro-fabric-dbt] --> GH[.github/workflows<br/>CI + CD]
    Root --> CI_DIR[ci/<br/>profiles.yml dummy]
    Root --> Fabric[fabric/<br/>itens Fabric]
    Fabric --> DP[DataPipeline/pl_comex_carga]
    Fabric --> VL[VariableLibrary/vl_comex]
    Fabric --> LH[Lakehouse/lh_comex]
    Root --> Macros[macros/<br/>dbt custom]
    Root --> Models[models/]
    Models --> Fontes[fontes.yml]
    Models --> Silver[silver/ + _silver.yml]
    Models --> Gold[gold/ + _gold.yml]
    Root --> Seeds[seeds/<br/>capitulos_agro.csv]
    Root --> Tests[tests/<br/>12 testes]
    Root --> Tools[tools/<br/>validar, implantar, tests]
    Root --> DBT[dbt_project.yml]
    Root --> Readmes[README.md + .en.md]
```

```
comex-agro-fabric-dbt/
├── .github/workflows/       # CI (validar-pr.yml) + CD (implantar-prod.yml)
├── ci/                      # profiles.yml dummy para dbt parse
├── fabric/                  # Definições de itens Fabric (exportadas pela API)
│   ├── DataPipeline/
│   │   └── pl_comex_carga/
│   ├── VariableLibrary/
│   │   └── vl_comex/
│   └── Lakehouse/
│       └── lh_comex/
├── macros/                  # Macros dbt customizadas
├── models/
│   ├── fontes.yml           # Sources (bronze)
│   ├── silver/              # Views limpas + _silver.yml
│   └── gold/                # Modelo estrela + _gold.yml
├── seeds/
│   └── capitulos_agro.csv   # Capítulos 01-24 (SH)
├── tests/                   # 12 testes singulares (error/warn)
├── tools/
│   ├── validar_repo.py      # Verificador R1-R6
│   ├── implantar.py         # Deploy via API
│   └── test_*.py            # Testes das ferramentas
├── dbt_project.yml
├── README.md
└── README.en.md
```

---

## 12. Métricas de execução (capacidade de teste FT1, Brazil South)

| Etapa | Duração | Linhas processadas |
|---|---|---|
| Carga histórica (58 meses, jan/2022–out/2026) | ~1h45 | 13 tabelas fonte → 4 camadas |
| dbt build (gold completo) | ~3 min 30s | 2.36M linhas no fato, 50 nós |
| Testes (12) | < 30s | — |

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

**Roberto Ferreira de Souza** — Engenheiro de Dados
- GitHub: [@Robertofsouzas](https://github.com/Robertofsouzas)
- LinkedIn: [robertofsouzas](https://linkedin.com/in/robertofsouzas)
- Estudo DP-600 + portfólio profissional

---

> **Nota:** Este repositório é a **versão pública** (portfólio). O desenvolvimento completo, com decisões, deploys, evidências e registro de execução, fica no repositório privado do autor.
