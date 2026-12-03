# Comércio Exterior do Agro no Microsoft Fabric com dbt

![Status](https://img.shields.io/badge/status-concluído-green)
![DP-600](https://img.shields.io/badge/DP--600-estudo-blue)
![Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Data%20Engineering-orange)
![dbt](https://img.shields.io/badge/dbt-1.10%2B-purple)

Projeto de engenharia de dados **portfólio + estudo DP-600**: ingestão da API **Comex Stat (MDIC)** → **Microsoft Fabric** (Lakehouse + Warehouse) → **dbt** para modelo estrela (silver/gold), com CI/CD via GitHub Actions e *deployment pipelines* do Fabric.

---

## Pergunta de negócio

> **Para onde, de quais estados e por quais vias e portos sai o agro brasileiro, e como isso muda no tempo?**

Recorte: **capítulos 01 a 24 do Sistema Harmonizado** (produtos agropecuários — madeira, celulose, algodão etc. ficam fora).

---

## Arquitetura

```
┌─────────────┐     ┌──────────────────┐     ┌─────────────┐     ┌──────────────┐
│  API Comex  │────▶│  Data Factory    │────▶│  Lakehouse  │────▶│  Warehouse   │
│   Stat      │     │  (pipeline mensal)│     │  (bronze)   │     │  (silver/    │
└─────────────┘     └──────────────────┘     └─────────────┘     │   gold)      │
                                                               └──────┬───────┘
                                                                      │
                                                                      ▼
                                                            ┌─────────────────┐
                                                            │   dbt job       │
                                                            │ (modelo estrela)│
                                                            └─────────────────┘
```

### Camadas

| Camada | Tecnologia | Descrição |
|--------|------------|-----------|
| **Bronze** | Lakehouse (`lh_comex`) | Dados brutos da API (JSON → Delta), particionados por mês |
| **Silver** | Warehouse (`wh_comex`, schema `silver`) | Views limpas: `silver_exportacao`, `silver_conferencia` |
| **Gold** | Warehouse (`wh_comex`, schema `gold`) | Modelo estrela: 1 fato (`fct_exportacao`) + 6 dimensões (`dim_mes`, `dim_pais`, `dim_produto`, `dim_uf`, `dim_urf`, `dim_via`) |

### Orquestração e configuração

- **Data Factory**: Pipeline `pl_comex_carga` com laço `Until` (mês a mês), idempotente, incremental
- **Variable Library** (`vl_comex`): IDs de Warehouse, dbt job, endpoint SQL por ambiente (fora do Git)
- **dbt job** (`dbtj_comex`): Um por ambiente (fora do Git), lê `main`/`release` direto do GitHub
- **Deployment Pipeline** (`pl_deploy_comex`): Promove só `pl_comex_carga`; `wh_comex`, `dbtj_comex`, `vl_comex` ficam fora do deploy

---

## Ambientes

| Workspace | Branch Git | dbt job | Warehouse | Variable Library |
|-----------|------------|---------|-----------|------------------|
| `ws_comex_feature` | `trabalho` | próprio (fora do Git) | próprio (fora do Git) | conjunto `feature` |
| `ws_comex_dev` | `main` | próprio (fora do Git) | próprio (fora do Git) | conjunto `dev` |
| `ws_comex_prd` | `release` | próprio (fora do Git) | próprio (fora do Git) | conjunto `prd` |

> **Regra:** Git guarda definições, **nunca dados**. Lakehouse novo ligado ao Git nasce vazio.

---

## Modelo de dados (Gold)

### Fato
- **`fct_exportacao`** — granularidade: mês × produto × país × UF × via × URF
  - Métricas: `valor_fob_usd`, `peso_kg`
  - Chaves: `mes_id`, `produto_id`, `pais_id`, `uf_id`, `via_id`, `urf_id`

### Dimensões
| Dimensão | Chave | Atributos principais |
|----------|-------|----------------------|
| `dim_mes` | `mes_id` (YYYYMM) | `ano`, `mes`, `ano_mes`, `trimestre` |
| `dim_pais` | `pais_id` | `codigo_pais`, `nome_pais`, `bloco_economico` |
| `dim_produto` | `produto_id` | `capitulo`, `codigo_produto`, `nome_produto` |
| `dim_uf` | `uf_id` | `sigla_uf`, `nome_uf`, `regiao` |
| `dim_urf` | `urf_id` | `codigo_urf`, `nome_urf`, `uf_id` (FK) |
| `dim_via` | `via_id` | `codigo_via`, `nome_via` |

> **Incremental:** `delete+insert` por `mes_id` (reprocessamento seguro do mês).

---

## Qualidade de dados (Testes)

| Categoria | Testes | Severidade |
|-----------|--------|------------|
| **Silver** | `conferencia_total_bate`, `conferencia_sem_buracos`, `exportacao_soma_igual_conferencia`, `exportacao_grao_unico`, `exportacao_metricas_validas`, `exportacao_nome_sem_codigo`, `auxiliar_um_codigo_por_nome`, `urf_codigo_existe` | `error` / `warn` |
| **Gold** | `gold_soma_igual_silver`, `gold_texto_sem_corte`, `gold_mes_desatualizado`, `gold_variacao_mensal` | `error` / `warn` |

> **Provas de aceite (B3):**
> 1. **Reprocessamento** — re-rodar mês já carregado: 14/14 testes passam
> 2. **Total editado** — alterar FOB manualmente: 16/16 detectam
> 3. **Recuperação** — restaurar backup do warehouse: dados íntegros

---

## CI/CD

### Pull Request (CI)
```yaml
# .github/workflows/validar-pr.yml
- validar: python tools/validar_repo.py .  # Regras R1–R6
- dbt-parse: dbt parse --profiles-dir ci   # Sem conectar no banco
```

### Deploy Produção (CD)
```yaml
# .github/workflows/implantar-prod.yml
- workflow_dispatch + ambiente protegido "prod"
- Login OIDC (sem segredo) → az rest → Deploy Stage Content API
- Aprovação manual obrigatória
```

**Verificador (`tools/validar_repo.py`):**
- R1: Nomes e pastas padrão (`nb_`, `pl_`, `lh_`, `sm_`, `vl_`, `db_`, `rpt_`)
- R2: Tipos suportados pelo deployment pipeline
- R3: Parâmetros de pipeline sem IDs fixos
- R4: `dbt_project.yml` e `profiles.yml` sem segredos
- R5: Seeds com `$(SourceDatabase)` parametrizado
- R6: Nenhum segredo, token, connection string, tenant ID, e-mail pessoal

---

## Como rodar localmente (desenvolvimento)

> Requer: **Microsoft Fabric capacity ativa**, workspace `ws_comex_dev` ligado à `main`, dbt job `dbtj_comex` configurado.

```bash
# 1. Clone
git clone https://github.com/Robertofsouzas/comex-agro-fabric-dbt.git
cd comex-agro-fabric-dbt

# 2. Valide o repositório (mesmo que o CI)
python tools/validar_repo.py .

# 3. dbt parse (sem banco)
dbt parse --profiles-dir ci

# 4. No Fabric: execute o pipeline pl_comex_carga no workspace dev
#    Parâmetros: p_mes_inicial=2022-01, p_mes_final=2026-10, p_atualizar_capitulos=true

# 5. dbt build no job do dev (lê main do GitHub)
#    Aguarde ~3 min; confira gold.fct_exportacao (58 meses, ~2.36M linhas)
```

---

## Estrutura do repositório

```
comex-agro-fabric-dbt/
├── .github/workflows/       # CI (validar-pr.yml) + CD (implantar-prod.yml)
├── ci/                      # profiles.yml dummy para dbt parse
├── fabric/                  # Definições de itens Fabric (exportadas pela API)
│   ├── DataPipeline/
│   ├── VariableLibrary/
│   └── ...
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
└── README.md
```

---

## Decisões arquiteturais-chave

| Decisão | Alternativa | Por que escolhemos |
|---------|-------------|-------------------|
| **Um dbt job/WH por ambiente (fora do Git)** | dbt job no Git, pareado entre estágios | Integração Git do Fabric não remapeia IDs lógicos; dbt job não suporta identidade de serviço |
| **Variable Library fora do deploy** | Incluir no deployment pipeline | VL não tem par; levaria valores do dev para o prd |
| **Carga guiada por tabela de controle** | Hardcode de meses no pipeline | Nova tabela = linha nova, sem mudar código |
| **Fato incremental delete+insert** | Merge / append-only | Reprocessamento seguro; merge não remove linhas apagadas na fonte |
| **OIDC GitHub Actions (sem segredo)** | Service principal com secret | Segurança; secret expira, OIDC usa token de curta duração |

> Detalhes em [`docs/playbook-fabric.md`](../docs/playbook-fabric.md) e [`docs/registro.md`](../docs/registro.md) (repositório privado).

---

## Métricas de execução (capacidade de teste FT1, Brazil South)

| Etapa | Duração | Linhas processadas |
|-------|---------|-------------------|
| Carga histórica (58 meses) | ~1h45 | 13 tabelas fonte → 4 camadas |
| dbt build (gold) | ~3 min 30s | 2.36M linhas no fato |
| Testes (12) | < 30s | — |

> Consumo medido no **Fabric Capacity Metrics app** (CU, throttling).

---

## Referências oficiais (Microsoft Learn)

- [Integração Git do Fabric](https://learn.microsoft.com/fabric/cicd/git-integration/intro-to-git-integration)
- [Pipelines de implantação](https://learn.microsoft.com/fabric/cicd/deployment-pipelines/intro-to-deployment-pipelines)
- [Deploy Stage Content (API)](https://learn.microsoft.com/rest/api/fabric/core/deployment-pipelines/deploy-stage-content)
- [Federação de identidade para GitHub Actions](https://learn.microsoft.com/entra/workload-id/workload-identity-federation-create-trust)
- [Variable Library](https://learn.microsoft.com/fabric/cicd/variable-library/variable-library-cicd)
- [dbt job no Fabric](https://learn.microsoft.com/fabric/data-factory/dbt-job-overview)
- [Direct Lake](https://learn.microsoft.com/fabric/fundamentals/direct-lake-overview)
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
