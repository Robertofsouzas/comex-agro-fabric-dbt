# Segurança — exceção de GUIDs

Este repositório é público. A regra geral é: **nenhum segredo, nenhum identificador real de conta**.

## Exceção aprovada em 25/11/2026

Arquivos em `fabric/` podem conter GUIDs de workspace, itens, conexões e endpoint SQL do Warehouse. GUIDs são identificadores, não credenciais, e o validador (`tools/validar_repo.py`, regra R4) só permite estas chaves:

- `logicalId`, `lineageTag`, `sourceLineageTag`, `artifactId`, `notebookId`, `pipelineId`, `connection`

E estes arquivos:

- `*.SemanticModel/definition/expressions.tmdl` — parâmetros M do Direct Lake, de propósito
- `*.SemanticModel/definition/relationships.tmdl` — nome interno do relacionamento, igual em todo ambiente
- `*.SQLDatabase/*.sqlproj` — identificador do projeto SQL gerado pelo Fabric

Motivo: sem esses IDs o Fabric não consegue atualizar os itens a partir do Git. Eles não dão acesso a nada sozinhos.

O arquivo de testes `tools/test_validar_repo.py` usa só GUIDs evidentemente falsos (um único algarismo repetido).

## Continua proibido — sempre

- Senhas, client secrets, tokens, chaves de conta, SAS, chaves privadas (R1)
- **ID do tenant** (R7) — identifica a conta
- **Endereço SQL do Fabric** / string de conexão (R8) — a conexão vai pela Variable Library
- E-mails pessoais e dados reais de cliente

## Como é fiscalizado

O workflow `validar-pr.yml` roda `tools/validar_repo.py` a cada pull request (regras R1–R4, R6–R10; R5 ficou vago de propósito). Nada entra na `main` sem o check verde.
