"""Verificador do repositório: roda em todo pull request (workflow validar-pr).

Cada regra recebe a raiz do repositório e devolve uma lista de problemas no
formato "R<n> <caminho com />:<linha>: <mensagem>" (linha 0 = arquivo inteiro).

Uso:
    python tools/validar_repo.py .          # sai com 1 se houver problema
"""
from __future__ import annotations

import json
import re
import sys
from fnmatch import fnmatch
from pathlib import Path
from typing import Callable, Iterator

GUID_ZERADO = "00000000-0000-0000-0000-000000000000"
PASTAS_IGNORADAS = {".git", ".superpowers", "__pycache__", ".venv", "node_modules"}
EXTENSOES_BINARIAS = {".png", ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".zip", ".pyc", ".parquet"}


# ---------------------------------------------------------------- utilidades
def _arquivos(raiz: Path) -> Iterator[Path]:
    for caminho in sorted(raiz.rglob("*")):
        if not caminho.is_file():
            continue
        if any(parte in PASTAS_IGNORADAS for parte in caminho.relative_to(raiz).parts):
            continue
        yield caminho


def _arquivos_texto(raiz: Path) -> Iterator[tuple[Path, str]]:
    for caminho in _arquivos(raiz):
        if caminho.suffix.lower() in EXTENSOES_BINARIAS:
            continue
        try:
            yield caminho, caminho.read_text(encoding="utf-8-sig")
        except (UnicodeDecodeError, OSError):
            continue  # binário sem extensão conhecida


def _rel(raiz: Path, caminho: Path) -> str:
    return caminho.relative_to(raiz).as_posix()


def _linha(texto: str, posicao: int) -> int:
    return texto.count("\n", 0, posicao) + 1


def _problema(regra: str, raiz: Path, caminho: Path, linha: int, mensagem: str) -> str:
    return f"{regra} {_rel(raiz, caminho)}:{linha}: {mensagem}"


# ------------------------------------------------------------ R1: segredos
# Cada padrão exige um VALOR depois da palavra, para não reprovar um texto que
# só menciona "password" ou "token" (como o README).
PADROES_SEGREDO: list[tuple[str, re.Pattern]] = [
    ("client secret", re.compile(r"client[_-]?secret\s*[=:]\s*['\"]?[^\s'\"]{8,}", re.I)),
    ("senha", re.compile(r"\b(?:password|pwd)\s*=\s*['\"]?[^\s;'\"$]{6,}", re.I)),
    ("token Bearer", re.compile(r"\bBearer\s+[A-Za-z0-9._~+/-]{20,}")),
    ("chave de conta de armazenamento", re.compile(r"AccountKey=[A-Za-z0-9+/=]{20,}")),
    ("assinatura SAS", re.compile(r"SharedAccessSignature\s*=|[?&]sig=[A-Za-z0-9%+/=]{16,}")),
    ("chave privada", re.compile(r"-----BEGIN (?:[A-Z]+ )?PRIVATE KEY-----")),
    ("token do GitHub", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{36,}")),
    ("token do GitHub", re.compile(r"\bgithub_pat_[A-Za-z0-9_]{22,}")),
]


def regra_r1(raiz: Path) -> list[str]:
    problemas = []
    for caminho, texto in _arquivos_texto(raiz):
        for nome, padrao in PADROES_SEGREDO:
            for achado in padrao.finditer(texto):
                problemas.append(_problema("R1", raiz, caminho, _linha(texto, achado.start()),
                                           f"possível {nome} no arquivo (nunca commitar segredo)"))
    return problemas


# ------------------------------------------------------- R2: JSON válido
def _eh_json(caminho: Path) -> bool:
    return caminho.name == ".platform" or caminho.suffix.lower() in {".json", ".pbir", ".pbism"}


def regra_r2(raiz: Path) -> list[str]:
    problemas = []
    for caminho in _arquivos(raiz):
        if not _eh_json(caminho):
            continue
        try:
            json.loads(caminho.read_text(encoding="utf-8-sig"))
        except (json.JSONDecodeError, UnicodeDecodeError) as erro:
            linha = getattr(erro, "lineno", 0)
            problemas.append(_problema("R2", raiz, caminho, linha, f"JSON inválido ({erro.__class__.__name__})"))
    return problemas


# --------------------------------------- R3: workspaceId zerado nos pipelines
def _valores_da_chave(obj, chave: str) -> Iterator[str]:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == chave and isinstance(v, str):
                yield v
            yield from _valores_da_chave(v, chave)
    elif isinstance(obj, list):
        for item in obj:
            yield from _valores_da_chave(item, chave)


def _expressao_sem_id_fixo(valor: str) -> bool:
    """Expressão do pipeline (começa com @) que não traz um GUID escrito nela: o valor sai da própria execução."""
    return valor.startswith("@") and all(g == GUID_ZERADO for g in GUID.findall(valor))


def regra_r3(raiz: Path) -> list[str]:
    problemas = []
    for caminho in raiz.rglob("pipeline-content.json"):
        if not caminho.parent.name.endswith(".DataPipeline"):
            continue
        texto = caminho.read_text(encoding="utf-8-sig")
        try:
            dados = json.loads(texto)
        except json.JSONDecodeError:
            continue  # R2 já aponta
        for valor in _valores_da_chave(dados, "workspaceId"):
            if valor != GUID_ZERADO and not _expressao_sem_id_fixo(valor):
                linha = _linha(texto, max(texto.find(valor), 0))
                problemas.append(_problema("R3", raiz, caminho, linha,
                                           "workspaceId deve ser o GUID zerado ou uma expressão do pipeline sem ID fixo"))
    return problemas


# ------------------------------------------- R4: GUID só onde é permitido
# Um GUID solto no código costuma ser o ID de um workspace ou item de UM
# ambiente: ao promover, ele aponta para o lugar errado. Só passa como valor de
# uma destas chaves (IDs lógicos do Git ou referências que o Fabric remapeia)...
CHAVES_GUID_PERMITIDAS: set[str] = {
    "logicalId", "lineageTag", "sourceLineageTag", "artifactId",
    "notebookId", "pipelineId", "connection",
}
# ...ou dentro destes arquivos (glob no caminho relativo -> justificativa).
ARQUIVOS_GUID_PERMITIDOS: dict[str, str] = {
    "*.SemanticModel/definition/expressions.tmdl": "parâmetros M do Direct Lake, de propósito",
    "*.SemanticModel/definition/relationships.tmdl": "nome interno do relacionamento, igual em todo ambiente",
    "*.SQLDatabase/*.sqlproj": "identificador do projeto SQL gerado pelo Fabric",
    # Arquivos gerados pelo Fabric que TRAZEM os IDs do ambiente de propósito:
    # a Variable Library guarda os GUIDs dos recursos de cada ambiente, o dbt
    # job aponta para o workspace/warehouse do ambiente, e os nomes de filtros
    # do PBIR são identificadores internos do relatório (não apontam para fora).
    "*.VariableLibrary/valueSets/*.json": "valores de variáveis são GUIDs de recursos do ambiente, de propósito",
    "*.DataBuildToolJob/dbt-content.json": "IDs do workspace/warehouse do ambiente, de propósito",
    "*.Report/definition/pages/*/visuals/*/visual.json": "nomes de filtros são identificadores internos do relatório",
}
# O arquivo de testes precisa de GUIDs, mas só dos evidentemente falsos (um único
# algarismo repetido). Liberar o arquivo inteiro já deixou passar IDs reais.
ARQUIVO_DE_TESTES = "tools/test_validar_repo.py"
GUID = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
_ANTES_DA_CHAVE = re.compile(r"[\"']?([A-Za-z_][\w]*)[\"']?\s*[:=]\s*[\"']?$")


def _arquivo_guid_permitido(relativo: str) -> bool:
    return any(fnmatch(relativo, padrao) for padrao in ARQUIVOS_GUID_PERMITIDOS)


def _guid_falso(guid: str) -> bool:
    return len(set(guid.replace("-", "").lower())) == 1


def _guid_em_url_fabric(texto: str, posicao: int) -> bool:
    """True quando o GUID em `posicao` faz parte de uma URL app.fabric.microsoft.com na mesma linha.
    O link para o relatório de produção no README carrega os IDs do workspace e do relatório
    na própria URL — não é um ID solto no código, e sim o endereço do relatório. Sem esta
    exceção, o R4 reprovaria qualquer link para o relatório ao vivo."""
    inicio_linha = texto.rfind("\n", 0, posicao) + 1
    linha_ate_guid = texto[inicio_linha:posicao]
    idx = linha_ate_guid.rfind("app.fabric.microsoft.com")
    if idx < 0:
        return False
    # Entre o domínio e o GUID só pode haver caracteres de URL (sem espaço, aspas ou fecha-parêntese).
    trecho = linha_ate_guid[idx:]
    return not any(c in trecho for c in " \t\"'<>)]")


def _chave_do_valor(texto: str, posicao: int) -> str | None:
    """Nome da chave quando o que começa em `posicao` é o valor dela, na mesma linha."""
    inicio_linha = texto.rfind("\n", 0, posicao) + 1
    achado = _ANTES_DA_CHAVE.search(texto[inicio_linha:posicao])
    return achado.group(1) if achado else None


def regra_r4(raiz: Path) -> list[str]:
    problemas = []
    for caminho, texto in _arquivos_texto(raiz):
        relativo = _rel(raiz, caminho)
        if _arquivo_guid_permitido(relativo):
            continue
        for achado in GUID.finditer(texto):
            if achado.group(0) == GUID_ZERADO:
                continue
            if _guid_em_url_fabric(texto, achado.start()):
                continue
            if relativo == ARQUIVO_DE_TESTES:
                if _guid_falso(achado.group(0)):
                    continue
            else:
                chave = _chave_do_valor(texto, achado.start())
                if chave in CHAVES_GUID_PERMITIDAS:
                    continue
            problemas.append(_problema("R4", raiz, caminho, _linha(texto, achado.start()),
                                       f"GUID fixo {achado.group(0)[:8]}… (use parâmetro, Variable Library ou ID lógico)"))
    return problemas


# --------------------------------------------- R6: lições já aprendidas no TMDL
PALAVRAS_RESERVADAS_VAR: set[str] = {"top"}
_MEDIDA = re.compile(r"^\s*measure\s+(?:'([^']+)'|(\S+))", re.M)
_COLUNA = re.compile(r"^\s*column\s+(?:'([^']+)'|(\S+))", re.M)
_VAR = re.compile(r"\bVAR\s+([A-Za-z_]\w*)", re.I)


def regra_r6(raiz: Path) -> list[str]:
    problemas = []
    for caminho in sorted(raiz.rglob("*.tmdl")):
        if any(parte in PASTAS_IGNORADAS for parte in caminho.relative_to(raiz).parts):
            continue
        texto = caminho.read_text(encoding="utf-8-sig")
        colunas = {(a or b).lower() for a, b in _COLUNA.findall(texto)}
        for achado in _MEDIDA.finditer(texto):
            nome = achado.group(1) or achado.group(2)
            if nome.lower() in colunas:
                problemas.append(_problema("R6", raiz, caminho, _linha(texto, achado.start()),
                                           f"medida '{nome}' tem o mesmo nome de uma coluna da tabela"))
        for achado in _VAR.finditer(texto):
            if achado.group(1).lower() in PALAVRAS_RESERVADAS_VAR:
                problemas.append(_problema("R6", raiz, caminho, _linha(texto, achado.start()),
                                           f"VAR '{achado.group(1)}' é palavra reservada do DAX"))
    return problemas


# ------------------------------------------------------ R7: ID do tenant
# Vale em QUALQUER arquivo, inclusive nos liberados para outros GUIDs.
ID_DE_TENANT = re.compile(
    r"(?:tenant[_-]?id[\"']?\s*[:=]\s*[\"']?|login\.microsoftonline\.com/)(" + GUID.pattern + r")", re.I)


def regra_r7(raiz: Path) -> list[str]:
    problemas = []
    for caminho, texto in _arquivos_texto(raiz):
        for achado in ID_DE_TENANT.finditer(texto):
            if achado.group(1) != GUID_ZERADO:
                problemas.append(_problema("R7", raiz, caminho, _linha(texto, achado.start()),
                                           "ID do tenant não pode ser publicado"))
    return problemas


# ------------------------------------------- R8: endereço SQL do Fabric
ARQUIVOS_SQL_PERMITIDOS: dict[str, str] = {
    "*.VariableLibrary/valueSets/*.json": "wh_endpoint é o endereço SQL do warehouse do ambiente, de propósito",
    "*.DataBuildToolJob/dbt-content.json": "endPoint é o endereço SQL do warehouse do ambiente, de propósito",
}
ENDERECO_SQL = re.compile(
    r"\b[a-z0-9-]+\.datawarehouse\.(?:fabric\.microsoft\.com|pbidededicated\.windows\.net)", re.I)


def regra_r8(raiz: Path) -> list[str]:
    problemas = []
    for caminho, texto in _arquivos_texto(raiz):
        if any(fnmatch(_rel(raiz, caminho), padrao) for padrao in ARQUIVOS_SQL_PERMITIDOS):
            continue
        for achado in ENDERECO_SQL.finditer(texto):
            problemas.append(_problema("R8", raiz, caminho, _linha(texto, achado.start()),
                                       "endereço SQL do Fabric (string de conexão) no arquivo"))
    return problemas


# --------------------------------- R9: profiles.yml só o fictício da CI
PERFIL_PERMITIDO = "ci/profiles.yml"


def regra_r9(raiz: Path) -> list[str]:
    return [
        _problema("R9", raiz, caminho, 0,
                  f"profiles.yml só é permitido em {PERFIL_PERMITIDO} (perfil fictício da CI)")
        for caminho in _arquivos(raiz)
        if caminho.name.lower() == "profiles.yml" and _rel(raiz, caminho) != PERFIL_PERMITIDO
    ]


# --------------------------- R10: itens do Fabric que ficam fora do Git
# O dbt job leva ao Git o workspace e o Warehouse de UM ambiente, e o Warehouse
# versionaria de novo o que o dbt já cria. Cada ambiente tem os seus.
PASTA_DOS_ITENS = "fabric"
ITENS_FORA_DO_GIT = (".DataBuildToolJob", ".Warehouse")
# Estes dois itens SÃO versionados de propósito: o dbt job guarda em Git o
# branch e o warehouse de cada ambiente, e o merge mantém a versão do
# ambiente de destino (ver promoção dev, PR #37). Um item novo destes tipos
# continua sendo sinalizado.
ITENS_NO_GIT_PERMITIDOS = {"dbtj_comex.DataBuildToolJob", "wh_comex.Warehouse"}


def regra_r10(raiz: Path) -> list[str]:
    pastas = set()
    for caminho in _arquivos(raiz):
        partes = caminho.relative_to(raiz).parts
        if partes[0] != PASTA_DOS_ITENS:
            continue
        for posicao, parte in enumerate(partes[:-1]):
            if parte.endswith(ITENS_FORA_DO_GIT) and parte not in ITENS_NO_GIT_PERMITIDOS:
                pastas.add(raiz.joinpath(*partes[:posicao + 1]))
    return [_problema("R10", raiz, pasta, 0, "item criado em cada ambiente, fora do Git (não commitar)")
            for pasta in sorted(pastas)]


# ------------------------------------------------------------------ execução
# O número R5 ficou vago de propósito: era uma regra do projeto anterior.
REGRAS: list[Callable[[Path], list[str]]] = [
    regra_r1, regra_r2, regra_r3, regra_r4, regra_r6, regra_r7, regra_r8, regra_r9, regra_r10,
]


def _chave_ordem(problema: str) -> tuple[str, int, str]:
    _, resto = problema.split(" ", 1)
    caminho, linha, _ = resto.split(":", 2)
    return caminho, int(linha), problema


def validar_repo(raiz: str) -> list[str]:
    base = Path(raiz).resolve()
    problemas = [p for regra in REGRAS for p in regra(base)]
    return sorted(problemas, key=_chave_ordem)


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    raiz = args[0] if args else "."
    problemas = validar_repo(raiz)
    for problema in problemas:
        print(problema)
    if problemas:
        print(f"\n{len(problemas)} problema(s) encontrado(s).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # acentos no console do Windows
    sys.exit(main())
