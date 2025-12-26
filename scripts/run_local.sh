#!/bin/bash
# Script para executar script_exec_etl.py localmente
# Pode executar no container Docker ou localmente

set -e

SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPTS_DIR}/.." && pwd)"

# Cores para output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Nome do script Python
PYTHON_SCRIPT="script_exec_etl.py"
CONTAINER_NAME="aws-glue-5-container"

PYTHON_SCRIPT_PATH="${SCRIPTS_DIR}/${PYTHON_SCRIPT}"
REQUIREMENTS_FILE="${ROOT_DIR}/requirements.txt"
DOTENV_FILE="${ROOT_DIR}/.env"

load_dotenv() {
    if [ -f "$DOTENV_FILE" ]; then
        # shellcheck disable=SC1090
        set -a
        . "$DOTENV_FILE"
        set +a
    fi
}

parse_job_args() {
    JOB_ARGS_ARRAY=()
    if [ -n "${JOB_ARGS:-}" ]; then
        # Permite usar aspas dentro de JOB_ARGS para agrupar valores com espaço.
        # Ex.: JOB_ARGS='--foo "bar baz" --flag'
        # Segurança: presume que o .env é controlado pelo time.
        eval "JOB_ARGS_ARRAY=(${JOB_ARGS})"
    fi
}

ensure_requirements_local() {
    if [ ! -f "$REQUIREMENTS_FILE" ]; then
        return 0
    fi

    echo -e "${BLUE}Verificando dependências (local) em ${REQUIREMENTS_FILE}...${NC}"

    # Retorna 0 se tudo satisfeito, 1 se precisa instalar
    if python3 - <<'PY'
import re
import sys
from importlib import metadata

req_file = "requirements.txt"
need_install = []

def parse_line(line: str):
    # Suporta:
    # - pkg
    # - pkg==1.2.3
    # - pkg[extra]==1.2.3
    # Para qualquer spec diferente de '==' (>=, <=, ~=, etc), forçamos instalação.
    line = line.strip()
    if not line or line.startswith('#'):
        return None
    if line.startswith('-'):
        return (line, None, None, 'other')

    # remove markers '; ...'
    base = line.split(';', 1)[0].strip()
    m = re.match(r'^([A-Za-z0-9_.-]+)(\[[^\]]+\])?(.*)$', base)
    if not m:
        return (line, None, None, 'other')

    name = m.group(1)
    rest = (m.group(3) or '').strip()
    if not rest:
        return (line, name, None, 'name')
    if rest.startswith('=='):
        version = rest[2:].strip()
        return (line, name, version, 'pin')
    return (line, name, None, 'other')

with open(req_file, 'r', encoding='utf-8') as f:
    for raw in f:
        parsed = parse_line(raw)
        if not parsed:
            continue
        original, name, pinned, kind = parsed

        if kind == 'other':
            need_install.append(original)
            continue

        dist_name = (name or '').replace('_', '-')
        try:
            installed = metadata.version(dist_name)
        except metadata.PackageNotFoundError:
            need_install.append(original)
            continue

        if kind == 'pin' and pinned and installed != pinned:
            need_install.append(original)

if need_install:
    print("NEED_INSTALL")
    for item in need_install:
        print(item)
    sys.exit(1)

sys.exit(0)
PY
    then
        echo -e "${GREEN}✓ Dependências já estão satisfeitas (local).${NC}"
        return 0
    fi

    echo -e "${YELLOW}Dependências ausentes/desalinhadas detectadas. Instalando...${NC}"
    python3 -m pip install --user -r "$REQUIREMENTS_FILE"
}

ensure_requirements_container() {
    if [ ! -f "$REQUIREMENTS_FILE" ]; then
        return 0
    fi

    echo -e "${BLUE}Copiando ${REQUIREMENTS_FILE} para o container...${NC}"
    docker cp "$REQUIREMENTS_FILE" "${CONTAINER_NAME}:/home/hadoop/workspace/${REQUIREMENTS_FILE}"

    echo -e "${BLUE}Verificando dependências (container) em ${REQUIREMENTS_FILE}...${NC}"

    # Retorna 0 se tudo satisfeito, 1 se precisa instalar
    if docker exec -i "$CONTAINER_NAME" python3 - <<'PY'
import re
import sys
from importlib import metadata

req_file = "/home/hadoop/workspace/requirements.txt"
need_install = []

def parse_line(line: str):
    line = line.strip()
    if not line or line.startswith('#'):
        return None
    if line.startswith('-'):
        return (line, None, None, 'other')

    base = line.split(';', 1)[0].strip()
    m = re.match(r'^([A-Za-z0-9_.-]+)(\[[^\]]+\])?(.*)$', base)
    if not m:
        return (line, None, None, 'other')

    name = m.group(1)
    rest = (m.group(3) or '').strip()
    if not rest:
        return (line, name, None, 'name')
    if rest.startswith('=='):
        version = rest[2:].strip()
        return (line, name, version, 'pin')
    return (line, name, None, 'other')

with open(req_file, 'r', encoding='utf-8') as f:
    for raw in f:
        parsed = parse_line(raw)
        if not parsed:
            continue
        original, name, pinned, kind = parsed

        if kind == 'other':
            need_install.append(original)
            continue

        dist_name = (name or '').replace('_', '-')
        try:
            installed = metadata.version(dist_name)
        except metadata.PackageNotFoundError:
            need_install.append(original)
            continue

        if kind == 'pin' and pinned and installed != pinned:
            need_install.append(original)

if need_install:
    print("NEED_INSTALL")
    for item in need_install:
        print(item)
    sys.exit(1)

sys.exit(0)
PY
    then
        echo -e "${GREEN}✓ Dependências já estão satisfeitas (container).${NC}"
        return 0
    fi

    echo -e "${YELLOW}Dependências ausentes/desalinhadas detectadas. Instalando no container...${NC}"
    docker exec -i \
        -e PIP_DISABLE_PIP_VERSION_CHECK=1 \
        "$CONTAINER_NAME" \
        bash -lc "python3 -m pip install --user -r /home/hadoop/workspace/${REQUIREMENTS_FILE}"
}

# Verificar se o arquivo existe
if [ ! -f "$PYTHON_SCRIPT_PATH" ]; then
    echo -e "${RED}Erro: Arquivo '$PYTHON_SCRIPT_PATH' não encontrado!${NC}"
    echo -e "${YELLOW}Certifique-se de que o repositório está íntegro (scripts/ e src/).${NC}"
    exit 1
fi

# Função para executar no container Docker
run_in_container() {
    echo -e "${BLUE}Executando no container Docker...${NC}"
    
    # Verificar se o container está rodando
    if ! docker ps --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
        echo -e "${YELLOW}Container não está rodando. Iniciando...${NC}"
        cd infra_local
        if [ -f "../${DOTENV_FILE}" ]; then
            docker-compose --env-file "../${DOTENV_FILE}" up -d aws-glue-5
        else
            docker-compose up -d aws-glue-5
        fi
        cd ..
        sleep 5
    fi

    ensure_requirements_container
    
    # Executar o script no container
    echo -e "${GREEN}Executando: $PYTHON_SCRIPT_PATH${NC}"
    
    # Garantir que usamos apenas o nome do arquivo (sem caminho do host)
    SCRIPT_BASENAME=$(basename "$PYTHON_SCRIPT_PATH")
    SCRIPT_PATH="/home/hadoop/workspace/scripts/${SCRIPT_BASENAME}"
    
    # Executar no container mudando para o diretório correto primeiro
    # Construir comando com argumentos
    parse_job_args
    JOB_ARGS_Q=$(printf '%q ' "${JOB_ARGS_ARRAY[@]}")
    CLI_ARGS_Q=$(printf '%q ' "$@")
    CMD="cd /home/hadoop/workspace && python3 ${SCRIPT_PATH} ${JOB_ARGS_Q}${CLI_ARGS_Q}"
    
    docker exec -it \
        -e PYTHONPATH=/home/hadoop/workspace:/home/hadoop/workspace/src \
        -e LOG_LEVEL="${LOG_LEVEL:-INFO}" \
        -e INPUT_PATH="${INPUT_PATH:-}" \
        -e ENV="${ENV:-local}" \
        -e JOB_NAME="${JOB_NAME:-local-glue-job}" \
        -e OUTPUT_WRITE_MODE="${OUTPUT_WRITE_MODE:-overwrite}" \
        -e OUTPUT_TABLE="${OUTPUT_TABLE:-default_table}" \
        -e OUTPUT_DATABASE="${OUTPUT_DATABASE:-default_database}" \
        -e DT_REF="${DT_REF:-auto}" \
        "$CONTAINER_NAME" \
        bash -c "${CMD}"
}

# Função para executar localmente
run_local() {
    echo -e "${BLUE}Executando localmente...${NC}"
    
    # Verificar se Python está disponível
    if ! command -v python3 &> /dev/null; then
        echo -e "${RED}Erro: python3 não encontrado!${NC}"
        exit 1
    fi
    
    # Configurar variáveis de ambiente
    export PYTHONPATH="${PYTHONPATH}:${ROOT_DIR}:${ROOT_DIR}/src"
    export LOG_LEVEL="${LOG_LEVEL:-INFO}"
    export INPUT_PATH="${INPUT_PATH:-}"
    export ENV="${ENV:-local}"
    export JOB_NAME="${JOB_NAME:-local-glue-job}"
    export OUTPUT_WRITE_MODE="${OUTPUT_WRITE_MODE:-overwrite}"
    export OUTPUT_TABLE="${OUTPUT_TABLE:-default_table}"
    export OUTPUT_DATABASE="${OUTPUT_DATABASE:-default_database}"
    export DT_REF="${DT_REF:-auto}"

    ensure_requirements_local
    
    # Executar o script
    echo -e "${GREEN}Executando: $PYTHON_SCRIPT_PATH${NC}"
    parse_job_args
    python3 "$PYTHON_SCRIPT_PATH" "${JOB_ARGS_ARRAY[@]}" "$@"
}

# Função para exibir ajuda
show_help() {
    echo "Uso: $0 [opções] [argumentos do script]"
    echo ""
    echo "Opções:"
    echo "  --container, -c    Executar no container Docker (padrão)"
    echo "  --local, -l        Executar localmente (sem Docker)"
    echo "  --help, -h         Mostrar esta ajuda"
    echo ""
    echo "Variáveis de ambiente:"
    echo "  LOG_LEVEL          Nível de log (padrão: INFO)"
    echo "  INPUT_PATH         Override do path de input (opcional)"
    echo "  ENV                Ambiente (padrão: local)"
    echo "  JOB_NAME           Nome do job (padrão: local-glue-job)"
    echo "  OUTPUT_WRITE_MODE  Modo de escrita (padrão: overwrite)"
    echo "  OUTPUT_TABLE       Tabela de saída (padrão: default_table)"
    echo "  OUTPUT_DATABASE    Banco de dados de saída (padrão: default_database)"
    echo "  DT_REF             Data de referência (padrão: auto)"
    echo ""
    echo "Exemplos:"
    echo "  $0                                    # Executa no container"
    echo "  $0 --local                           # Executa localmente"
    echo "  $0 --container                       # Executa no container"
    echo "  $0 --local LOG_LEVEL=DEBUG           # Com variáveis de ambiente"
    echo "  $0 --container --arg1 value1         # Com argumentos do script"
}

# Processar argumentos
MODE="container"

# Carregar .env (se existir) antes de aplicar defaults e executar
load_dotenv

while [[ $# -gt 0 ]]; do
    case $1 in
        --container|-c)
            MODE="container"
            shift
            ;;
        --local|-l)
            MODE="local"
            shift
            ;;
        --help|-h)
            show_help
            exit 0
            ;;
        *)
            # Argumentos restantes são passados para o script Python
            break
            ;;
    esac
done

# Executar conforme o modo escolhido
case $MODE in
    container)
        run_in_container "$@"
        ;;
    local)
        run_local "$@"
        ;;
    *)
        echo -e "${RED}Modo inválido: $MODE${NC}"
        exit 1
        ;;
esac

echo -e "${GREEN}✓ Execução concluída!${NC}"

