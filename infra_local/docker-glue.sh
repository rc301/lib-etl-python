#!/bin/bash
# Script auxiliar para gerenciar o container AWS Glue 5.0
# Execute este script a partir da pasta infra_local

set -e

# Obter o diretório do script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

CONTAINER_NAME="aws-glue-5-container"
SERVICE_NAME="aws-glue-5"
COMPOSE_FILE="docker-compose.yml"

# Cores para output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Função para exibir ajuda
show_help() {
    echo "Uso: $0 [comando]"
    echo ""
    echo "Comandos disponíveis:"
    echo "  start       - Inicia o container AWS Glue 5.0"
    echo "  stop        - Para o container"
    echo "  restart     - Reinicia o container"
    echo "  status      - Mostra o status do container"
    echo "  logs        - Mostra os logs do container"
    echo "  shell       - Abre um shell interativo no container"
    echo "  pyspark     - Inicia PySpark interativo"
    echo "  python      - Inicia Python interativo"
    echo "  exec <cmd>  - Executa um comando no container"
    echo "  ui          - Abre o Spark UI no navegador"
    echo "  clean       - Remove containers e volumes (cuidado!)"
    echo "  help        - Mostra esta ajuda"
    echo ""
    echo "Exemplos:"
    echo "  $0 start"
    echo "  $0 shell"
    echo "  $0 exec 'python3 scripts/script_exec_etl.py'"
    echo "  $0 ui"
    echo ""
    echo "Nota: Execute este script a partir da pasta infra_local"
}

# Função para verificar se o container está rodando
check_running() {
    if ! docker ps --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
        echo -e "${YELLOW}Container não está rodando. Use '$0 start' para iniciar.${NC}"
        return 1
    fi
    return 0
}

# Função para iniciar
start_container() {
    echo -e "${BLUE}Iniciando container AWS Glue 5.0...${NC}"
    docker-compose -f "$COMPOSE_FILE" up -d $SERVICE_NAME
    echo -e "${GREEN}Container iniciado!${NC}"
    echo -e "${BLUE}Spark UI: http://localhost:4040${NC}"
    echo -e "${BLUE}Para acessar o shell: $0 shell${NC}"
}

# Função para parar
stop_container() {
    echo -e "${BLUE}Parando container...${NC}"
    docker-compose -f "$COMPOSE_FILE" stop $SERVICE_NAME
    echo -e "${GREEN}Container parado.${NC}"
}

# Função para reiniciar
restart_container() {
    echo -e "${BLUE}Reiniciando container...${NC}"
    docker-compose -f "$COMPOSE_FILE" restart $SERVICE_NAME
    echo -e "${GREEN}Container reiniciado.${NC}"
}

# Função para status
show_status() {
    echo -e "${BLUE}Status do container:${NC}"
    docker-compose -f "$COMPOSE_FILE" ps $SERVICE_NAME
    echo ""
    if check_running; then
        echo -e "${BLUE}Recursos:${NC}"
        docker stats --no-stream $CONTAINER_NAME
    fi
}

# Função para logs
show_logs() {
    if check_running; then
        docker-compose -f "$COMPOSE_FILE" logs -f $SERVICE_NAME
    fi
}

# Função para shell
open_shell() {
    if check_running; then
        echo -e "${BLUE}Abrindo shell no container...${NC}"
        docker exec -it $CONTAINER_NAME /bin/sh
    fi
}

# Função para PySpark
open_pyspark() {
    if check_running; then
        echo -e "${BLUE}Iniciando PySpark interativo...${NC}"
        docker exec -it $CONTAINER_NAME gluepyspark3
    fi
}

# Função para Python
open_python() {
    if check_running; then
        echo -e "${BLUE}Iniciando Python interativo...${NC}"
        docker exec -it $CONTAINER_NAME python3
    fi
}

# Função para executar comando
exec_command() {
    if check_running; then
        if [ -z "$1" ]; then
            echo -e "${YELLOW}Erro: Comando não fornecido.${NC}"
            echo "Uso: $0 exec '<comando>'"
            exit 1
        fi
        docker exec -it $CONTAINER_NAME /bin/sh -c "cd /home/hadoop/workspace && $1"
    fi
}

# Função para abrir Spark UI
open_ui() {
    if check_running; then
        echo -e "${BLUE}Abrindo Spark UI no navegador...${NC}"
        if command -v xdg-open > /dev/null; then
            xdg-open http://localhost:4040
        elif command -v open > /dev/null; then
            open http://localhost:4040
        elif command -v start > /dev/null; then
            start http://localhost:4040
        else
            echo -e "${YELLOW}Abra manualmente: http://localhost:4040${NC}"
        fi
    fi
}

# Função para limpar
clean_all() {
    echo -e "${YELLOW}ATENÇÃO: Isso irá remover containers, volumes e dados!${NC}"
    read -p "Tem certeza? (yes/no): " confirm
    if [ "$confirm" = "yes" ]; then
        echo -e "${BLUE}Limpando...${NC}"
        docker-compose -f "$COMPOSE_FILE" down -v
        echo -e "${GREEN}Limpeza concluída.${NC}"
    else
        echo -e "${BLUE}Operação cancelada.${NC}"
    fi
}

# Main
case "${1:-help}" in
    start)
        start_container
        ;;
    stop)
        stop_container
        ;;
    restart)
        restart_container
        ;;
    status)
        show_status
        ;;
    logs)
        show_logs
        ;;
    shell)
        open_shell
        ;;
    pyspark)
        open_pyspark
        ;;
    python)
        open_python
        ;;
    exec)
        shift
        exec_command "$@"
        ;;
    ui)
        open_ui
        ;;
    clean)
        clean_all
        ;;
    help|--help|-h)
        show_help
        ;;
    *)
        echo -e "${YELLOW}Comando desconhecido: $1${NC}"
        echo ""
        show_help
        exit 1
        ;;
esac

