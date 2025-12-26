# 🐳 Infraestrutura Local - AWS Glue 5.0

Esta pasta contém toda a configuração Docker para executar e desenvolver jobs AWS Glue 5.0 localmente.

## 📁 Arquivos

- `docker-compose.yml` - Configuração principal do Docker Compose
- `docker-glue.sh` - Script auxiliar para gerenciar o container
- `DOCKER.md` - Documentação completa de uso
- `.dockerignore` - Arquivos ignorados pelo Docker
- `.env.example` - Exemplo de variáveis de ambiente

## 🚀 Quick Start

```bash
# Navegar para esta pasta
cd infra_local

# Iniciar o container
docker-compose up -d aws-glue-5

# Ou usar o script auxiliar
./docker-glue.sh start

# Acessar o container
./docker-glue.sh shell
```

## 📚 Documentação

Consulte o arquivo [DOCKER.md](./DOCKER.md) para documentação completa.

## 🔧 Configuração

1. Copie `.env.example` para `.env` e ajuste as variáveis conforme necessário
2. Os volumes são montados relativos à raiz do projeto (um nível acima desta pasta)

## 📊 Interfaces

- **Spark UI**: http://localhost:4040
- **Spark History Server**: http://localhost:18080 (opcional)
- **Jupyter Notebook**: http://localhost:8888 (opcional)

## 🛠️ Comandos Rápidos

```bash
# Ver todos os comandos disponíveis
./docker-glue.sh help

# Iniciar
./docker-glue.sh start

# Ver logs
./docker-glue.sh logs

# Acessar shell
./docker-glue.sh shell

# Abrir Spark UI
./docker-glue.sh ui
```

