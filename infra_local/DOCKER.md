# 🐳 Guia de Uso do Docker para AWS Glue 5.0

Este guia explica como usar o Docker Compose para executar e desenvolver jobs AWS Glue 5.0 localmente.

## 📋 Pré-requisitos

- Docker Desktop ou Docker Engine 20.10+
- Docker Compose 2.0+
- Mínimo 8GB de RAM disponível
- 20GB de espaço em disco livre

## 🚀 Quick Start

### 1. Iniciar o Container

```bash
# Navegar para a pasta infra_local
cd infra_local

# Iniciar o container AWS Glue 5.0
docker-compose up -d aws-glue-5

# Verificar se está rodando
docker-compose ps
```

### 2. Acessar o Container

```bash
# Entrar no container
docker exec -it aws-glue-5-container bash

# Dentro do container, você terá acesso ao ambiente Glue completo
cd /home/hadoop/workspace
```

### 3. Executar um Job

```bash
# Dentro do container
gluepyspark3

# Ou executar um script Python diretamente
python3 scripts/script_exec_etl.py
```

## 🔧 Configuração

### Variáveis de Ambiente

Crie um arquivo `.env` na pasta `infra_local` (baseado em `.env.example`):

```bash
# AWS Configuration
AWS_REGION=us-east-1
AWS_DEFAULT_REGION=us-east-1
AWS_ACCOUNT_ID=123456789012

# Job Configuration
LOG_LEVEL=INFO
ENV=local
JOB_NAME=local-glue-job

# Output Configuration
OUTPUT_WRITE_MODE=overwrite
OUTPUT_TABLE=default_table
OUTPUT_DATABASE=default_database
DT_REF=auto
```

### Credenciais AWS

Para desenvolvimento local, você pode:

1. **Usar credenciais do host** (recomendado):
   ```bash
   # O container monta automaticamente ~/.aws do host
   ```

2. **Variáveis de ambiente**:
   ```bash
   # No arquivo .env
   AWS_ACCESS_KEY_ID=your_access_key
   AWS_SECRET_ACCESS_KEY=your_secret_key
   ```

3. **AWS Profile**:
   ```bash
   # No arquivo .env
   AWS_PROFILE=default
   ```

## 📊 Acessando Interfaces

### Spark UI

Após iniciar o container, acesse:
- **URL**: http://localhost:4040
- **Descrição**: Interface web do Spark para monitorar execuções

### Spark History Server (Opcional)

```bash
# Iniciar com profile history-server
cd infra_local
docker-compose --profile history-server up -d spark-history-server

# Acessar em: http://localhost:18080
```

### Jupyter Notebook (Opcional)

```bash
# Iniciar Jupyter
cd infra_local
docker-compose --profile jupyter up -d jupyter

# Acessar em: http://localhost:8888
# Token não é necessário (configurado sem autenticação para desenvolvimento)
```

## 🛠️ Comandos Úteis

### Gerenciamento do Container

```bash
# Navegar para infra_local primeiro
cd infra_local

# Iniciar
docker-compose up -d aws-glue-5

# Parar
docker-compose stop aws-glue-5

# Parar e remover
docker-compose down aws-glue-5

# Ver logs
docker-compose logs -f aws-glue-5

# Reiniciar
docker-compose restart aws-glue-5
```

### Executar Comandos no Container

```bash
# Executar comando único
docker exec aws-glue-5-container python3 --version

# Executar script Python
docker exec aws-glue-5-container python3 /home/hadoop/workspace/scripts/script_exec_etl.py

# Executar com variáveis de ambiente
docker exec -e LOG_LEVEL=DEBUG aws-glue-5-container python3 script.py
```

### Desenvolvimento Interativo

```bash
# Entrar no container
docker exec -it aws-glue-5-container bash

# Iniciar PySpark interativo
gluepyspark3

# Ou iniciar Python interativo
python3
```

## 📁 Estrutura de Diretórios

```
/home/hadoop/workspace/
├── src/               # Código do projeto (src-layout, montado do host)
├── examples/          # Exemplos (montado do host)
├── data/              # Dados locais (rw)
├── logs/              # Logs (rw)
└── output/            # Output dos jobs (rw)
```

## 🔍 Debugging

### Verificar Logs

```bash
# Logs do container
cd infra_local
docker-compose logs -f aws-glue-5

# Logs do Spark
docker exec aws-glue-5-container cat /tmp/spark-*.log

# Logs da aplicação
docker exec aws-glue-5-container ls -la /home/hadoop/workspace/logs/
```

### Debug Remoto (Opcional)

O container expõe a porta 5005 para debug remoto. Configure seu IDE para conectar:
- **Host**: localhost
- **Port**: 5005
- **Type**: Python Remote Debug

### Verificar Recursos

```bash
# Uso de CPU e memória
docker stats aws-glue-5-container

# Espaço em disco
docker exec aws-glue-5-container df -h
```

## 🧪 Testes Locais

### Executar Job de Teste

```bash
# Dentro do container
cd /home/hadoop/workspace
python3 scripts/script_exec_etl.py \
  --JOB_NAME=test-job \
  --LOG_LEVEL=DEBUG \
  --OUTPUT_TABLE=test_output \
  --OUTPUT_DATABASE=test_db \
  --DT_REF=20240101
```

### Testar com Dados Locais

1. Coloque seus dados em `../data/` (relativo à raiz do projeto)
2. Configure o job para ler de `file:///home/hadoop/workspace/data/`
3. Execute o job normalmente

## ⚙️ Configurações Avançadas

### Ajustar Recursos

Edite `infra_local/docker-compose.yml`:

```yaml
deploy:
  resources:
    limits:
      cpus: '8'      # Aumentar CPUs
      memory: 16G    # Aumentar memória
```

### Configurações do Spark

As configurações do Spark podem ser ajustadas via variáveis de ambiente:

```yaml
environment:
  - SPARK_DRIVER_MEMORY=8g
  - SPARK_EXECUTOR_MEMORY=8g
  - SPARK_EXECUTOR_CORES=4
```

### Adicionar Bibliotecas Python

Crie um `requirements.txt` e instale no container:

```bash
# Dentro do container
pip install -r requirements.txt
```

Ou monte um volume com suas bibliotecas:

```yaml
volumes:
  - ../libs:/home/hadoop/workspace/libs:ro
```

## 🐛 Troubleshooting

### Container não inicia

```bash
# Verificar logs
cd infra_local
docker-compose logs aws-glue-5

# Verificar recursos disponíveis
docker system df
```

### Erro de permissão

```bash
# Ajustar permissões dos volumes (na raiz do projeto)
sudo chown -R 1000:1000 ../data ../logs ../output
```

### Spark UI não acessível

```bash
# Verificar se a porta está em uso
netstat -an | grep 4040

# Reiniciar o container
cd infra_local
docker-compose restart aws-glue-5
```

### Memória insuficiente

```bash
# Reduzir memória do Spark no docker-compose.yml
environment:
  - SPARK_DRIVER_MEMORY=2g
  - SPARK_EXECUTOR_MEMORY=2g
```

## 📚 Recursos Adicionais

- [AWS Glue Documentation](https://docs.aws.amazon.com/glue/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Docker Compose Documentation](https://docs.docker.com/compose/)

## 🔗 Serviços Relacionados

### Spark History Server

Para análise histórica de execuções:

```bash
cd infra_local
docker-compose --profile history-server up -d
```

### Jupyter Notebook

Para desenvolvimento interativo:

```bash
cd infra_local
docker-compose --profile jupyter up -d
```

Acesse em http://localhost:8888

---

**Dúvidas?** Consulte a documentação do projeto ou entre em contato com a equipe.

