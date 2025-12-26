# PyDataETL

Biblioteca moderna e robusta de utilitários para ETL no AWS Glue 4.0, com logging estruturado otimizado para CloudWatch e análise por IA.

## 🚀 Características

- **Classes Abstratas (ABC)**: Força implementação de métodos obrigatórios
- **Logging Estruturado**: Logs em JSON otimizados para CloudWatch Logs Insights e análise por IA
- **Leitura de Dados**: Funções e classes para ler de tabelas Glue, CSV, Parquet, JSON
- **Transformação de Dados**: Classes abstratas para orquestração de transformações
- **Escrita de Dados**: Funções e classes para escrever em tabelas Glue e S3
- **Type Hints**: Tipagem completa para melhor desenvolvimento
- **Tratamento de Erros**: Tratamento robusto com contexto completo
- **Métricas**: Logging automático de métricas de performance
- **Flexibilidade**: Use implementações padrão ou faça override para customização

## 📦 Instalação

```bash
pip install pydataetl
```

Ou para desenvolvimento:

```bash
pip install -e .
```

## 🔧 Uso Básico

### Configuração de Logging

```python
from pydataetl import setup_logging, get_logger

# Configurar logging estruturado
setup_logging(
    log_level='INFO',
    job_name='my-etl-job',
    dt_ref='20240101'
)

logger = get_logger(__name__)
```

### Uso Direto (Funções de Conveniência)

```python
from pydataetl import read_table, read_csv, read_parquet, write_table, write_data

# Ler tabela do Glue Data Catalog
df = read_table(
    spark_session=spark,
    database_name='my_database',
    table_name='my_table',
    columns=['col1', 'col2'],
    partition_filter="dt_ref='20240101'"
)

# Escrever em tabela
write_table(
    spark_session=spark,
    dataframe=df,
    database_name='output_db',
    table_name='output_table',
    partition_columns=['dt_ref']
)
```

### Uso com Classes (Recomendado para Customização)

#### Reader com Customização

```python
from pydataetl import Reader, DefaultReader

# Opção 1: Usar implementação padrão
reader = DefaultReader(spark_session=spark)
df = reader.read_table(
    database_name='my_db',
    table_name='my_table'
)

# Opção 2: Criar classe customizada
class MyReader(Reader):
    def get_partitions(self, table_alias, dt_ref, partition_columns=None, custom_filter=None):
        # Sua implementação customizada
        return f"dt_ref = '{dt_ref}' AND status = 'active'"
    
    def read_table(self, database_name, table_name, **kwargs):
        # Pode fazer override para customização
        # Ou chamar super() para usar implementação padrão
        return super().read_table(database_name, table_name, **kwargs)

reader = MyReader(spark_session=spark, params=params)
df = reader.read_table('my_db', 'my_table')
```

#### Transformer com Customização

```python
from pydataetl import Transformer, DefaultTransformer

# Opção 1: Usar implementação padrão
transformer = DefaultTransformer()
df = transformer.transform_data(source_dataframes)

# Opção 2: Criar classe customizada
class MyTransformer(Transformer):
    def transform_data(self, source_dataframes, **kwargs):
        # Implementação obrigatória
        df = self.prepare_data(source_dataframes, **kwargs)
        df = self.apply_business_rules(df, **kwargs)
        return df
    
    def apply_business_rules(self, df, **kwargs):
        # Override para customização
        df = df.filter(df.status == 'active')
        return super().apply_business_rules(df, **kwargs)

transformer = MyTransformer(params=params)
df = transformer.transform_data(source_dataframes)
```

#### Writer com Customização

```python
from pydataetl import Writer, DefaultWriter

# Opção 1: Usar implementação padrão
writer = DefaultWriter(spark_session=spark)
writer.write_table(df, 'output_db', 'output_table')

# Opção 2: Criar classe customizada
class MyWriter(Writer):
    def write_table(self, dataframe, database_name, table_name, **kwargs):
        # Override para customização
        # Pode adicionar validações, transformações, etc.
        return super().write_table(dataframe, database_name, table_name, **kwargs)

writer = MyWriter(spark_session=spark)
writer.write_table(df, 'output_db', 'output_table')
```

## 📊 Logging Estruturado

Todos os logs são gerados em JSON estruturado:

```json
{
  "timestamp": "2024-01-15T10:30:45.123456+00:00",
  "level": "INFO",
  "message": "Operação concluída: read_table",
  "execution_id": "550e8400-e29b-41d4-a716-446655440000",
  "job_name": "my-etl-job",
  "dt_ref": "20240101",
  "metrics": {
    "duration_ms": 1234.56,
    "row_count": 10000
  },
  "tags": ["operation_end", "success", "pydataetl"]
}
```

## 🏗️ Arquitetura

```
pydataetl/
├── __init__.py              # Exports principais
├── core/
│   ├── __init__.py
│   ├── config.py            # Config tipada e extensível (Pydantic)
│   ├── logger.py            # Sistema de logging estruturado
│   ├── reader.py            # Classes abstratas e funções de leitura
│   ├── transformer.py      # Classes abstratas para transformação
│   └── writer.py           # Classes abstratas e funções de escrita
└── pyproject.toml           # Configuração do pacote
```

### Classes Abstratas

A biblioteca fornece classes abstratas que forçam implementação de métodos obrigatórios:

- **`Reader`**: Classe abstrata para leitura
  - Método obrigatório: `get_partitions()`
  - Métodos opcionais: `read_table()`, `read_csv()`, `read_parquet()`, `read_json()`

- **`Transformer`**: Classe abstrata para transformação
  - Método obrigatório: `transform_data()`
  - Métodos opcionais: `prepare_data()`, `apply_business_rules()`, `validate_data()`, etc.

- **`Writer`**: Classe abstrata para escrita
  - Método obrigatório: `write_table()`
  - Métodos opcionais: `write_data()`

Todas as classes têm implementações padrão (`DefaultReader`, `DefaultTransformer`, `DefaultWriter`) que podem ser usadas diretamente ou como base para customização.

## 📝 Melhores Práticas

1. **Sempre configure o logging primeiro**:
   ```python
   setup_logging(log_level='INFO', job_name='my-job', dt_ref='20240101')
   ```

2. **Use type hints** para melhor desenvolvimento:
   ```python
   from typing import List, Optional
   ```

3. **Trate erros adequadamente** - a biblioteca já faz logging de erros

4. **Use context managers** para operações que precisam de timing:
   ```python
   with logger.time_operation('my_operation'):
       # seu código aqui
   ```

5. **Centralize parâmetros do job** com Pydantic (`JobConfig`):
   - valida campos essenciais (controle)
   - aceita parâmetros extras (flexibilidade)

## ⚙️ Config com Pydantic (controle + flexibilidade)

O `JobConfig` lê argumentos no padrão do Glue e valida os campos essenciais.

### 1) Usar o config base (aceita extras)

```python
import sys
from pydataetl import JobConfig, setup_logging, get_logger

cfg = JobConfig.load(argv=sys.argv[1:]).validate_business_rules()

setup_logging(
  log_level=cfg.log_level,
  job_name=cfg.job_name or 'unknown-job',
  dt_ref=cfg.dt_ref,
)

logger = get_logger(__name__)
logger.info(
  'Config carregada',
  extra_fields={
    'output_table': cfg.output_table,
    'output_database': cfg.output_database,
    'extras': cfg.extras(),
  },
)
```

Exemplo de execução local (Glue-like):

```bash
python meu_job.py \
  --GLUE_OUTPUT_TABLE=output_table \
  --GLUE_OUTPUT_DATABASE=analytics_db \
  --LOG_LEVEL=DEBUG \
  --DT_REF=AUTO \
  --MINHA_FLAG=true \
  --THRESHOLD=10
```

Os parâmetros não declarados no schema ficam em `cfg.extras()`.

### 2) Customizar com tipagem (recomendado)

Quando você quer “custom args” mas com validação/IDE/mypy, crie um schema próprio:

```python
from pydantic import Field
from pydataetl import JobConfig


class MyJobConfig(JobConfig):
  reprocess: bool = Field(default=False, validation_alias='REPROCESS')
  threshold: int = Field(default=0, validation_alias='THRESHOLD')


cfg = MyJobConfig.load(argv=sys.argv[1:]).validate_business_rules()
```

Assim:
- `output_table`, `output_database`, `dt_ref`, `log_level` continuam obrigatórios/validados.
- `reprocess/threshold` ficam tipados e validados.
- qualquer outro argumento ainda é aceito como extra (se você quiser permitir).

## 🔍 CloudWatch Logs Insights

Queries úteis:

```sql
-- Filtrar por job
fields @timestamp, message, metrics
| filter job_name = "my-etl-job"
| sort @timestamp desc

-- Erros
fields @timestamp, message, error
| filter level = "ERROR"
| sort @timestamp desc

-- Métricas de performance
fields @timestamp, metrics.duration_ms, message
| filter tags = "operation_end"
| stats avg(metrics.duration_ms) by message
```

## 📚 Documentação

Para mais detalhes, consulte a documentação completa em cada módulo.

## 🤝 Contribuindo

Contribuições são bem-vindas! Por favor, abra uma issue ou pull request.

## 📄 Licença

MIT License

