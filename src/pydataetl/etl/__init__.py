"""Módulo ETL do PyDataETL.

Este subpacote contém os componentes de ETL (reader/transformer/writer/config).

Notas de uso (API pública):
- Prefira `load_config(...)` em runtime (Glue/EMR/local): ele delega para o `load()` da config
    e aplica regras de parsing/precedência/defaults.
- Use `create_config(...)` quando você já tem os dados “prontos” e quer apenas instanciar.

Veja também: docs/config-factory.md
"""

from pydataetl.etl.mixins import LoggerMixin, SparkSessionMixin
from pydataetl.etl.args import get_job_args
from pydataetl.etl.factory import (
    RegistryError,
    create,
    create_config,
    load_config,
    create_job,
    create_reader,
    create_transformer,
    create_writer,
    get_registered_class,
    list_registered,
    register,
    register_config,
    register_job,
    register_reader,
    register_transformer,
    register_writer,
)

from pydataetl.etl.config import BaseJobConfig, JobConfig, StandardJobConfig
from pydataetl.etl.job import BaseJob, EMRJob, StandardJob, GlueJob
from pydataetl.etl.reader import (
    BaseReader,
    CSVReader,
    DynamoDBReader,
    IcebergReader,
    JSONReader,
    ORCReader,
    ParquetReader,
    RedshiftReader,
    SparkTableReader,
)
from pydataetl.etl.transformer import (
    BaseTransformer,
    PipelineTransformer,
)
from pydataetl.etl.writer import (
    BaseWriter,
    DataPathWriter,
    SparkTableWriter,
)
from pydataetl.etl.helpers import (
    create_glue_job,
    simple_dynamodb_source,
    simple_file_source,
    simple_iceberg_source,
    simple_redshift_source,
    simple_table_source,
)

__all__ = [
    # Args
    "get_job_args",
    # Mixins
    "LoggerMixin",
    "SparkSessionMixin",
    # Factory / Registry
    "RegistryError",
    "register",
    "register_config",
    "register_job",
    "register_reader",
    "register_transformer",
    "register_writer",
    "list_registered",
    "get_registered_class",
    "create",
    "create_config",
    "load_config",
    "create_job",
    "create_reader",
    "create_transformer",
    "create_writer",
    # Config
    "BaseJobConfig",
    "StandardJobConfig",
    "JobConfig",
    # Job
    "BaseJob",
    "StandardJob",
    "EMRJob",
    "GlueJob",
    # Reader
    "BaseReader",
    "SparkTableReader",
    "CSVReader",
    "ParquetReader",
    "JSONReader",
    "ORCReader",
    "IcebergReader",
    "DynamoDBReader",
    "RedshiftReader",
    # Transformer
    "BaseTransformer",
    "PipelineTransformer",
    # Writer
    "BaseWriter",
    "SparkTableWriter",
    "DataPathWriter",
    # Helpers
    "create_glue_job",
    "simple_table_source",
    "simple_file_source",
    "simple_iceberg_source",
    "simple_dynamodb_source",
    "simple_redshift_source",
]
