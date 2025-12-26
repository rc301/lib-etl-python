"""
PyDataETL - Biblioteca de utilitários para ETL no AWS Glue

Biblioteca moderna e robusta para operações comuns de ETL,
otimizada para AWS Glue 4.0 com logging estruturado.

Fornece classes abstratas (ABC) que forçam implementação de métodos obrigatórios,
permitindo uso direto das implementações padrão ou customização via herança.
"""

__version__ = "1.0.0"
__author__ = "Data Engineering Team"

from pydataetl.core.logger import get_logger, setup_logging
from pydataetl.etl import (
    JobConfig,
    StandardJobConfig,
    LoggerMixin,
    SparkSessionMixin,
    get_job_args,
    load_config,
    create_glue_job,
    simple_file_source,
    simple_iceberg_source,
    simple_dynamodb_source,
    simple_redshift_source,
    simple_table_source,
)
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
from pydataetl.etl.transformer import BaseTransformer, PipelineTransformer
from pydataetl.etl.writer import BaseWriter, DataPathWriter, SparkTableWriter
from pydataetl.etl.job import BaseJob, EMRJob, StandardJob

__all__ = [
    # Logger
    "setup_logging",
    "get_logger",
    # Args
    "get_job_args",
    "load_config",
    # Mixins
    "LoggerMixin",
    "SparkSessionMixin",
    # Readers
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
    # Job
    "BaseJob",
    "StandardJob",
    "EMRJob",
    # Config
    "StandardJobConfig",
    "JobConfig",
    # Helpers
    "create_glue_job",
    "simple_table_source",
    "simple_file_source",
    "simple_iceberg_source",
    "simple_dynamodb_source",
    "simple_redshift_source",
]
