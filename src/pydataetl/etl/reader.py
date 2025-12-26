"""
Módulo de leitura de dados para PyDataETL.

Fornece classes abstratas e implementações concretas para leitura de dados,
com logging estruturado e tratamento de erros robusto.
"""

from abc import ABC, abstractmethod
from typing import List, Optional, Any, Mapping
from pydataetl.core.logger import get_logger
from pydataetl.etl.factory import register_reader
from pydataetl.etl.mixins import LoggerMixin, SparkSessionMixin


logger = get_logger(__name__)


@register_reader(aliases=["base"])
class BaseReader(LoggerMixin, SparkSessionMixin, ABC):
    """Reader base (abstrato) para fontes de dados.

    Objetivo: padronizar a interface de leitura via um único método `read()`.
    """

    def __init__(self, spark_session: Any, logger_instance: Any = None):
        self._init_spark_session(spark_session)
        self._init_logger(logger_instance)

    @abstractmethod
    def read(self, **kwargs) -> Any:
        """Executa leitura e retorna um DataFrame do Spark (ou equivalente)."""
        raise NotImplementedError


@register_reader(aliases=["table"])
class SparkTableReader(BaseReader):
    """Reader para tabelas via Glue Data Catalog (DynamicFrame -> DataFrame)."""

    def read(
        self,
        database_name: str,
        table_name: str,
        columns: Optional[List[str]] = None,
        partition_filter: Optional[str] = None,
        **kwargs,
    ) -> Any:
        step = "reader.read_table"
        with self.logger.time_operation(
            "read_table",
            step=step,
            database_name=database_name,
            table_name=table_name,
            columns_count=len(columns) if columns else None,
            partition_filter=partition_filter,
        ):
            try:
                from awsglue.context import GlueContext

                glue_context = GlueContext(self.spark_session.sparkContext)

                self.logger.debug(
                    f"Lendo tabela: {database_name}.{table_name}",
                    extra_fields={
                        "database_name": database_name,
                        "table_name": table_name,
                        "columns": columns,
                        "partition_filter": partition_filter,
                    },
                    tags=["read", "table"],
                    step=step,
                )

                dynamic_frame = glue_context.create_dynamic_frame.from_catalog(
                    database=database_name,
                    table_name=table_name,
                    push_down_predicate=partition_filter,
                    transformation_ctx=f"read_{table_name}",
                    **kwargs,
                )

                if columns:
                    dynamic_frame = dynamic_frame.select_fields(columns)

                df = dynamic_frame.toDF()

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name=f"{database_name}.{table_name}",
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    database_name=database_name,
                    table_name=table_name,
                    read_mode="table",
                )

                return df

            except Exception as e:
                self.logger.error(
                    f"Erro ao ler tabela {database_name}.{table_name}",
                    extra_fields={
                        "database_name": database_name,
                        "table_name": table_name,
                        "columns": columns,
                        "partition_filter": partition_filter,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise


@register_reader(aliases=["csv"])
class CSVReader(BaseReader):
    """Reader para arquivos CSV (ex.: S3)."""

    def read(
        self,
        path: str,
        columns: Optional[List[str]] = None,
        header: bool = True,
        delimiter: str = ",",
        **kwargs,
    ) -> Any:
        step = "reader.read_csv"
        with self.logger.time_operation(
            "read_csv",
            step=step,
            path=path,
            columns_count=len(columns) if columns else None,
        ):
            try:
                self.logger.debug(
                    f"Lendo arquivo CSV: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                        "header": header,
                        "delimiter": delimiter,
                    },
                    tags=["read", "csv"],
                    step=step,
                )

                df = self.spark_session.read.csv(
                    path,
                    header=header,
                    sep=delimiter,
                    inferSchema=True,
                    **kwargs,
                )

                if columns:
                    df = df.select(*columns)

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name=path,
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    read_mode="csv",
                    path=path,
                )

                return df

            except Exception as e:
                self.logger.error(
                    f"Erro ao ler arquivo CSV: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise


@register_reader(aliases=["parquet"])
class ParquetReader(BaseReader):
    """Reader para arquivos Parquet (ex.: S3)."""

    def read(
        self,
        path: str,
        columns: Optional[List[str]] = None,
        partition_filter: Optional[str] = None,
        **kwargs,
    ) -> Any:
        step = "reader.read_parquet"
        with self.logger.time_operation(
            "read_parquet",
            step=step,
            path=path,
            columns_count=len(columns) if columns else None,
            partition_filter=partition_filter,
        ):
            try:
                self.logger.debug(
                    f"Lendo arquivo(s) Parquet: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                        "partition_filter": partition_filter,
                    },
                    tags=["read", "parquet"],
                    step=step,
                )

                df = self.spark_session.read.parquet(path, **kwargs)

                if partition_filter:
                    df = df.filter(partition_filter)

                if columns:
                    df = df.select(*columns)

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name=path,
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    read_mode="parquet",
                    path=path,
                )

                return df

            except Exception as e:
                self.logger.error(
                    f"Erro ao ler arquivo(s) Parquet: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                        "partition_filter": partition_filter,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise


@register_reader(aliases=["json"])
class JSONReader(BaseReader):
    """Reader para arquivos JSON (ex.: S3)."""

    def read(
        self,
        path: str,
        columns: Optional[List[str]] = None,
        **kwargs,
    ) -> Any:
        step = "reader.read_json"
        with self.logger.time_operation(
            "read_json",
            step=step,
            path=path,
            columns_count=len(columns) if columns else None,
        ):
            try:
                self.logger.debug(
                    f"Lendo arquivo(s) JSON: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                    },
                    tags=["read", "json"],
                    step=step,
                )

                df = self.spark_session.read.json(path, **kwargs)

                if columns:
                    df = df.select(*columns)

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name=path,
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    read_mode="json",
                    path=path,
                )

                return df

            except Exception as e:
                self.logger.error(
                    f"Erro ao ler arquivo(s) JSON: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise


@register_reader(aliases=["orc"])
class ORCReader(BaseReader):
    """Reader para arquivos ORC (ex.: S3)."""

    def read(
        self,
        path: str,
        columns: Optional[List[str]] = None,
        partition_filter: Optional[str] = None,
        **kwargs,
    ) -> Any:
        step = "reader.read_orc"
        with self.logger.time_operation(
            "read_orc",
            step=step,
            path=path,
            columns_count=len(columns) if columns else None,
            partition_filter=partition_filter,
        ):
            try:
                self.logger.debug(
                    f"Lendo arquivo(s) ORC: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                        "partition_filter": partition_filter,
                    },
                    tags=["read", "orc"],
                    step=step,
                )

                df = self.spark_session.read.orc(path, **kwargs)

                if partition_filter:
                    df = df.filter(partition_filter)

                if columns:
                    df = df.select(*columns)

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name=path,
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    read_mode="orc",
                    path=path,
                )

                return df

            except Exception as e:
                self.logger.error(
                    f"Erro ao ler arquivo(s) ORC: {path}",
                    extra_fields={
                        "path": path,
                        "columns": columns,
                        "partition_filter": partition_filter,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise


@register_reader(aliases=["iceberg"])
class IcebergReader(BaseReader):
    """Reader para tabelas Apache Iceberg via Spark.

    Observação: a forma do `identifier` depende do catálogo configurado.
    Exemplos comuns:
    - "glue_catalog.db.table"
    - "spark_catalog.db.table"
    """

    def read(
        self,
        identifier: str,
        columns: Optional[List[str]] = None,
        filter_expr: Optional[str] = None,
        **kwargs,
    ) -> Any:
        step = "reader.read_iceberg"
        with self.logger.time_operation(
            "read_iceberg",
            step=step,
            identifier=identifier,
            columns_count=len(columns) if columns else None,
            filter_expr=filter_expr,
        ):
            try:
                self.logger.debug(
                    f"Lendo tabela Iceberg: {identifier}",
                    extra_fields={
                        "identifier": identifier,
                        "columns": columns,
                        "filter_expr": filter_expr,
                    },
                    tags=["read", "iceberg"],
                    step=step,
                )

                reader = self.spark_session.read.format("iceberg")
                for k, v in kwargs.items():
                    reader = reader.option(str(k), str(v))

                df = reader.load(identifier)

                if filter_expr:
                    df = df.filter(filter_expr)

                if columns:
                    df = df.select(*columns)

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name=identifier,
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    read_mode="iceberg",
                    identifier=identifier,
                )

                return df

            except Exception as e:
                self.logger.error(
                    f"Erro ao ler tabela Iceberg: {identifier}",
                    extra_fields={
                        "identifier": identifier,
                        "columns": columns,
                        "filter_expr": filter_expr,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise


@register_reader(aliases=["dynamodb"])
class DynamoDBReader(BaseReader):
    """Reader para tabelas DynamoDB via AWS Glue (DynamicFrame -> DataFrame).

    Observação:
    - Requer runtime com `awsglue` disponível (ex.: AWS Glue).
    - A leitura é feita via GlueContext.create_dynamic_frame.from_options.
    """

    def read(
        self,
        table_name: str,
        columns: Optional[List[str]] = None,
        read_percent: float | None = None,
        splits: int | None = None,
        additional_options: Mapping[str, Any] | None = None,
        **kwargs,
    ) -> Any:
        step = "reader.read_dynamodb"
        with self.logger.time_operation(
            "read_dynamodb",
            step=step,
            table_name=table_name,
            columns_count=len(columns) if columns else None,
            read_percent=read_percent,
            splits=splits,
        ):
            try:
                from awsglue.context import GlueContext

                glue_context = GlueContext(self.spark_session.sparkContext)

                connection_options: dict[str, Any] = {
                    "dynamodb.input.tableName": table_name,
                }
                if read_percent is not None:
                    connection_options["dynamodb.throughput.read.percent"] = str(
                        read_percent
                    )
                if splits is not None:
                    connection_options["dynamodb.splits"] = str(splits)
                if additional_options:
                    connection_options.update(dict(additional_options))

                self.logger.debug(
                    f"Lendo tabela DynamoDB: {table_name}",
                    extra_fields={
                        "table_name": table_name,
                        "columns": columns,
                        "read_percent": read_percent,
                        "splits": splits,
                        "additional_options_keys": list(additional_options.keys())
                        if additional_options
                        else None,
                    },
                    tags=["read", "dynamodb"],
                    step=step,
                )

                dynamic_frame = glue_context.create_dynamic_frame.from_options(
                    connection_type="dynamodb",
                    connection_options=connection_options,
                    transformation_ctx=f"read_dynamodb_{table_name}",
                    **kwargs,
                )

                df = dynamic_frame.toDF()

                if columns:
                    df = df.select(*columns)

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name=table_name,
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    read_mode="dynamodb",
                    table_name=table_name,
                )

                return df

            except ModuleNotFoundError as e:
                raise RuntimeError(
                    "DynamoDBReader requer o runtime do AWS Glue (awsglue). "
                    "Em execução local, rode dentro do container Glue ou instale/configure Glue libs."
                ) from e
            except Exception as e:
                self.logger.error(
                    f"Erro ao ler DynamoDB: {table_name}",
                    extra_fields={
                        "table_name": table_name,
                        "columns": columns,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise


@register_reader(aliases=["redshift"])
class RedshiftReader(BaseReader):
    """Reader para Redshift via AWS Glue (DynamicFrame -> DataFrame).

    Observação:
    - Requer runtime com `awsglue` disponível (ex.: AWS Glue).
    - Normalmente exige um `redshift_tmp_dir` em S3 para staging.
    - `connection_options` deve conter ao menos `dbtable` ou `query`,
      e credenciais/connectionName conforme o ambiente.
    """

    def read(
        self,
        connection_options: Mapping[str, Any],
        temp_dir: str,
        columns: Optional[List[str]] = None,
        filter_expr: Optional[str] = None,
        **kwargs,
    ) -> Any:
        step = "reader.read_redshift"
        with self.logger.time_operation(
            "read_redshift",
            step=step,
            has_dbtable=bool(connection_options.get("dbtable")),
            has_query=bool(connection_options.get("query")),
            columns_count=len(columns) if columns else None,
            filter_expr=filter_expr,
        ):
            try:
                from awsglue.context import GlueContext

                glue_context = GlueContext(self.spark_session.sparkContext)

                self.logger.debug(
                    "Lendo Redshift",
                    extra_fields={
                        "connection_options_keys": list(connection_options.keys()),
                        "temp_dir": temp_dir,
                        "columns": columns,
                        "filter_expr": filter_expr,
                    },
                    tags=["read", "redshift"],
                    step=step,
                )

                dynamic_frame = glue_context.create_dynamic_frame.from_options(
                    connection_type="redshift",
                    connection_options=dict(connection_options),
                    redshift_tmp_dir=temp_dir,
                    transformation_ctx="read_redshift",
                    **kwargs,
                )

                df = dynamic_frame.toDF()

                if filter_expr:
                    df = df.filter(filter_expr)

                if columns:
                    df = df.select(*columns)

                row_count = df.count()
                column_count = len(df.columns)

                self.logger.log_dataframe_info(
                    df_name="redshift",
                    row_count=row_count,
                    column_count=column_count,
                    step=step,
                    read_mode="redshift",
                )

                return df

            except ModuleNotFoundError as e:
                raise RuntimeError(
                    "RedshiftReader requer o runtime do AWS Glue (awsglue). "
                    "Em execução local, rode dentro do container Glue ou instale/configure Glue libs."
                ) from e
            except Exception as e:
                self.logger.error(
                    "Erro ao ler Redshift",
                    extra_fields={
                        "connection_options_keys": list(connection_options.keys()),
                        "temp_dir": temp_dir,
                        "columns": columns,
                        "filter_expr": filter_expr,
                    },
                    exc_info=e,
                    tags=["error", "read_failed"],
                    step=step,
                )
                raise
