"""
Módulo de escrita de dados para PyDataETL.

Fornece classes abstratas e implementações concretas para escrita de dados,
com logging estruturado e tratamento de erros robusto.
"""

from abc import ABC, abstractmethod
from typing import List, Optional, Any
from pydataetl.core.logger import get_logger
from pydataetl.etl.factory import register_writer
from pydataetl.etl.mixins import LoggerMixin, SparkSessionMixin


logger = get_logger(__name__)


@register_writer(aliases=["base"])
class BaseWriter(LoggerMixin, SparkSessionMixin, ABC):
    """Writer base (abstrato) para destinos de dados.

    Objetivo: padronizar a interface de escrita via um único método `write()`.
    """

    def __init__(self, spark_session: Any, logger_instance: Any = None):
        self._init_spark_session(spark_session)
        self._init_logger(logger_instance)

    @abstractmethod
    def write(self, **kwargs) -> None:
        """Escreve dados no destino e não retorna valor."""
        raise NotImplementedError


@register_writer(aliases=["table"])
class SparkTableWriter(BaseWriter):
    """Writer para tabelas via Glue Data Catalog (Sink do GlueContext)."""

    def write(
        self,
        dataframe: Any,
        database_name: str,
        table_name: str,
        partition_columns: Optional[List[str]] = None,
        mode: str = "overwrite",
        format: str = "parquet",
        **kwargs,
    ) -> None:
        step = "writer.write_table"
        with self.logger.time_operation(
            "write_table",
            step=step,
            database_name=database_name,
            table_name=table_name,
            partition_columns=partition_columns,
            mode=mode,
            format=format,
        ):
            try:
                from awsglue.context import GlueContext
                from awsglue.dynamicframe import DynamicFrame

                glue_context = GlueContext(self.spark_session.sparkContext)

                if not isinstance(dataframe, DynamicFrame):
                    dynamic_frame = DynamicFrame.fromDF(
                        dataframe,
                        glue_context,
                        f"write_{table_name}",
                    )
                else:
                    dynamic_frame = dataframe

                row_count = dataframe.count() if hasattr(dataframe, "count") else None
                column_count = (
                    len(dataframe.columns) if hasattr(dataframe, "columns") else None
                )

                # Start de escrita pode ser redundante; mantemos em DEBUG.
                self.logger.debug(
                    f"Escrevendo tabela: {database_name}.{table_name}",
                    extra_fields={
                        "database_name": database_name,
                        "table_name": table_name,
                        "partition_columns": partition_columns,
                        "mode": mode,
                        "format": format,
                    },
                    metrics={
                        "row_count": row_count,
                        "column_count": column_count,
                    },
                    tags=["write", "table"],
                    step=step,
                )

                sink = glue_context.getSink(
                    connection_type="s3",
                    path=f"s3://{database_name}/{table_name}/",
                    enableUpdateCatalog=True,
                    updateBehavior="UPDATE_IN_DATABASE",
                    partitionKeys=partition_columns or [],
                    transformation_ctx=f"write_{table_name}",
                    **kwargs,
                )

                sink.setCatalogInfo(
                    catalogDatabase=database_name,
                    catalogTableName=table_name,
                )

                sink.setFormat(format)
                sink.writeFrame(dynamic_frame)

                self.logger.info(
                    f"Tabela escrita com sucesso: {database_name}.{table_name}",
                    extra_fields={
                        "database_name": database_name,
                        "table_name": table_name,
                        "partition_columns": partition_columns,
                        "mode": mode,
                        "format": format,
                    },
                    metrics={
                        "row_count": row_count,
                        "column_count": column_count,
                    },
                    tags=["write", "success"],
                    step=step,
                )

            except Exception as e:
                self.logger.error(
                    f"Erro ao escrever tabela {database_name}.{table_name}",
                    extra_fields={
                        "database_name": database_name,
                        "table_name": table_name,
                        "partition_columns": partition_columns,
                        "mode": mode,
                        "format": format,
                    },
                    exc_info=e,
                    tags=["error", "write_failed"],
                    step=step,
                )
                raise


@register_writer(aliases=["path"])
class DataPathWriter(BaseWriter):
    """Writer para paths (ex.: S3) usando DataFrameWriter do Spark."""

    def write(
        self,
        dataframe: Any,
        path: str,
        format: str = "parquet",
        mode: str = "overwrite",
        partition_columns: Optional[List[str]] = None,
        **kwargs,
    ) -> None:
        step = "writer.write_data"
        with self.logger.time_operation(
            "write_data",
            step=step,
            path=path,
            format=format,
            mode=mode,
            partition_columns=partition_columns,
        ):
            try:
                valid_formats = ["parquet", "csv", "json", "orc", "avro", "delta"]
                if format.lower() not in valid_formats:
                    raise ValueError(
                        f"Formato '{format}' não suportado. "
                        f"Formatos válidos: {valid_formats}"
                    )

                row_count = dataframe.count() if hasattr(dataframe, "count") else None
                column_count = (
                    len(dataframe.columns) if hasattr(dataframe, "columns") else None
                )

                # Start de escrita pode ser redundante; mantemos em DEBUG.
                self.logger.debug(
                    f"Escrevendo dados: {path}",
                    extra_fields={
                        "path": path,
                        "format": format,
                        "mode": mode,
                        "partition_columns": partition_columns,
                    },
                    metrics={
                        "row_count": row_count,
                        "column_count": column_count,
                    },
                    tags=["write", "s3"],
                    step=step,
                )

                writer = dataframe.write.mode(mode)
                if partition_columns:
                    writer = writer.partitionBy(*partition_columns)

                if format.lower() == "parquet":
                    writer.parquet(path, **kwargs)
                elif format.lower() == "csv":
                    writer.option("header", "true").csv(path, **kwargs)
                elif format.lower() == "json":
                    writer.json(path, **kwargs)
                elif format.lower() == "orc":
                    writer.orc(path, **kwargs)
                elif format.lower() == "avro":
                    writer.format("avro").save(path, **kwargs)
                elif format.lower() == "delta":
                    writer.format("delta").save(path, **kwargs)

                self.logger.info(
                    f"Dados escritos com sucesso: {path}",
                    extra_fields={
                        "path": path,
                        "format": format,
                        "mode": mode,
                        "partition_columns": partition_columns,
                    },
                    metrics={
                        "row_count": row_count,
                        "column_count": column_count,
                    },
                    tags=["write", "success"],
                    step=step,
                )

            except Exception as e:
                self.logger.error(
                    f"Erro ao escrever dados: {path}",
                    extra_fields={
                        "path": path,
                        "format": format,
                        "mode": mode,
                        "partition_columns": partition_columns,
                    },
                    exc_info=e,
                    tags=["error", "write_failed"],
                    step=step,
                )
                raise
