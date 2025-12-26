"""Funções helper para simplificar casos de uso comuns do ETL.

Fornece funções de conveniência para reduzir verbosidade nos scripts.
"""

from __future__ import annotations

from typing import Any, Mapping
from datetime import date, datetime

from pydataetl.etl.job import StandardJob


def create_glue_job(
    input_sources: dict[str, dict[str, Any]],
    runtime_args: Mapping[str, str],
    default_dt_ref: date | datetime | str | None = None,
    transformer_name: str = "pipeline",
    output_path: str | None = None,
    output_partitions: list[str] | None = None,
    output_write_mode: str = "overwrite",
    *,
    spark_session: Any | None = None,
) -> StandardJob:
    """Cria um StandardJob configurado com defaults sensatos.

    Função de conveniência para reduzir verbosidade nos scripts.

    Args:
        input_sources: Dicionário de fontes de entrada (formato input_table_params)
        runtime_args: Args já parseados do runtime (Glue/EMR/local)
        default_dt_ref: Default dinâmico para DT_REF quando vier como 'auto'
        transformer_name: Nome/alias do Transformer no factory (default: "pipeline")
        output_path: Path S3 para escrita (None = usar tabela do config)
        output_partitions: Colunas de partição (None = ["dt_ref"])
        output_write_mode: Modo de escrita (default: "overwrite")
        spark_session: SparkSession (opcional). Se omitida, o Job tenta inicializar via mixin.

    Returns:
        StandardJob configurado e pronto para executar

    Examples:
        ```python
            import sys
            from pydataetl import get_job_args

            runtime_args = get_job_args(argv=sys.argv)

        job = create_glue_job(
            input_sources={
                "source": {
                    "read_mode": "table",
                    "database_name": "db",
                    "table_name": "table",
                }
            },
            runtime_args=runtime_args,
            default_dt_ref="20250101",
            spark_session=spark,
        )
        job.run()
        ```
    """
    # Writer e opções são definidos pelo helper, mas a instância do writer é criada pelo Job via factory.
    writer_name = "table"
    output_options: dict[str, Any] = {}

    if output_path:
        # Escrever em path S3
        writer_name = "path"
        output_options = {
            "path": output_path,
            "mode": output_write_mode,
            "format": "parquet",
        }
        if output_partitions:
            output_options["partition_columns"] = output_partitions
    else:
        # Escrever em tabela (default)
        output_options = {
            "mode": output_write_mode,
            "format": "parquet",
        }
        if output_partitions is None:
            output_partitions = ["dt_ref"]
        if output_partitions:
            output_options["partition_columns"] = output_partitions

    return StandardJob(
        spark_session=spark_session,
        runtime_args=runtime_args,
        default_dt_ref=default_dt_ref,
        input_table_params=input_sources,
        transformer_name=transformer_name,
        writer_name=writer_name,
        output_options=output_options,
    )


def simple_table_source(
    database: str,
    table: str,
    columns: list[str] | None = None,
    partition_filter: str | None = None,
) -> dict[str, Any]:
    """Helper para criar entrada de fonte de tabela.

    Args:
        database: Nome do database
        table: Nome da tabela
        columns: Colunas para ler (None = todas)
        partition_filter: Filtro de partição (ex: "dt_ref = '20250101'")

    Returns:
        Dicionário configurado para input_table_params

    Example:
        ```python
        sources = {
            "source1": simple_table_source("db", "table1"),
            "source2": simple_table_source("db", "table2", columns=["col1", "col2"]),
        }
        ```
    """
    return {
        "read_mode": "table",
        "database_name": database,
        "table_name": table,
        "columns_to_read": columns,
        "partition_filter": partition_filter,
    }


def simple_file_source(
    path: str,
    format: str = "parquet",  # parquet, csv, json, orc
    columns: list[str] | None = None,
    partition_filter: str | None = None,
) -> dict[str, Any]:
    """Helper para criar entrada de fonte de arquivo.

    Args:
        path: Path S3 (ex: "s3://bucket/path/")
        format: Formato do arquivo (parquet, csv, json, orc)
        columns: Colunas para ler (None = todas)
        partition_filter: Filtro de partição (ex: "dt_ref = '20250101'")

    Returns:
        Dicionário configurado para input_table_params

    Example:
        ```python
        sources = {
            "file1": simple_file_source("s3://bucket/data/", format="parquet"),
        }
        ```
    """
    return {
        "read_mode": format,
        "path": path,
        "columns_to_read": columns,
        "partition_filter": partition_filter,
    }


def simple_iceberg_source(
    table: str,
    columns: list[str] | None = None,
    partition_filter: str | None = None,
) -> dict[str, Any]:
    """Helper para criar entrada de fonte Iceberg.

    Args:
        table: Identificador da tabela (ex.: "db.table" ou path dependendo do runtime)
        columns: Colunas para ler (None = todas)
        partition_filter: Filtro de partição (ex: "dt_ref = '20250101'")

    Returns:
        Dicionário configurado para input_table_params
    """
    return {
        "read_mode": "iceberg",
        "table": table,
        "columns_to_read": columns,
        "partition_filter": partition_filter,
    }


def simple_dynamodb_source(
    table_name: str,
    columns: list[str] | None = None,
    *,
    read_percent: float | None = None,
    splits: int | None = None,
    additional_options: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Helper para criar entrada de fonte DynamoDB.

    Observação: este reader depende de `awsglue` (runtime Glue).

    Args:
        table_name: Nome da tabela no DynamoDB
        columns: Colunas para ler (None = todas)
        read_percent: Percentual de throughput de leitura (ex.: 0.5)
        splits: Número de splits/partições de leitura
        additional_options: Opções extras passadas para o Glue (connection_options)

    Returns:
        Dicionário configurado para input_table_params
    """
    return {
        "read_mode": "dynamodb",
        "table_name": table_name,
        "columns_to_read": columns,
        "read_percent": read_percent,
        "splits": splits,
        "additional_options": dict(additional_options) if additional_options else None,
    }


def simple_redshift_source(
    *,
    # Preferido: usar Glue Connection.
    connection_name: str | None = None,
    dbtable: str | None = None,
    query: str | None = None,
    # Avançado/escape hatch: passar o dict final diretamente.
    connection_options: Mapping[str, Any] | None = None,
    additional_options: Mapping[str, Any] | None = None,
    temp_dir: str,
    columns: list[str] | None = None,
    filter_expr: str | None = None,
) -> dict[str, Any]:
    """Helper para criar entrada de fonte Redshift.

    Observação: este reader depende de `awsglue` (runtime Glue) e normalmente
    exige um `temp_dir` em S3.

    Args:
        connection_name: Nome do Glue Connection configurado para Redshift.
        dbtable: Tabela no Redshift (ex.: "schema.tabela"). Informe dbtable OU query.
        query: Query SQL no Redshift. Informe query OU dbtable.
        connection_options: (opcional) Dict final de connection_options do Glue.
        additional_options: (opcional) Merge de opções extras no connection_options.
        temp_dir: Diretório temporário em S3 (ex.: s3://.../tmp/) para staging.
        columns: Colunas para ler (None = todas)
        filter_expr: Filtro Spark SQL (mapeado para partition_filter no job)

    Returns:
        Dicionário configurado para input_table_params
    """
    if connection_options is None:
        if not connection_name or not connection_name.strip():
            raise ValueError(
                "simple_redshift_source: informe connection_name (Glue Connection) ou connection_options"
            )
        if bool(dbtable) == bool(query):
            raise ValueError(
                "simple_redshift_source: informe exatamente um entre dbtable ou query"
            )
        built: dict[str, Any] = {
            "connectionName": connection_name,
            # Sugestão padrão quando usando Glue Connection.
            # Mantemos como string para compatibilidade com Glue.
            "useConnectionProperties": "true",
        }
        if dbtable:
            built["dbtable"] = dbtable
        if query:
            built["query"] = query
        if additional_options:
            built.update(dict(additional_options))
        connection_options = built
    else:
        connection_options = dict(connection_options)
        if additional_options:
            connection_options.update(dict(additional_options))

    return {
        "read_mode": "redshift",
        "connection_options": connection_options,
        "temp_dir": temp_dir,
        "columns_to_read": columns,
        "partition_filter": filter_expr,
    }
