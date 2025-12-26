"""Mixins compartilhados para o módulo ETL.

Objetivo: reduzir duplicação e manter as classes (Job/Reader/Writer/Transformer)
com inicialização consistente e simples.

- `LoggerMixin`: padroniza `self.logger`
- `SparkSessionMixin`: padroniza `self.spark_session`
"""

from __future__ import annotations

from typing import Any

from pydataetl.core.logger import get_logger


class LoggerMixin:
    """Mixin para injetar `self.logger` com defaults sensatos."""

    logger: Any

    def _init_logger(
        self, logger_instance: Any = None, *, logger_name: str | None = None
    ) -> None:
        self.logger = logger_instance or get_logger(
            logger_name or self.__class__.__name__
        )


class SparkSessionMixin:
    """Mixin para armazenar `self.spark_session` (SparkSession do Glue/Spark)."""

    spark_session: Any

    def _init_spark_session(self, spark_session: Any | None = None) -> None:
        """Inicializa `self.spark_session`.

        - Se `spark_session` for fornecida, apenas armazena.
        - Caso contrário, tenta criar/obter via `pyspark.sql.SparkSession.builder.getOrCreate()`.

        Observação:
        - Em AWS Glue, normalmente existe um Spark runtime disponível.
        - Em execução local, isso requer `pyspark` instalado.
        """

        if spark_session is not None:
            self.spark_session = spark_session
            return

        try:
            from pyspark.sql import SparkSession  # type: ignore

            self.spark_session = SparkSession.builder.getOrCreate()
        except ModuleNotFoundError as e:
            raise RuntimeError(
                "SparkSession não foi fornecida e PySpark não está disponível. "
                "Passe `spark_session=` explicitamente ou instale `pyspark`."
            ) from e
