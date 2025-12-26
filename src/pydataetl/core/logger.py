"""Sistema de logging estruturado para PyDataETL.

Fornece logging em JSON otimizado para CloudWatch Logs Insights.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from contextlib import contextmanager
from datetime import datetime, date
from typing import Any

# Logger global configurado
_logger_instance: logging.Logger | None = None


def setup_logging(
    log_level: str = "INFO",
    job_name: str | None = None,
    dt_ref: str | date | None = None,
    prefix_step_in_message: bool | None = None,
) -> None:
    """Configura logging estruturado para o job.

    Args:
        log_level: Nível de log (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        job_name: Nome do job
        dt_ref: Data de referência (string ou date)
    """
    global _logger_instance

    # Converter log_level para constante do logging
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)

    # Opção para leitura humana em stdout: prefixar message com "[STEP] ...".
    # Por padrão fica desligado para não alterar logs já existentes.
    if prefix_step_in_message is None:
        prefix_step_in_message = str(
            os.environ.get("LOG_PREFIX_STEP", "0")
        ).strip().lower() in {
            "1",
            "true",
            "yes",
            "y",
            "on",
        }

    # Criar formatter JSON
    formatter = StructuredFormatter(
        job_name=job_name,
        dt_ref=dt_ref,
        prefix_step_in_message=prefix_step_in_message,
    )

    # Handler para stdout (CloudWatch captura stdout)
    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(numeric_level)
    handler.setFormatter(formatter)

    # Configurar root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(numeric_level)
    root_logger.handlers = [handler]  # Substituir handlers existentes

    _logger_instance = root_logger


def get_logger(name: str) -> StructuredLogger:
    """Retorna um logger estruturado para o módulo especificado.

    Args:
        name: Nome do logger (geralmente __name__)

    Returns:
        Instância de StructuredLogger
    """
    base_logger = logging.getLogger(name)
    return StructuredLogger(base_logger)


class StructuredFormatter(logging.Formatter):
    """Formatter que gera logs em JSON estruturado."""

    def __init__(
        self,
        job_name: str | None = None,
        dt_ref: str | date | None = None,
        prefix_step_in_message: bool = False,
    ):
        super().__init__()
        self.job_name = job_name
        self.dt_ref = str(dt_ref) if dt_ref else None
        self.prefix_step_in_message = prefix_step_in_message

    def format(self, record: logging.LogRecord) -> str:
        """Formata o log como JSON."""
        message = record.getMessage()
        step = getattr(record, "step", None)
        if self.prefix_step_in_message and step:
            prefix = f"[{step}] "
            if not message.startswith(prefix):
                message = prefix + message

        log_data = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "message": message,
            "logger": record.name,
        }

        # Adicionar contexto do job
        if self.job_name:
            log_data["job_name"] = self.job_name
        if self.dt_ref:
            log_data["dt_ref"] = self.dt_ref

        # Adicionar campos extras se existirem
        if hasattr(record, "extra_fields"):
            log_data.update(record.extra_fields)

        # Adicionar métricas se existirem
        if hasattr(record, "metrics"):
            log_data["metrics"] = record.metrics

        # Adicionar tags se existirem
        if hasattr(record, "tags"):
            log_data["tags"] = record.tags

        # Adicionar step se existir
        if hasattr(record, "step"):
            log_data["step"] = record.step

        # Adicionar erro se existir
        if record.exc_info:
            log_data["error"] = self.formatException(record.exc_info)

        # `extra_fields` pode conter tipos não serializáveis em JSON (ex.: date, datetime).
        # Usamos `default=str` para garantir que o logging nunca quebre o job.
        return json.dumps(log_data, ensure_ascii=False, default=str)


class StructuredLogger:
    """Wrapper para logger padrão com interface estruturada."""

    def __init__(self, base_logger: logging.Logger):
        self._logger = base_logger

    def _log(
        self,
        level: int,
        message: str,
        extra_fields: dict[str, Any] | None = None,
        tags: list[str] | None = None,
        metrics: dict[str, Any] | None = None,
        step: str | None = None,
        exc_info: Any = None,
    ) -> None:
        """Log interno com campos estruturados."""
        extra = {}
        if extra_fields:
            extra["extra_fields"] = extra_fields
        if tags:
            extra["tags"] = tags
        if metrics:
            extra["metrics"] = metrics
        if step:
            extra["step"] = step

        self._logger.log(level, message, extra=extra, exc_info=exc_info)

    def debug(
        self,
        message: str,
        *,
        extra_fields: dict[str, Any] | None = None,
        tags: list[str] | None = None,
        metrics: dict[str, Any] | None = None,
        step: str | None = None,
    ) -> None:
        """Log nível DEBUG."""
        self._log(
            logging.DEBUG,
            message,
            extra_fields=extra_fields,
            tags=tags,
            metrics=metrics,
            step=step,
        )

    def info(
        self,
        message: str,
        *,
        extra_fields: dict[str, Any] | None = None,
        tags: list[str] | None = None,
        metrics: dict[str, Any] | None = None,
        step: str | None = None,
    ) -> None:
        """Log nível INFO."""
        self._log(
            logging.INFO,
            message,
            extra_fields=extra_fields,
            tags=tags,
            metrics=metrics,
            step=step,
        )

    def warning(
        self,
        message: str,
        *,
        extra_fields: dict[str, Any] | None = None,
        tags: list[str] | None = None,
        metrics: dict[str, Any] | None = None,
        step: str | None = None,
    ) -> None:
        """Log nível WARNING."""
        self._log(
            logging.WARNING,
            message,
            extra_fields=extra_fields,
            tags=tags,
            metrics=metrics,
            step=step,
        )

    def error(
        self,
        message: str,
        *,
        extra_fields: dict[str, Any] | None = None,
        tags: list[str] | None = None,
        metrics: dict[str, Any] | None = None,
        step: str | None = None,
        exc_info: Exception | None = None,
    ) -> None:
        """Log nível ERROR."""
        self._log(
            logging.ERROR,
            message,
            extra_fields=extra_fields,
            tags=tags,
            metrics=metrics,
            step=step,
            exc_info=exc_info,
        )

    def critical(
        self,
        message: str,
        *,
        extra_fields: dict[str, Any] | None = None,
        tags: list[str] | None = None,
        metrics: dict[str, Any] | None = None,
        step: str | None = None,
    ) -> None:
        """Log nível CRITICAL."""
        self._log(
            logging.CRITICAL,
            message,
            extra_fields=extra_fields,
            tags=tags,
            metrics=metrics,
            step=step,
        )

    @contextmanager
    def time_operation(self, operation_name: str, **extra_fields):
        """Context manager para medir tempo de operações.

        Usage:
            with logger.time_operation("read_table", table="my_table"):
                # código da operação
        """
        step = extra_fields.pop("step", operation_name)
        start_time = time.time()
        try:
            yield
        except BaseException:
            duration_ms = (time.time() - start_time) * 1000
            # Se a operação falhar, logamos com ERROR e preservamos stacktrace.
            self.error(
                f"Operação falhou: {operation_name}",
                extra_fields={**extra_fields, "operation": operation_name},
                step=step,
                metrics={"duration_ms": round(duration_ms, 2)},
                tags=["operation_end", "error"],
                exc_info=True,
            )
            raise
        else:
            duration_ms = (time.time() - start_time) * 1000
            # Timing tende a ser muito verboso em pipelines Spark.
            # Mantemos em DEBUG por padrão; basta subir LOG_LEVEL para ver.
            self.debug(
                f"Operação concluída: {operation_name}",
                extra_fields={**extra_fields, "operation": operation_name},
                step=step,
                metrics={"duration_ms": round(duration_ms, 2)},
                tags=["operation_end", "success"],
            )

    def log_dataframe_info(
        self,
        df_name: str,
        row_count: int | None = None,
        column_count: int | None = None,
        step: str | None = None,
        **extra_fields,
    ) -> None:
        """Log informações sobre um DataFrame.

        Args:
            df_name: Nome/identificador do DataFrame
            row_count: Número de linhas
            column_count: Número de colunas
            **extra_fields: Campos adicionais para o log
        """
        metrics = {}
        if row_count is not None:
            metrics["row_count"] = row_count
        if column_count is not None:
            metrics["column_count"] = column_count

        # Métricas de dataframe (count/columns) são úteis para debug e auditoria,
        # mas podem poluir bastante em jobs com muitas fontes/steps.
        self.debug(
            f"DataFrame processado: {df_name}",
            extra_fields=extra_fields,
            metrics=metrics if metrics else None,
            tags=["dataframe_info"],
            step=step,
        )
