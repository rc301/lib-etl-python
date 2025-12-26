"""pydataetl.etl.job

Orquestração do ETL (job) chamando reader -> transformer -> writer.

O objetivo deste módulo é fornecer uma API simples para quem implementa jobs:
- O desenvolvedor foca na regra de negócio no Transformer.
- No fim, instancia uma implementação de Job (ex.: StandardJob) e chama `run()`.
"""

from __future__ import annotations

import os
from abc import ABC, abstractmethod
from datetime import date, datetime
from typing import Any, Dict, Mapping, Optional

from pydataetl.etl.factory import (
    create_reader,
    create_transformer,
    create_writer,
    load_config,
    register_job,
)
from pydataetl.etl.mixins import LoggerMixin, SparkSessionMixin
from pydataetl.etl.transformer import BaseTransformer
from pydataetl.etl.writer import BaseWriter, DataPathWriter, SparkTableWriter


@register_job(aliases=["base"])
class BaseJob(LoggerMixin, ABC):
    """Base (abstrata) de um Job.

    Implementações concretas (Glue/EMR/etc) devem fornecer `run()`.
    """

    def __init__(self, logger_instance: Any = None):
        self._init_logger(logger_instance)

    @abstractmethod
    def run(self) -> Any:
        """Executa o job ponta-a-ponta."""
        raise NotImplementedError


@register_job(aliases=["standard"])
class StandardJob(SparkSessionMixin, BaseJob):
    """Job padrão para execução em AWS Glue 4.0/5.0.

    Orquestra o pipeline ETL completo: READ -> TRANSFORM -> WRITE.

    Para casos simples, use a função helper `create_glue_job()` que simplifica a configuração.
    Para casos complexos ou customizações, use esta classe diretamente.

    Fluxo de execução:
    1. read_sources(): Lê todas as fontes definidas em input_table_params
    2. transform(): Aplica transformações usando o Transformer fornecido
    3. write(): Escreve o resultado usando o Writer fornecido

    Args:
        spark_session: SparkSession do AWS Glue
        runtime_args: Args já parseados do runtime (Glue/EMR/local)
        default_dt_ref: Default dinâmico para DT_REF quando vier como 'auto'
        config_name: Nome/alias da Config registrada no factory (default: "standard")
        input_table_params: Fontes de entrada no formato:
            {
                "alias": {
                    "read_mode": "table"|"csv"|"parquet"|"json"|"orc"|"iceberg"|"dynamodb"|"redshift",
                    # Para tabelas (read_mode="table"):
                    "database_name": "nome_do_database",
                    "table_name": "nome_da_tabela",
                    "columns_to_read": ["col1", "col2"] | None,  # opcional
                    "partition_filter": "dt_ref = '20250101'" | None,  # opcional
                    # Para arquivos (read_mode="parquet"|"csv"|etc):
                    "path": "s3://bucket/path/to/data/",
                    "columns_to_read": ["col1", "col2"] | None,  # opcional
                    "partition_filter": "dt_ref = '20250101'" | None,  # opcional
                }
            }
        transformer_name: Nome/alias do Transformer registrado no factory (default: "pipeline")
        writer_name: Nome/alias do Writer registrado no factory (default: "table")
        output_options: Opções adicionais para escrita (mode, partition_columns, etc)
        logger_instance: Logger customizado (None = usar logger padrão)

    Examples:
        ```python
        # Uso simples com helper (recomendado):
        from pydataetl import get_job_args
        from pydataetl.etl import create_glue_job, simple_table_source

        runtime_args = get_job_args(argv=sys.argv)
        sources = {"source1": simple_table_source("db", "table")}
        job = create_glue_job(
            spark_session=spark,
            input_sources=sources,
            runtime_args=runtime_args,
            transformer_name="pipeline",
        )
        job.run()

        # Uso avançado (mais controle):
        job = StandardJob(
            spark_session=spark,
            runtime_args=runtime_args,
            default_dt_ref="20250101",
            config_name="standard",
            input_table_params={"source1": {...}},
            transformer_name="pipeline",
            writer_name="table",
            output_options={"partition_columns": ["dt_ref"]},
        )
        job.run()
        ```
    """

    def __init__(
        self,
        *,
        spark_session: Any | None = None,
        runtime_args: Mapping[str, str],
        default_dt_ref: date | datetime | str | None = None,
        config_name: str = "standard",
        input_table_params: Mapping[str, Mapping[str, Any]],
        transformer_name: str = "pipeline",
        writer_name: str = "table",
        output_options: Optional[Mapping[str, Any]] = None,
        logger_instance: Any = None,
        # Reservado para futuras extensões sem quebrar a API do construtor.
        **_future_kwargs: Any,
    ):
        super().__init__(logger_instance=logger_instance)

        # Se estiver rodando em AWS Glue (detectado via env var), priorizamos criar a
        # SparkSession a partir do GlueContext.
        # Motivo: Glue injeta configurações/extensions próprias e é o caminho padrão do runtime.
        if spark_session is None and os.environ.get("GLUE_VERSION"):
            try:
                from awsglue.context import GlueContext  # type: ignore
                from pyspark.context import SparkContext  # type: ignore

                sc = SparkContext.getOrCreate()
                glue_context = GlueContext(sc)
                spark_session = glue_context.spark_session
                # Guarda para possível reuso por subclasses (opcional).
                self.glue_context = glue_context
            except ModuleNotFoundError as e:
                raise RuntimeError(
                    "GLUE_VERSION detectado, mas awsglue/pyspark não estão disponíveis. "
                    "Rode no runtime do AWS Glue (ou no container Glue) ou passe spark_session explicitamente."
                ) from e

        self._init_spark_session(spark_session)

        # Inputs de runtime (guardamos para debug/telemetria e futuras features).
        self.runtime_args: dict[str, str] = dict(runtime_args)
        self.default_dt_ref = default_dt_ref
        self.config_name = config_name
        self.transformer_name = transformer_name
        self.writer_name = writer_name

        # Componentes do job são sempre instanciados via factory.
        # A ideia é que o usuário não precise importar classes concretas.
        self.config = load_config(
            config_name,
            env=self.runtime_args,
            argv=[],
            default_dt_ref=default_dt_ref,
        )
        self.input_table_params = input_table_params
        self._validate_input_table_params()

        self.transformer: BaseTransformer = create_transformer(
            transformer_name,
            logger_instance=self.logger,
        )

        self.writer: BaseWriter = create_writer(
            writer_name,
            spark_session=self.spark_session,
            logger_instance=self.logger,
        )

        self.output_options = dict(output_options or {})

        # Readers instanciados sob demanda.
        # Como o job pode ler múltiplos modos (table/csv/parquet/...), fazemos cache por modo.
        self.readers: dict[str, Any] = {}

    def _validate_input_table_params(self) -> None:
        """Valida o formato de `input_table_params` (fail-fast).

        Mantemos `input_table_params` como dict para facilitar a DX do usuário,
        mas validamos cedo para evitar erros obscuros durante a leitura.

        Regras:
        - Cada entrada deve ser um mapping (dict-like)
        - `read_mode` default é "table"
        - Required keys por read_mode:
          - table: database_name, table_name
          - csv/parquet/json/orc: path
          - iceberg: table (ou path/table_name)
        - Tipos básicos:
          - columns_to_read: list[str] | None
          - partition_filter: str | None
        """

        params = self.input_table_params
        if not isinstance(params, Mapping):
            raise TypeError(
                "input_table_params deve ser um mapping (ex.: dict[str, dict]), "
                f"recebido: {type(params)!r}"
            )

        allowed_modes = {
            "table",
            "csv",
            "parquet",
            "json",
            "orc",
            "iceberg",
            "dynamodb",
            "redshift",
        }

        for alias, cfg in params.items():
            if not isinstance(alias, str) or not alias.strip():
                raise ValueError(
                    "Cada chave de input_table_params deve ser uma string não-vazia. "
                    f"Recebido: {alias!r}"
                )
            if not isinstance(cfg, Mapping):
                raise TypeError(
                    f"input_table_params['{alias}'] deve ser um mapping (dict-like), "
                    f"recebido: {type(cfg)!r}"
                )

            if "columns" in cfg and "columns_to_read" not in cfg:
                raise ValueError(
                    f"input_table_params['{alias}']: use 'columns_to_read' (não 'columns'). "
                    "Dica: use o helper simple_table_source(..., columns=...)"
                )

            read_mode = cfg.get("read_mode") or "table"
            if not isinstance(read_mode, str):
                raise TypeError(
                    f"input_table_params['{alias}']['read_mode'] deve ser str, recebido: {type(read_mode)!r}"
                )
            mode = read_mode.strip().lower() or "table"
            if mode not in allowed_modes:
                raise ValueError(
                    f"input_table_params['{alias}']: read_mode '{read_mode}' não suportado. "
                    f"Suportados: {sorted(allowed_modes)}"
                )

            columns_to_read = cfg.get("columns_to_read")
            if columns_to_read is not None:
                if not isinstance(columns_to_read, list) or any(
                    not isinstance(c, str) or not c.strip() for c in columns_to_read
                ):
                    raise TypeError(
                        f"input_table_params['{alias}']['columns_to_read'] deve ser list[str] | None"
                    )

            partition_filter = cfg.get("partition_filter")
            if partition_filter is not None and not isinstance(partition_filter, str):
                raise TypeError(
                    f"input_table_params['{alias}']['partition_filter'] deve ser str | None"
                )

            if mode == "table":
                database_name = cfg.get("database_name")
                table_name = cfg.get("table_name")
                if not isinstance(database_name, str) or not database_name.strip():
                    raise ValueError(
                        f"input_table_params['{alias}']: para read_mode='table', informe 'database_name' (str não-vazia)"
                    )
                if not isinstance(table_name, str) or not table_name.strip():
                    raise ValueError(
                        f"input_table_params['{alias}']: para read_mode='table', informe 'table_name' (str não-vazia)"
                    )
            elif mode in {"csv", "parquet", "json", "orc"}:
                path = cfg.get("path")
                if not isinstance(path, str) or not path.strip():
                    raise ValueError(
                        f"input_table_params['{alias}']: para read_mode='{mode}', informe 'path' (str não-vazia)"
                    )
            elif mode == "iceberg":
                table = cfg.get("table") or cfg.get("path") or cfg.get("table_name")
                if not isinstance(table, str) or not table.strip():
                    raise ValueError(
                        f"input_table_params['{alias}']: para read_mode='iceberg', informe 'table' (ou 'path'/'table_name')"
                    )
            elif mode == "dynamodb":
                table_name = cfg.get("table_name")
                if not isinstance(table_name, str) or not table_name.strip():
                    raise ValueError(
                        f"input_table_params['{alias}']: para read_mode='dynamodb', informe 'table_name' (str não-vazia)"
                    )
            elif mode == "redshift":
                connection_options = cfg.get("connection_options")
                temp_dir = cfg.get("temp_dir")
                if not isinstance(connection_options, Mapping):
                    raise TypeError(
                        f"input_table_params['{alias}']: para read_mode='redshift', informe 'connection_options' (dict)"
                    )
                if not isinstance(temp_dir, str) or not temp_dir.strip():
                    raise ValueError(
                        f"input_table_params['{alias}']: para read_mode='redshift', informe 'temp_dir' (str não-vazia em S3)"
                    )
                if not (
                    connection_options.get("dbtable") or connection_options.get("query")
                ):
                    raise ValueError(
                        f"input_table_params['{alias}']: connection_options deve conter 'dbtable' ou 'query'"
                    )
                # Preferência: Glue Connection
                # Alternativa: URL/credenciais (depende do runtime/conector).
                has_connection_name = bool(
                    connection_options.get("connectionName")
                    or connection_options.get("connection_name")
                )
                has_url = bool(connection_options.get("url"))
                if not (has_connection_name or has_url):
                    raise ValueError(
                        f"input_table_params['{alias}']: para Redshift, informe connection_options['connectionName'] (Glue Connection) "
                        "ou connection_options['url'] (JDBC)"
                    )

    def _get_reader(self, read_mode: str):
        mode = (read_mode or "").strip().lower() or "table"

        existing = self.readers.get(mode)
        if existing is not None:
            return existing

        # Observação: os readers são registrados com aliases compatíveis com `read_mode`
        # (ex.: 'table', 'csv', 'parquet', ...). Logo, podemos instanciar diretamente via factory.
        reader = create_reader(
            mode,
            spark_session=self.spark_session,
            logger_instance=self.logger,
        )
        self.readers[mode] = reader
        return reader

    @staticmethod
    def _redact_runtime_args(runtime_args: Mapping[str, Any]) -> dict[str, Any]:
        """Reduz risco de vazar secrets ao serializar/logar o estado do job.

        O `runtime_args` normalmente vem de `env/argv` do Glue/Container e pode conter
        credenciais (tokens, passwords, chaves, etc.). Ao gerar um snapshot do estado
        do Job (`dump_state()`), queremos poder logar/serializar esses parâmetros sem
        expor valores sensíveis.

        Como funciona:
        - Para cada chave em `runtime_args`, checa se o nome da chave (lowercase)
            contém algum marcador sensível (ex.: "password", "token", "secret").
        - Se contiver, substitui o valor por "***REDACTED***".
        - Caso contrário, preserva o valor original.

        Limitação (intencional):
        - É uma heurística por nome de chave. Não inspeciona estruturas aninhadas.
            Ou seja: se uma chave "CONNECTION_OPTIONS" contiver uma senha dentro de um
            dict, esta função não vai mascarar automaticamente.
        """

        sensitive_markers = (
            "password",
            "passwd",
            "pwd",
            "secret",
            "token",
            "api_key",
            "apikey",
            "private",
            "key",
            "aws_secret",
            "aws_access_key",
            "session_token",
            "authorization",
        )

        redacted: dict[str, Any] = {}
        for key, value in dict(runtime_args).items():
            key_str = str(key)
            lowered = key_str.lower()
            if any(marker in lowered for marker in sensitive_markers):
                redacted[key_str] = "***REDACTED***"
            else:
                redacted[key_str] = value

        return redacted

    def dump_state(self, *, redact_runtime_args: bool = True) -> dict[str, Any]:
        """Retorna um snapshot serializável do estado inicial do Job.

        Observação: não inclui objetos não-serializáveis (SparkSession, GlueContext, readers).
        """

        runtime_args = (
            self._redact_runtime_args(self.runtime_args)
            if redact_runtime_args
            else dict(self.runtime_args)
        )

        cfg: Any = self.config
        cfg_dump: Any
        if hasattr(cfg, "model_dump"):
            # Pydantic v2: gera dict pronto para JSON.
            cfg_dump = cfg.model_dump(mode="json", by_alias=True)
        else:
            cfg_dump = {"repr": repr(cfg)}

        # dt_ref é exclude=True no modelo, mas é crítico para debug.
        dt_ref = getattr(cfg, "dt_ref", None)
        if dt_ref is not None:
            try:
                cfg_dump["dt_ref"] = dt_ref.strftime("%Y-%m-%d")
            except Exception:
                cfg_dump["dt_ref"] = str(dt_ref)

        default_dt_ref = self.default_dt_ref
        if isinstance(default_dt_ref, datetime):
            default_dt_ref_dump: Any = default_dt_ref.date().strftime("%Y-%m-%d")
        elif isinstance(default_dt_ref, date):
            default_dt_ref_dump = default_dt_ref.strftime("%Y-%m-%d")
        elif default_dt_ref is None:
            default_dt_ref_dump = None
        else:
            default_dt_ref_dump = str(default_dt_ref)

        return {
            "job_class": self.__class__.__name__,
            "config_name": self.config_name,
            "transformer_name": self.transformer_name,
            "writer_name": self.writer_name,
            "default_dt_ref": default_dt_ref_dump,
            "runtime_args": runtime_args,
            "config": cfg_dump,
            "input_table_params": dict(self.input_table_params),
            "output_options": dict(self.output_options),
        }

    def build_partition_filter(self, alias: str, cfg: Mapping[str, Any]) -> str | None:
        """Hook opcional para o usuário gerar filtros dinâmicos por source.

        Solução 3: o usuário mantém `INPUT_TABLE_PARAMS` declarativo e implementa
        esta função no script do job, podendo usar `self.runtime_args` e `self.config`.

        Retorne uma string Spark SQL (ex.: "dt_ref = '20250101'") ou None.
        """

        return None

    def read_sources(self) -> Dict[str, Any]:
        """Lê todas as fontes de entrada definidas em input_table_params.

        Returns:
            Dicionário {alias: DataFrame} com todos os DataFrames lidos
        """
        source_dataframes: Dict[str, Any] = {}

        for table_alias, cfg in self.input_table_params.items():
            read_mode = cfg.get("read_mode") or "table"
            reader = self._get_reader(read_mode)

            # Se o filtro não estiver declarado no dict, permitimos que o usuário
            # gere dinamicamente via hook no script (Solução 3).
            partition_filter = cfg.get("partition_filter")
            if partition_filter is None:
                partition_filter = self.build_partition_filter(table_alias, dict(cfg))
            if partition_filter is not None and not isinstance(partition_filter, str):
                raise TypeError(
                    f"build_partition_filter('{table_alias}', ...) deve retornar str | None. "
                    f"Recebido: {type(partition_filter)!r}"
                )
            with self.logger.time_operation(
                "read_source",
                step="job.read_source",
                table_alias=table_alias,
                read_mode=read_mode,
            ):
                if read_mode.lower() == "table":
                    df = reader.read(
                        database_name=cfg["database_name"],
                        table_name=cfg["table_name"],
                        columns=cfg.get("columns_to_read"),
                        partition_filter=partition_filter,
                    )
                elif read_mode.lower() in {"csv", "parquet", "json", "orc"}:
                    df = reader.read(
                        path=cfg["path"],
                        columns=cfg.get("columns_to_read"),
                        partition_filter=partition_filter,
                    )
                elif read_mode.lower() == "iceberg":
                    identifier = (
                        cfg.get("table") or cfg.get("path") or cfg.get("table_name")
                    )
                    df = reader.read(
                        identifier=identifier,
                        columns=cfg.get("columns_to_read"),
                        filter_expr=partition_filter,
                    )
                elif read_mode.lower() == "dynamodb":
                    df = reader.read(
                        table_name=cfg["table_name"],
                        columns=cfg.get("columns_to_read"),
                        read_percent=cfg.get("read_percent"),
                        splits=cfg.get("splits"),
                        additional_options=cfg.get("additional_options")
                        or cfg.get("options"),
                    )
                elif read_mode.lower() == "redshift":
                    df = reader.read(
                        connection_options=cfg["connection_options"],
                        temp_dir=cfg["temp_dir"],
                        columns=cfg.get("columns_to_read"),
                        filter_expr=partition_filter,
                    )
                else:
                    raise ValueError(f"read_mode '{read_mode}' não suportado")

                source_dataframes[table_alias] = df

        return source_dataframes

    def transform(self, source_dataframes: Dict[str, Any]) -> Any:
        """Aplica transformações nos dados usando o Transformer configurado.

        Args:
            source_dataframes: Dicionário {alias: DataFrame} com fontes lidas

        Returns:
            DataFrame transformado
        """
        return self.transformer.transform(
            source_dataframes,
            config=self.config,
            **self.config.extras(),
        )

    def write(self, dataframe: Any) -> None:
        """Escreve o DataFrame transformado no destino configurado.

        Args:
            dataframe: DataFrame a ser escrito

        Raises:
            ValueError: Se usando DataPathWriter sem path em output_options
        """
        writer = self.writer

        # Writer padrão: escreve em tabela (Glue Data Catalog)
        if isinstance(writer, SparkTableWriter):
            writer.write(
                dataframe=dataframe,
                database_name=self.config.output_database,
                table_name=self.config.output_table,
                **self.output_options,
            )
            return

        # Writer de path: precisa que o usuário passe `path` em output_options
        if isinstance(writer, DataPathWriter):
            if "path" not in self.output_options:
                raise ValueError("Para DataPathWriter, informe output_options['path']")
            writer.write(
                dataframe=dataframe,
                **self.output_options,
            )
            return

        # Fallback genérico
        writer.write(
            dataframe=dataframe,
            **self.output_options,
        )

    def run(self) -> Any:
        current_step = "validate_config"
        try:
            self.config.validate_business_rules()

            # Snapshot do estado inicial (útil para debug/serialização/telemetria).
            # Fica em DEBUG para não poluir INFO em produção.
            self.logger.debug(
                "Estado inicial do job",
                extra_fields={"job_state": self.dump_state()},
                tags=["job", "state"],
                step="job_state",
            )

            self.logger.info(
                "Iniciando ETL",
                extra_fields={
                    "output_database": self.config.output_database,
                    "output_table": self.config.output_table,
                    "dt_ref": self.config.dt_ref,
                    "sources": list(self.input_table_params.keys()),
                },
                tags=["job", "start"],
                step="job_start",
            )

            current_step = "read_sources"
            with self.logger.time_operation("read_sources"):
                sources = self.read_sources()

            current_step = "transform"
            with self.logger.time_operation("transform"):
                transformed_df = self.transform(sources)

            current_step = "write"
            with self.logger.time_operation("write"):
                self.write(transformed_df)

            self.logger.info(
                "ETL concluído",
                extra_fields={
                    "output_database": self.config.output_database,
                    "output_table": self.config.output_table,
                },
                tags=["job", "end", "success"],
                step="job_end",
            )

            return transformed_df
        except Exception:
            # Loga a etapa atual para facilitar diagnóstico em stdout/CloudWatch.
            self.logger.error(
                "Falha no ETL",
                extra_fields={
                    "current_step": current_step,
                    "output_database": getattr(self.config, "output_database", None),
                    "output_table": getattr(self.config, "output_table", None),
                    "sources": list(getattr(self, "input_table_params", {}).keys()),
                },
                tags=["job", "error"],
                step=current_step,
                exc_info=True,
            )
            raise


@register_job(aliases=["emr"])
class EMRJob(StandardJob):
    """Stub para execução em EMR.

    Observação: em EMR puro normalmente não há `awsglue` disponível.
    Use DataPathWriter e readers de arquivos, ou implemente um job específico.
    """

    pass


@register_job(aliases=["glue"])
class GlueJob(StandardJob):
    """Stub para execução em Glue.

    Observação: em EMR puro normalmente não há `awsglue` disponível.
    Use DataPathWriter e readers de arquivos, ou implemente um job específico.
    """

    pass
