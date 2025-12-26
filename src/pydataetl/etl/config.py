"""Configuração de jobs ETL usando Pydantic.

Fornece classes para carregar e validar parâmetros de jobs AWS Glue
de forma type-safe e extensível.
"""

from __future__ import annotations

import os
import sys
from datetime import date, datetime
from typing import Any, Dict

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationInfo,
    model_validator,
)

from pydataetl.etl.factory import register_config


@register_config(aliases=["base"])
class BaseJobConfig(BaseModel):
    """Configuração base para jobs ETL.

    Campos obrigatórios comuns a todos os jobs.
    """

    model_config: ConfigDict = ConfigDict(extra="forbid")

    log_level: str = Field(
        ..., alias="LOG_LEVEL", description="Nível de log (DEBUG, INFO, WARNING, ERROR)"
    )
    env: str = Field(
        ..., alias="ENV", description="Ambiente de execução (dev, stg, prod)"
    )
    job_name: str = Field(..., alias="JOB_NAME", description="Nome do job")

    extra_args: dict[str, Any] = Field(
        default_factory=dict,
        description="Argumentos extras (não mapeados no schema) enviados no runtime.",
    )

    @classmethod
    def load(
        cls,
        argv: list[str] | None = None,
        env: dict[str, str] | None = None,
        extra_kwargs: dict[str, Any] | None = None,
        *,
        validation_context: dict[str, Any] | None = None,
    ) -> BaseJobConfig:
        """Carrega configuração a partir de múltiplas fontes.

        Ordem de precedência: env < argv < extra_kwargs

        Args:
            argv: Lista de argumentos no formato ['--KEY=value', '--KEY2', 'value2']
            env: Dicionário de variáveis de ambiente (default: os.environ)
            extra_kwargs: Argumentos adicionais com maior precedência
            validation_context: Contexto extra para validação Pydantic (ex.: defaults dinâmicos)

        Returns:
            Instância de BaseJobConfig com valores carregados
        """
        env_dict = env if env is not None else dict(os.environ)
        argv_dict = cls._parse_argv(argv or sys.argv[1:])
        extra_dict = extra_kwargs or {}

        # Campos aceitos via alias (ex.: LOG_LEVEL, ENV, ...)
        alias_fields = {f.alias for f in cls.model_fields.values() if f.alias}

        # Env: considerar apenas o que o schema conhece (evita capturar PATH, etc.)
        known_from_env = {k: v for k, v in env_dict.items() if k in alias_fields}

        # Argv/extra_kwargs: separar conhecidos vs extras
        known_from_argv = {k: v for k, v in argv_dict.items() if k in alias_fields}
        known_from_extra = {k: v for k, v in extra_dict.items() if k in alias_fields}

        extra_from_argv = {k: v for k, v in argv_dict.items() if k not in alias_fields}
        extra_from_extra = {
            k: v for k, v in extra_dict.items() if k not in alias_fields
        }

        # Precedência: env < argv < extra_kwargs
        known_fields = {**known_from_env, **known_from_argv, **known_from_extra}
        extra_args = {**extra_from_argv, **extra_from_extra}

        payload: dict[str, Any] = {**known_fields, "extra_args": extra_args}

        # Usamos model_validate para suportar `context` (Pydantic v2) e
        # aceitar aliases (LOG_LEVEL, DT_REF, etc.) junto com nomes de campos.
        config = cls.model_validate(
            payload,
            by_alias=True,
            by_name=True,
            context=validation_context,
        )
        return config

    @staticmethod
    def _parse_argv(argv: list[str]) -> dict[str, str]:
        """Parse argumentos do estilo --KEY=value ou --KEY value."""
        result = {}
        i = 0
        while i < len(argv):
            arg = argv[i]
            if arg.startswith("--"):
                key = arg[2:]
                if "=" in key:
                    k, v = key.split("=", 1)
                    result[k] = v
                else:
                    # Próximo argumento é o valor
                    if i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                        result[key] = argv[i + 1]
                        i += 1
                    else:
                        result[key] = "true"  # Flag booleana
            i += 1
        return result

    def validate_business_rules(self) -> BaseJobConfig:
        """Valida regras de negócio específicas do job.

        Sobrescreva este método em subclasses para adicionar validações customizadas.
        Por padrão, apenas valida log_level.
        """
        valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        if self.log_level.upper() not in valid_levels:
            raise ValueError(
                f"log_level inválido: {self.log_level}. "
                f"Valores válidos: {', '.join(valid_levels)}"
            )
        return self

    def extras(self) -> dict[str, Any]:
        """Retorna os parâmetros extras não declarados no schema.

        Backward-compat: código legado pode chamar `config.extras()`.
        """
        return dict(self.extra_args)


@register_config(aliases=["standard", "job"])
class StandardJobConfig(BaseJobConfig):
    """Configuração padrão para jobs ETL padrão (read -> transform -> write).

    Inclui campos para input (dt_ref) e output (database, table, write_mode).
    """

    model_config: ConfigDict = ConfigDict(extra="allow")

    output_write_mode: str = Field(
        ...,
        alias="OUTPUT_WRITE_MODE",
        description="Modo de escrita (overwrite, append, etc)",
    )
    output_table: str = Field(
        ..., alias="OUTPUT_TABLE", description="Nome da tabela de saída"
    )
    output_database: str = Field(
        ..., alias="OUTPUT_DATABASE", description="Nome do database de saída"
    )

    # DT_REF pode ser "auto" ou YYYYMMDD
    dt_ref_raw: str = Field(
        default="auto",
        alias="DT_REF",
        description="Data de referência (auto ou YYYYMMDD)",
    )

    # Resolvido após validação
    dt_ref: date | None = Field(default=None, exclude=True)

    # Injetado pelo factory (regra do job)
    _default_dt_ref: date | None = PrivateAttr(default=None)

    @classmethod
    def load(
        cls,
        argv: list[str] | None = None,
        env: dict[str, str] | None = None,
        extra_kwargs: dict[str, Any] | None = None,
        *,
        default_dt_ref: date | datetime | str | None = None,
    ) -> StandardJobConfig:
        """Carrega config e resolve DT_REF.

        Regras:
        - Se DT_REF vier como 'auto' (ou vazio), usa `default_dt_ref` quando informado;
          caso contrário, usa o default interno (ontem).
        - Caso DT_REF venha preenchido, parseia como YYYYMMDD.

        Args:
            default_dt_ref: default para DT_REF quando o arg vier como 'auto'.
                Aceita date, datetime ou string YYYYMMDD.
        """

        validation_context: dict[str, Any] = {}
        if default_dt_ref is not None:
            validation_context["default_dt_ref"] = default_dt_ref

        return super().load(
            argv=argv,
            env=env,
            extra_kwargs=extra_kwargs,
            validation_context=validation_context or None,
        )

    @model_validator(mode="after")
    def _resolve_dt_ref(self, info: ValidationInfo) -> StandardJobConfig:
        """Resolve dt_ref_raw para objeto date."""
        raw = (self.dt_ref_raw or "").strip().lower()

        if raw in ("", "auto"):
            # 1) Default injetado por factory/infra (maior precedência)
            if self._default_dt_ref is not None:
                if not isinstance(self._default_dt_ref, date):
                    raise TypeError("_default_dt_ref deve ser date")
                self.dt_ref = self._default_dt_ref
                return self

            # 2) Default vindo do contexto Pydantic (ex.: caller passou default_dt_ref)
            ctx_default = (info.context or {}).get("default_dt_ref") if info else None
            if ctx_default is not None:
                if isinstance(ctx_default, datetime):
                    self.dt_ref = ctx_default.date()
                    return self
                if isinstance(ctx_default, date):
                    self.dt_ref = ctx_default
                    return self
                if isinstance(ctx_default, str):
                    try:
                        self.dt_ref = datetime.strptime(
                            ctx_default.strip(), "%Y%m%d"
                        ).date()
                        return self
                    except ValueError as e:
                        raise ValueError(
                            f"default_dt_ref inválido: {ctx_default!r}. Use date/datetime ou YYYYMMDD."
                        ) from e
                raise TypeError(
                    "default_dt_ref deve ser date, datetime ou string YYYYMMDD"
                )

            # 3) Default interno: ontem
            from datetime import timedelta

            self.dt_ref = date.today() - timedelta(days=1)
            return self

        try:
            self.dt_ref = datetime.strptime(raw, "%Y%m%d").date()
            return self
        except ValueError as e:
            raise ValueError(
                f"DT_REF inválido: {self.dt_ref_raw!r}. "
                f"Use 'auto' ou YYYYMMDD (ex: 20251204)."
            ) from e

    def validate_business_rules(self) -> StandardJobConfig:
        """Valida regras de negócio para StandardJobConfig."""
        # Validações da classe base
        super().validate_business_rules()

        # Validações específicas
        if not self.output_database:
            raise ValueError("OUTPUT_DATABASE não pode ser vazio")
        if not self.output_table:
            raise ValueError("OUTPUT_TABLE não pode ser vazio")

        valid_modes = {"overwrite", "append", "ignore", "error", "errorifexists"}
        if self.output_write_mode.lower() not in valid_modes:
            raise ValueError(
                f"OUTPUT_WRITE_MODE inválido: {self.output_write_mode}. "
                f"Valores válidos: {', '.join(valid_modes)}"
            )

        return self
