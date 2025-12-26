"""Módulo de transformação de dados para PyDataETL.

Fornece classes abstratas para aplicar regras de negócio nos dados.
Use PipelineTransformer para casos padrão ou herde BaseTransformer para casos customizados.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any

from pydataetl.etl.factory import register_transformer
from pydataetl.etl.mixins import LoggerMixin


@register_transformer(aliases=["base"])
class BaseTransformer(LoggerMixin, ABC):
    """Transformer base (abstrato) para pipelines de transformação.

    Interface mínima: implemente apenas o método `transform()`.
    Use esta classe quando precisar de controle total sobre o fluxo.

    Examples:
        ```python
        class MyTransformer(BaseTransformer):
            def transform(self, source_dataframes: Dict[str, Any], **kwargs) -> Any:
                df = source_dataframes["source1"]
                df = df.filter(df.status == "active")
                return df
        ```
    """

    def __init__(self, logger_instance: Any = None):
        """Inicializa o transformer.

        Args:
            logger_instance: Logger customizado (None = usar logger padrão)
        """
        self._init_logger(logger_instance)

    @abstractmethod
    def transform(self, source_dataframes: Dict[str, Any], **kwargs) -> Any:
        """Aplica transformações nos dados.

        Args:
            source_dataframes: Dicionário {alias: DataFrame} com todas as fontes lidas
            **kwargs: Configuração do job e parâmetros extras

        Returns:
            DataFrame transformado
        """
        raise NotImplementedError


@register_transformer(aliases=["pipeline"])
class PipelineTransformer(BaseTransformer):
    """Pipeline padrão de transformação com etapas pré-definidas.

    Pipeline padrão:
    1. prepare_data(): Prepara dados iniciais (join, union, etc)
    2. apply_business_rules(): Aplica regras de negócio principais
    3. validate_data(): Valida dados (nulls, ranges, etc)
    4. enrich_data(): Enriquece dados (lookups, joins adicionais)
    5. aggregate_data(): Agrega dados (groupBy, window functions, etc)

    Para customizar, herde esta classe e sobrescreva apenas os métodos que precisar.
    Os métodos não sobrescritos executam como pass-through (retornam o DataFrame sem mudanças).

    Examples:
        ```python
        class MyTransformer(PipelineTransformer):
            def apply_business_rules(self, df: Any, **kwargs) -> Any:
                # Sua lógica aqui
                df = df.filter(df.status == "active")
                df = df.dropDuplicates(["id"])
                return df

            def validate_data(self, df: Any, **kwargs) -> Any:
                # Validações aqui
                if df.count() == 0:
                    raise ValueError("DataFrame vazio após filtros")
                return df
        ```
    """

    def prepare_data(self, source_dataframes: Dict[str, Any], **kwargs) -> Any:
        """Prepara dados iniciais (join, union, seleção de fonte principal, etc).

        Por padrão, retorna o primeiro DataFrame do dicionário.
        Sobrescreva para fazer joins, unions, ou outras preparações iniciais.

        Args:
            source_dataframes: Dicionário {alias: DataFrame} com todas as fontes
            **kwargs: Config e parâmetros extras

        Returns:
            DataFrame preparado
        """
        self.logger.debug(
            "Preparando dados iniciais",
            extra_fields={"source_count": len(source_dataframes)},
            step="prepare_data",
        )
        if not source_dataframes:
            raise ValueError("Nenhum DataFrame de origem fornecido")
        return list(source_dataframes.values())[0]

    def apply_business_rules(self, df: Any, **kwargs) -> Any:
        """Aplica regras de negócio principais (filtros, transformações, etc).

        Este é o método mais comum de sobrescrever. Coloque aqui sua lógica principal.

        Args:
            df: DataFrame preparado
            **kwargs: Config e parâmetros extras

        Returns:
            DataFrame com regras aplicadas
        """
        self.logger.debug("Aplicando regras de negócio", step="apply_business_rules")
        return df

    def validate_data(self, df: Any, **kwargs) -> Any:
        """Valida dados (verificação de nulos, ranges, integridade, etc).

        Sobrescreva para adicionar validações. Se encontrar problemas, lance exceções.

        Args:
            df: DataFrame transformado
            **kwargs: Config e parâmetros extras

        Returns:
            DataFrame validado

        Raises:
            ValueError: Se dados inválidos forem encontrados
        """
        self.logger.debug("Validando dados", step="validate_data")
        return df

    def enrich_data(self, df: Any, **kwargs) -> Any:
        """Enriquece dados (lookups, joins adicionais, cálculos derivados, etc).

        Sobrescreva para adicionar enriquecimentos que não são parte das regras principais.

        Args:
            df: DataFrame validado
            **kwargs: Config e parâmetros extras

        Returns:
            DataFrame enriquecido
        """
        self.logger.debug("Enriquecendo dados", step="enrich_data")
        return df

    def aggregate_data(self, df: Any, **kwargs) -> Any:
        """Agrega dados (groupBy, window functions, sumarizações, etc).

        Sobrescreva se precisar fazer agregações finais antes de escrever.

        Args:
            df: DataFrame enriquecido
            **kwargs: Config e parâmetros extras

        Returns:
            DataFrame agregado
        """
        self.logger.debug("Agregando dados", step="aggregate_data")
        return df

    def transform(self, source_dataframes: Dict[str, Any], **kwargs) -> Any:
        # PipelineTransformer costuma rodar em todos os jobs;
        # estes marcos podem ser verbosos em nível INFO.
        self.logger.debug(
            "Iniciando transformações de dados",
            extra_fields={"source_tables": list(source_dataframes.keys())},
            tags=["transform", "start"],
            step="transform_start",
        )

        with self.logger.time_operation(
            "prepare_data", step="transformer.prepare_data"
        ):
            df = self.prepare_data(source_dataframes, **kwargs)

        with self.logger.time_operation(
            "apply_business_rules", step="transformer.apply_business_rules"
        ):
            df = self.apply_business_rules(df, **kwargs)

        with self.logger.time_operation(
            "validate_data", step="transformer.validate_data"
        ):
            df = self.validate_data(df, **kwargs)

        with self.logger.time_operation("enrich_data", step="transformer.enrich_data"):
            df = self.enrich_data(df, **kwargs)

        with self.logger.time_operation(
            "aggregate_data", step="transformer.aggregate_data"
        ):
            df = self.aggregate_data(df, **kwargs)

        self.logger.debug(
            "Transformações concluídas com sucesso",
            tags=["transform", "end", "success"],
            step="transform_complete",
        )

        return df
