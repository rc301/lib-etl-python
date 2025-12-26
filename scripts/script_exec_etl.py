"""Script de teste para AWS Glue 5.0

Neste modelo, o usuário implementa uma classe de Job (herdando `StandardJob`) e
declara as tabelas de origem em `input_table_params` como um dicionário.

O `main()` fica responsável apenas por:
- obter args já parseados (runtime)
- definir `default_dt_ref`
- instanciar o Job e executar `run()`
"""

from __future__ import annotations

import os
import sys

from datetime import datetime
from pathlib import Path

from pydataetl import get_job_args
from pydataetl.core.logger import get_logger, setup_logging
from pydataetl.etl import GlueJob
from dateutil.relativedelta import relativedelta
from zoneinfo import ZoneInfo
from pydataetl.etl import simple_file_source
from pydataetl.etl.transformer import PipelineTransformer
from tools.e2e_local_setup import setup_local_e2e
from pydataetl.etl.factory import register_transformer

SPARK_CONF = {
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.sql.adaptive.enabled": "true",
}
TIMEZONE = "America/Sao_Paulo"
SELECT_ONLY_COLUMNS_FROM_OUTPUT_TABLE = True


class MeuGlueJob(GlueJob):
    """Job de exemplo.

    O usuário edita `INPUT_TABLE_PARAMS` para declarar as origens.
    Cada item é um alias -> dict de metadados, compatível com `StandardJob.read_sources()`.
    """

    # Paths usados dentro do container Glue (montado em /home/hadoop/workspace)
    _WORKSPACE_DIR = Path("/home/hadoop/workspace")
    _TEST_DATA_DIR = _WORKSPACE_DIR / "data" / "_e2e_test"
    _INPUT_PATH = str(_TEST_DATA_DIR / "input_parquet")
    _OUTPUT_PATH = str(_TEST_DATA_DIR / "output_parquet")

    def build_partition_filter(self, alias: str, cfg: dict) -> str | None:
        # Exemplo de regra dinâmica por fonte: filtra somente a partição dt_ref da execução.
        if alias == "source_parquet":
            return f"dt_ref = '{self.config.dt_ref.strftime('%Y%m%d')}'"
        return None

    def __init__(self, *, runtime_args: dict[str, str], default_dt_ref):
        input_path = runtime_args.get("INPUT_PATH") or self._INPUT_PATH

        input_table_params = {
            "source_parquet": simple_file_source(
                input_path,
                format="parquet",
                # columns=["id", "value", "dt_ref"],  # opcional
                # partition_filter é resolvido dinamicamente via build_partition_filter
            ),
        }

        super().__init__(
            spark_session=None,
            runtime_args=runtime_args,
            default_dt_ref=default_dt_ref,
            config_name="standard",
            input_table_params=input_table_params,
            transformer_name="e2e_test_transformer",
            writer_name="path",
            output_options={
                "path": self._OUTPUT_PATH,
                "mode": "overwrite",
                "format": "parquet",
                "partition_columns": ["dt_ref"],
            },
        )


# Transformer de teste: aplica uma transformação pequena e determinística.


@register_transformer(name="e2e_test_transformer", aliases=["e2e_test_transformer"])
class E2ETestTransformer(PipelineTransformer):
    def apply_business_rules(self, df: any, **kwargs):
        from pyspark.sql import functions as F  # type: ignore

        config = kwargs.get("config")
        job_name = getattr(config, "job_name", "unknown")

        return df.withColumn("job_name", F.lit(job_name)).withColumn(
            "processed_at", F.current_timestamp()
        )


def main() -> None:
    """Entry-point do job.

    A SparkSession é inicializada via `SparkSessionMixin` (interna ao Job).
    Em AWS Glue, o runtime já possui Spark; em execução local, isso requer PySpark.
    """

    default_dt_ref = datetime.now(ZoneInfo(TIMEZONE)).date() - relativedelta(days=1)

    # Obter args de runtime (inclui env do container + argv)
    runtime_args = get_job_args(argv=sys.argv, env=os.environ)
    job = MeuGlueJob(runtime_args=runtime_args, default_dt_ref=default_dt_ref)

    # Configura o logger estruturado do PyDataETL a partir do estado real do Job.
    # Saída: stdout (em AWS Glue vai para CloudWatch; em docker vai para `docker compose logs`).
    setup_logging(
        log_level=job.config.log_level,
        job_name=job.config.job_name,
        dt_ref=job.config.dt_ref,
    )

    job.logger.info(
        "E2E: dt_ref da execução",
        extra_fields={"dt_ref": job.config.dt_ref.strftime("%Y%m%d")},
        tags=["e2e"],
    )

    # Setup local (mock/seed/validações) fica fora do script principal,
    # para manter este arquivo o mais próximo possível de um script de produção.
    setup_local_e2e(job, input_path=job._INPUT_PATH, output_path=job._OUTPUT_PATH)

    job.run()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger = get_logger(__name__)
        logger.error(
            "E2E: erro ao executar script",
            extra_fields={"error": str(e)},
            tags=["e2e", "error"],
            exc_info=e,
        )
        sys.exit(1)
