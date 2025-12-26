"""Helpers de setup para execução E2E local (Glue container).

Objetivo: manter scripts de job (ex.: temp_ed0000...) o mais próximo possível
de como seriam em produção, movendo para cá toda a lógica de mock/seed/validação
necessária somente para rodar localmente.

Uso típico:
    from tools.e2e_local_setup import setup_local_e2e

    setup_local_e2e(job, input_path=..., output_path=...)
    job.run()

A função abaixo:
- limpa input/output anteriores (filesystem local do container)
- cria dados fake particionados (dt_ref)
- envolve job.run() para adicionar sanity-check pós-execução
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any


def _safe_rmtree(path: str) -> None:
    p = Path(path)
    if not p.exists():
        return

    # Evita dependências externas; funciona no Linux do container.
    # (No Windows host isso roda dentro do container, então ok.)
    for child in sorted(p.glob("**/*"), reverse=True):
        try:
            if child.is_file() or child.is_symlink():
                child.unlink()
            elif child.is_dir():
                child.rmdir()
        except Exception:
            # best-effort
            pass

    try:
        p.rmdir()
    except Exception:
        pass


def _seed_fake_partitioned_parquet(job: Any, *, input_path: str) -> None:
    """Cria parquet fake com 2 partições dt_ref."""

    from pyspark.sql import functions as F  # type: ignore

    dt_exec = job.config.dt_ref
    dt_exec_str = dt_exec.strftime("%Y%m%d")
    dt_other_str = (dt_exec + timedelta(days=1)).strftime("%Y%m%d")

    rows = [
        (1, "a", dt_exec_str),
        (2, "b", dt_exec_str),
        (3, "c", dt_other_str),
    ]

    df = job.spark_session.createDataFrame(
        rows, schema="id int, value string, dt_ref string"
    )
    df = df.withColumn("value_upper", F.upper(F.col("value")))

    (df.write.mode("overwrite").partitionBy("dt_ref").parquet(input_path))

    job.logger.info(
        "Dados fake criados",
        extra_fields={
            "input_path": input_path,
            "dt_ref_exec": dt_exec_str,
            "dt_ref_other": dt_other_str,
            "rows_total": len(rows),
        },
        tags=["test", "seed"],
    )


def _install_post_run_sanity_check(job: Any, *, output_path: str) -> None:
    """Envolve job.run() para logar sanity-check do output ao final."""

    original_run = job.run

    def wrapped_run(*args: Any, **kwargs: Any):
        result = original_run(*args, **kwargs)

        try:
            out_df = job.spark_session.read.parquet(output_path)
            out_count = out_df.count()
            dt_refs = [r[0] for r in out_df.select("dt_ref").distinct().collect()]

            job.logger.info(
                "E2E: sanity check",
                extra_fields={
                    "output_path": output_path,
                    "row_count": out_count,
                    "dt_ref_distinct": sorted(dt_refs),
                    "columns": out_df.columns,
                },
                tags=["e2e", "sanity"],
            )
        except Exception as e:
            job.logger.error(
                "E2E: falha no sanity check",
                extra_fields={"output_path": output_path, "error": str(e)},
                tags=["e2e", "sanity", "error"],
                exc_info=e,
            )

        return result

    job.run = wrapped_run  # type: ignore[assignment]


def setup_local_e2e(job: Any, *, input_path: str, output_path: str) -> None:
    """Prepara ambiente local E2E.

    Mantém o script do job próximo de produção:
    - prepara arquivos de origem (fake)
    - limpa output
    - instala sanity-check pós-run
    """

    # Limpa input/output anteriores
    _safe_rmtree(input_path)
    _safe_rmtree(output_path)

    # Seed de dados fake
    _seed_fake_partitioned_parquet(job, input_path=input_path)

    # Pós-run: sanity check
    _install_post_run_sanity_check(job, output_path=output_path)

    job.logger.debug(
        "E2E local setup concluído",
        extra_fields={"input_path": input_path, "output_path": output_path},
        tags=["e2e", "setup"],
    )
