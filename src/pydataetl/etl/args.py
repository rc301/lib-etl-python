"""Helpers para obtenção de argumentos de runtime (Glue ou EMR).

Objetivo: oferecer uma única função para coletar parâmetros de execução a partir de:
- argv (ex.: sys.argv)
- env (ex.: os.environ)

No AWS Glue, quando `awsglue` estiver disponível e você informar `expected_keys`,
usamos `awsglue.utils.getResolvedOptions` para compatibilidade com o runtime.
Em EMR (ou fora do Glue), fazemos parsing do argv no estilo `--KEY=value` ou `--KEY value`.

Precedência: env < argv
"""

from __future__ import annotations

import os
import sys
from typing import Any


def _parse_argv(argv: list[str]) -> dict[str, str]:
    """Parse argumentos no estilo --KEY=value ou --KEY value.

    Observação: este parser é deliberadamente simples e funciona bem tanto
    para Glue quanto para execução local/EMR.
    """

    result: dict[str, str] = {}
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg.startswith("--"):
            key = arg[2:]
            if "=" in key:
                k, v = key.split("=", 1)
                result[k] = v
            else:
                if i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                    result[key] = argv[i + 1]
                    i += 1
                else:
                    result[key] = "true"
        i += 1
    return result


def get_job_args(
    *,
    argv: list[str] | None = None,
    env: dict[str, str] | None = None,
    expected_keys: list[str] | None = None,
) -> dict[str, str]:
    """Obtém args do job de forma agnóstica (Glue ou EMR).

    Args:
        argv: lista de args (default: sys.argv[1:]). Aceita também sys.argv inteiro.
        env: dict de env vars (default: os.environ)
        expected_keys: se informado e `awsglue` estiver disponível, usa getResolvedOptions
            para resolver esses parâmetros no runtime do Glue.

    Returns:
        dict com args resolvidos (strings), mesclando env < argv.

    Notes:
        - Quando `expected_keys` não é informado, sempre usa parsing simples do argv.
        - Para Glue, `expected_keys` é útil para forçar presença de parâmetros obrigatórios.
    """

    # Importante: NÃO incluir todo o ambiente do processo por padrão.
    # Se quiser incluir env vars como fonte de args, passe `env=` explicitamente.
    env_dict: dict[str, str] = dict(env) if env is not None else {}

    argv_list = list(argv) if argv is not None else list(sys.argv[1:])
    # Se recebeu sys.argv completo, remove o primeiro (script)
    if argv_list and not argv_list[0].startswith("--"):
        argv_list = argv_list[1:]

    resolved_from_glue: dict[str, str] = {}

    if expected_keys:
        try:
            from awsglue.utils import getResolvedOptions  # type: ignore

            # getResolvedOptions requer sys.argv (com script name). Reconstituímos.
            glue_argv = ["script.py", *argv_list]
            resolved_from_glue = getResolvedOptions(glue_argv, expected_keys)
        except Exception:
            # Fora do Glue (ou falha): cai para parser simples.
            resolved_from_glue = {}

    argv_dict = resolved_from_glue or _parse_argv(argv_list)

    # Precedência: env < argv
    merged: dict[str, str] = {**env_dict, **argv_dict}

    # Normalizar apenas strings
    return {str(k): str(v) for k, v in merged.items()}
